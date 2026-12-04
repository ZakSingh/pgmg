// Container-backed tests for the apply transaction's retry after it is rolled
// back as a deadlock victim.
//
// The deadlock is the one an apply meets under live traffic: it drops a view
// (taking its lock) and then the materialized view underneath, while another
// session that already holds the materialized view asks for the view.

mod common;

use common::TestEnvironment;
use pgmg::commands::execute_apply;
use pgmg::config::PgmgConfig;
use std::time::Duration;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio_postgres::{Client, NoTls};

const RECV_TIMEOUT: Duration = Duration::from_secs(10);

/// A tracked table, a materialized view over it and a view over that, with an
/// edit to the materialized view waiting to be applied.
async fn environment_with_pending_matview_change() -> Result<TestEnvironment, Box<dyn std::error::Error + Send + Sync>> {
    let env = TestEnvironment::new().await?;

    // The apply's session checks for a deadlock this long after it starts
    // waiting, and only once: the other session has until then to close the
    // cycle. New sessions pick the setting up, and the apply opens its own.
    env.execute_sql(&format!(
        "ALTER DATABASE {} SET deadlock_timeout = '2s'",
        env.database_name
    ))
    .await?;

    env.write_migration("001_init", "CREATE TABLE users (id int);").await?;
    env.write_sql_file(
        "views.sql",
        "CREATE MATERIALIZED VIEW user_ids AS SELECT id FROM users;\n\
         CREATE VIEW user_ids_view AS SELECT id FROM user_ids;\n",
    )
    .await?;
    apply(&env).await?;

    env.write_sql_file(
        "views.sql",
        "CREATE MATERIALIZED VIEW user_ids AS SELECT id, 1 AS one FROM users;\n\
         CREATE VIEW user_ids_view AS SELECT id FROM user_ids;\n",
    )
    .await?;
    Ok(env)
}

async fn apply(env: &TestEnvironment) -> Result<pgmg::commands::ApplyResult, Box<dyn std::error::Error + Send + Sync>> {
    execute_apply(
        Some(env.migrations_dir.clone()),
        Some(env.sql_dir.clone()),
        env.connection_string.clone(),
        &PgmgConfig::default(),
    )
    .await
}

async fn connect(env: &TestEnvironment) -> Result<Client, Box<dyn std::error::Error + Send + Sync>> {
    let (client, connection) = tokio_postgres::connect(&env.connection_string, NoTls).await?;
    tokio::spawn(connection);
    Ok(client)
}

/// Every pgmg apply notification sent from now on, in order.
async fn listen(env: &TestEnvironment) -> Result<UnboundedReceiver<(String, String)>, Box<dyn std::error::Error + Send + Sync>> {
    let (client, mut connection) = tokio_postgres::connect(&env.connection_string, NoTls).await?;
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        use futures_util::StreamExt;
        let mut messages = futures_util::stream::poll_fn(move |cx| connection.poll_message(cx));
        while let Some(message) = messages.next().await {
            if let Ok(tokio_postgres::AsyncMessage::Notification(n)) = message {
                let _ = tx.send((n.channel().to_string(), n.payload().to_string()));
            }
        }
    });
    client
        .batch_execute(
            r#"LISTEN "pgmg.apply_initiated"; LISTEN "pgmg.apply_succeeded"; LISTEN "pgmg.apply_failed";"#,
        )
        .await?;
    // The LISTENs last as long as the session does.
    std::mem::forget(client);
    Ok(rx)
}

async fn next_notification(
    rx: &mut UnboundedReceiver<(String, String)>,
) -> Result<(String, String), Box<dyn std::error::Error + Send + Sync>> {
    Ok(tokio::time::timeout(RECV_TIMEOUT, rx.recv()).await?.expect("listener closed"))
}

async fn assert_no_more_notifications(rx: &mut UnboundedReceiver<(String, String)>) {
    let extra = tokio::time::timeout(Duration::from_secs(1), rx.recv()).await;
    assert!(extra.is_err(), "no further notification expected, got {:?}", extra);
}

/// Make the running apply lose `rounds` deadlocks in a row, then get out of
/// its way.
///
/// The blocker holds the materialized view (a read keeps its lock until the
/// transaction ends). Each round it waits for the apply
/// to queue behind that lock (by then the apply has dropped the view, and
/// holds its lock), then asks for the view: a cycle. The blocker's own
/// deadlock check is too far off to fire, so the apply's finds the cycle and
/// the apply is the victim. Rolling back to the savepoint gives the view's
/// lock back while keeping the materialized view's, ready for the next round.
async fn make_apply_lose_deadlocks(
    env: &TestEnvironment,
    rounds: u32,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let blocker = connect(env).await?;
    blocker
        .batch_execute(
            "SET deadlock_timeout = '10min';
             BEGIN;
             SELECT FROM user_ids LIMIT 0;",
        )
        .await?;

    for _ in 0..rounds {
        loop {
            let apply_is_waiting: bool = env
                .client
                .query_one(
                    "SELECT EXISTS (
                         SELECT 1 FROM pg_locks
                         WHERE relation = 'user_ids'::regclass AND NOT granted
                     )",
                    &[],
                )
                .await?
                .get(0);
            if apply_is_waiting {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        blocker
            .batch_execute(
                "SAVEPOINT round;
                 SELECT FROM user_ids_view LIMIT 0;
                 ROLLBACK TO SAVEPOINT round;",
            )
            .await?;
    }

    blocker.batch_execute("COMMIT").await?;
    Ok(())
}

async fn matview_has_new_column(env: &TestEnvironment) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
    Ok(env
        .client
        .query_one(
            "SELECT EXISTS (
                 SELECT 1 FROM pg_attribute
                 WHERE attrelid = 'user_ids'::regclass AND attname = 'one'
             )",
            &[],
        )
        .await?
        .get(0))
}

#[tokio::test]
async fn apply_retries_after_losing_a_deadlock() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let env = environment_with_pending_matview_change().await?;
    let mut notifications = listen(&env).await?;

    let (applied, blocker) = tokio::join!(apply(&env), make_apply_lose_deadlocks(&env, 1));
    blocker?;
    let applied = applied?;

    assert!(applied.errors.is_empty(), "errors: {:?}", applied.errors);
    // Nothing the rolled-back attempt recorded is reported twice.
    let mut updated = applied.objects_updated.clone();
    updated.sort();
    assert_eq!(updated, ["user_ids", "user_ids_view"], "updated: {:?}", applied.objects_updated);
    assert!(matview_has_new_column(&env).await?);

    // One apply as far as listeners can tell.
    assert_eq!(next_notification(&mut notifications).await?.0, "pgmg.apply_initiated");
    assert_eq!(next_notification(&mut notifications).await?.0, "pgmg.apply_succeeded");
    assert_no_more_notifications(&mut notifications).await;
    Ok(())
}

#[tokio::test]
async fn apply_fails_after_losing_every_attempt() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let env = environment_with_pending_matview_change().await?;
    let mut notifications = listen(&env).await?;

    // One deadlock per attempt the apply makes.
    let (applied, blocker) = tokio::join!(apply(&env), make_apply_lose_deadlocks(&env, 3));
    blocker?;
    let error = applied.expect_err("apply should fail once its attempts are spent");
    assert_eq!(error.to_string(), "Pre-drop failed");
    assert!(!matview_has_new_column(&env).await?);

    assert_eq!(next_notification(&mut notifications).await?.0, "pgmg.apply_initiated");
    let (channel, payload) = next_notification(&mut notifications).await?;
    assert_eq!(channel, "pgmg.apply_failed");
    let failed: serde_json::Value = serde_json::from_str(&payload)?;
    assert!(
        failed["error"].as_str().unwrap().contains("deadlock detected"),
        "error should carry the deadlock: {}",
        failed["error"]
    );
    assert_no_more_notifications(&mut notifications).await;
    Ok(())
}
