mod common;

use common::TestEnvironment;
use futures_util::{stream, StreamExt};
use pgmg::commands::plan::execute_plan;
use pgmg::notify::{ApplyInitiatedNotification, ApplySucceededNotification};
use pgmg::{apply_migrations, fingerprint, PgmgConfig};
use tokio_postgres::AsyncMessage;

fn config(env: &TestEnvironment) -> PgmgConfig {
    PgmgConfig {
        connection_string: Some(env.connection_string.clone()),
        migrations_dir: Some(env.migrations_dir.clone()),
        code_dir: Some(env.sql_dir.clone()),
        seed_dir: None,
        output_graph: None,
        development_mode: Some(false),
        emit_notify_events: Some(false),
        check_plpgsql: Some(false),
        tls: None,
    }
}

fn files_fingerprint(env: &TestEnvironment) -> String {
    fingerprint::from_dirs(Some(&env.migrations_dir), Some(&env.sql_dir)).unwrap()
}

#[tokio::test]
async fn apply_records_the_fingerprint_of_the_files_it_applied() -> Result<(), Box<dyn std::error::Error>> {
    let env = TestEnvironment::new().await?;
    assert_eq!(fingerprint::stored(&env.client).await?, None, "nothing applied yet");
    assert!(!fingerprint::was_recorded(&env.client, "anything").await?);

    // First apply: a fresh build, which runs outside a transaction.
    env.write_migration("001_items", "create table items (id int primary key, name text);").await?;
    env.write_sql_file("item_names.sql", "create view item_names as select id, name from items;").await?;
    let first = files_fingerprint(&env);
    assert!(apply_migrations(&config(&env)).await?.errors.is_empty());
    assert_eq!(fingerprint::stored(&env.client).await?, Some(first.clone()));

    // Second apply: transactional. The plan names the fingerprint it leads to.
    env.write_migration("002_price", "alter table items add column price int;").await?;
    env.write_sql_file("item_names.sql", "create view item_names as select id, name, price from items;").await?;
    let second = files_fingerprint(&env);
    assert_ne!(first, second);
    let plan = execute_plan(
        Some(env.migrations_dir.clone()),
        Some(env.sql_dir.clone()),
        env.connection_string.clone(),
        None,
    )
    .await?;
    assert_eq!(plan.fingerprint, second);
    assert_eq!(fingerprint::stored(&env.client).await?, Some(first.clone()), "planning records nothing");

    assert!(apply_migrations(&config(&env)).await?.errors.is_empty());
    assert_eq!(fingerprint::stored(&env.client).await?, Some(second.clone()));

    // Both are remembered: a client still at the first can tell it is behind
    // the database, and one built from files not applied yet that it is ahead.
    assert!(fingerprint::was_recorded(&env.client, &first).await?);
    assert!(fingerprint::was_recorded(&env.client, &second).await?);
    assert!(!fingerprint::was_recorded(&env.client, "not-applied-yet").await?);

    // An apply with nothing to do leaves it alone.
    assert!(apply_migrations(&config(&env)).await?.errors.is_empty());
    assert_eq!(fingerprint::stored(&env.client).await?, Some(second));
    Ok(())
}

#[tokio::test]
async fn a_failed_apply_keeps_the_previous_fingerprint() -> Result<(), Box<dyn std::error::Error>> {
    let env = TestEnvironment::new().await?;
    env.write_migration("001_items", "create table items (id int primary key);").await?;
    assert!(apply_migrations(&config(&env)).await?.errors.is_empty());
    let before = files_fingerprint(&env);

    env.write_migration("002_broken", "alter table no_such_table add column x int;").await?;
    assert_ne!(before, files_fingerprint(&env));
    let failed = match apply_migrations(&config(&env)).await {
        Ok(result) => !result.errors.is_empty(),
        Err(_) => true,
    };
    assert!(failed, "the broken migration must fail the apply");
    assert_eq!(
        fingerprint::stored(&env.client).await?,
        Some(before),
        "the rolled-back apply must not move the fingerprint"
    );
    assert!(
        !fingerprint::was_recorded(&env.client, &files_fingerprint(&env)).await?,
        "nor record the one it was aiming for"
    );
    Ok(())
}

#[tokio::test]
async fn files_that_change_without_a_schema_change_still_move_the_fingerprint() -> Result<(), Box<dyn std::error::Error>> {
    let env = TestEnvironment::new().await?;
    env.write_migration("001_items", "create table items (id int primary key);").await?;
    env.write_migration("002_noop", "select 1;").await?;
    assert!(apply_migrations(&config(&env)).await?.errors.is_empty());
    let before = files_fingerprint(&env);

    // Removing an applied migration's file leaves nothing to apply, but a
    // client built from these files carries a different fingerprint and must
    // still find it in the database.
    std::fs::remove_file(env.migrations_dir.join("002_noop.sql"))?;
    let after = files_fingerprint(&env);
    assert_ne!(before, after);
    let result = apply_migrations(&config(&env)).await?;
    assert!(result.errors.is_empty() && result.migrations_applied.is_empty());
    assert_eq!(fingerprint::stored(&env.client).await?, Some(after));
    Ok(())
}

#[tokio::test]
async fn lifecycle_events_carry_the_fingerprint() -> Result<(), Box<dyn std::error::Error>> {
    let env = TestEnvironment::new().await?;
    env.write_migration("001_items", "create table items (id int primary key);").await?;
    assert!(apply_migrations(&config(&env)).await?.errors.is_empty());

    let (listener, mut connection) = tokio_postgres::connect(&env.connection_string, tokio_postgres::NoTls).await?;
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        let mut messages = stream::poll_fn(move |cx| connection.poll_message(cx));
        while let Some(Ok(message)) = messages.next().await {
            if let AsyncMessage::Notification(n) = message {
                let _ = tx.send((n.channel().to_string(), n.payload().to_string()));
            }
        }
    });
    listener
        .batch_execute(r#"LISTEN "pgmg.apply_initiated"; LISTEN "pgmg.apply_succeeded";"#)
        .await?;

    env.write_migration("002_name", "alter table items add column name text;").await?;
    let target = files_fingerprint(&env);
    assert!(apply_migrations(&config(&env)).await?.errors.is_empty());

    let mut initiated = None;
    let mut succeeded = None;
    while initiated.is_none() || succeeded.is_none() {
        let (channel, payload) = tokio::time::timeout(std::time::Duration::from_secs(10), rx.recv())
            .await?
            .expect("listener connection closed");
        match channel.as_str() {
            "pgmg.apply_initiated" => initiated = Some(serde_json::from_str::<ApplyInitiatedNotification>(&payload)?),
            "pgmg.apply_succeeded" => succeeded = Some(serde_json::from_str::<ApplySucceededNotification>(&payload)?),
            _ => {}
        }
    }
    assert_eq!(initiated.unwrap().fingerprint, Some(target.clone()));
    assert_eq!(succeeded.unwrap().fingerprint, Some(target));
    Ok(())
}
