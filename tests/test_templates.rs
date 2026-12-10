mod common;

use common::TestEnvironment;
use pgmg::config::{ProfileSection, TemplateSection};
use pgmg::{PgmgConfig, Template, TemplateOutcome, TestDatabase, SCHEMA_PROFILE};
use tokio_postgres::NoTls;

type TestResult = Result<(), Box<dyn std::error::Error + Send + Sync>>;

const SEEDED: &str = "seeded";

struct Fixture {
    env: TestEnvironment,
    config: PgmgConfig,
    /// Names the server and what the templates are named after. The database
    /// in it need not exist, and the environment's own name is too long to
    /// prefix a template name with.
    connection_string: String,
    namespace: String,
}

impl Fixture {
    async fn new() -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let env = TestEnvironment::new().await?;
        let seed_dir = env.temp_dir.path().join("seeds");
        std::fs::create_dir(&seed_dir)?;
        std::fs::write(seed_dir.join("widgets.sql"), "insert into widget (name) values ('a'), ('b');")?;
        std::fs::write(seed_dir.join("unlisted.sql"), "insert into widget (name) values ('never');")?;

        env.write_migration("001_widget", "create table widget (name text not null);").await?;
        env.write_sql_file("widget_count.sql", "create function widget_count() returns bigint language sql as 'select count(*) from widget';").await?;

        let config = PgmgConfig {
            connection_string: Some(env.connection_string.clone()),
            migrations_dir: Some(env.migrations_dir.clone()),
            code_dir: Some(env.sql_dir.clone()),
            seed_dir: Some(seed_dir),
            profiles: Some([(SEEDED.to_string(), ProfileSection { seeds: vec!["widgets.sql".into()] })].into()),
            ..Default::default()
        };
        let namespace = format!("t{}", &env.database_name[env.database_name.len() - 8..]);
        let connection_string = env.connection_string.replace(&env.database_name, &namespace);
        Ok(Self { env, config, connection_string, namespace })
    }

    async fn ensure(&self, profile: &str) -> Result<Template, Box<dyn std::error::Error + Send + Sync>> {
        Template::ensure(&self.config, &self.connection_string, profile).await
    }

    async fn database_names(&self, prefix: &str) -> Result<Vec<String>, Box<dyn std::error::Error + Send + Sync>> {
        let rows = self.env.client.query(
            "select datname from pg_database where starts_with(datname, $1) order by datname",
            &[&format!("{}{}", self.namespace, prefix)],
        ).await?;
        Ok(rows.iter().map(|row| row.get(0)).collect())
    }
}

async fn scalar<T: for<'a> tokio_postgres::types::FromSql<'a>>(database: &TestDatabase, sql: &str) -> Result<T, Box<dyn std::error::Error + Send + Sync>> {
    let (client, connection) = tokio_postgres::connect(&database.connection_string, NoTls).await?;
    let connection = tokio::spawn(connection);
    let value = client.query_one(sql, &[]).await?.get(0);
    drop(client);
    let _ = connection.await;
    Ok(value)
}

#[tokio::test]
async fn template_is_built_once_and_reused() -> TestResult {
    let fixture = Fixture::new().await?;

    let first = fixture.ensure(SCHEMA_PROFILE).await?;
    assert_eq!(first.outcome(), &TemplateOutcome::Built);
    let second = fixture.ensure(SCHEMA_PROFILE).await?;
    assert_eq!(second.outcome(), &TemplateOutcome::Reused);
    assert_eq!(first.name(), second.name());

    let clone = first.clone_db().await?;
    assert_eq!(scalar::<i64>(&clone, "select widget_count()").await?, 0);
    clone.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn changed_code_and_new_migrations_derive_from_the_previous_template() -> TestResult {
    let fixture = Fixture::new().await?;
    let original = fixture.ensure(SCHEMA_PROFILE).await?;

    fixture.env.write_sql_file("widget_count.sql", "create function widget_count() returns bigint language sql as 'select count(*) + 100 from widget';").await?;
    let recoded = fixture.ensure(SCHEMA_PROFILE).await?;
    assert_eq!(recoded.outcome(), &TemplateOutcome::Derived { parent: original.name().to_string() });
    assert_ne!(recoded.name(), original.name());
    let clone = recoded.clone_db().await?;
    assert_eq!(scalar::<i64>(&clone, "select widget_count()").await?, 100);
    clone.cleanup().await?;

    fixture.env.write_migration("002_gadget", "create table gadget (id int);").await?;
    let migrated = fixture.ensure(SCHEMA_PROFILE).await?;
    assert_eq!(migrated.outcome(), &TemplateOutcome::Derived { parent: recoded.name().to_string() });
    let clone = migrated.clone_db().await?;
    assert_eq!(scalar::<i64>(&clone, "select count(*) from gadget").await?, 0);
    clone.cleanup().await?;

    // The original is untouched: a working tree still on the old SQL reuses it.
    let clone = original.clone_db().await?;
    assert_eq!(scalar::<i64>(&clone, "select widget_count()").await?, 0);
    clone.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn an_edited_migration_builds_from_an_empty_database() -> TestResult {
    let fixture = Fixture::new().await?;
    let _original = fixture.ensure(SCHEMA_PROFILE).await?;

    fixture.env.write_migration("001_widget", "create table widget (name text not null, colour text);").await?;
    let rebuilt = fixture.ensure(SCHEMA_PROFILE).await?;
    assert_eq!(rebuilt.outcome(), &TemplateOutcome::Built);
    let clone = rebuilt.clone_db().await?;
    assert_eq!(scalar::<i64>(&clone, "select count(colour) from widget").await?, 0);
    clone.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn seeded_profile_is_seeded_once_and_keeps_its_data_when_derived() -> TestResult {
    let fixture = Fixture::new().await?;
    let schema = fixture.ensure(SCHEMA_PROFILE).await?;

    let seeded = fixture.ensure(SEEDED).await?;
    assert_eq!(seeded.outcome(), &TemplateOutcome::Derived { parent: schema.name().to_string() });
    let clone = seeded.clone_db().await?;
    assert_eq!(scalar::<i64>(&clone, "select widget_count()").await?, 2);
    clone.cleanup().await?;

    fixture.env.write_sql_file("widget_count.sql", "create function widget_count() returns bigint language sql as 'select count(*) + 100 from widget';").await?;
    let recoded = fixture.ensure(SEEDED).await?;
    assert_eq!(recoded.outcome(), &TemplateOutcome::Derived { parent: seeded.name().to_string() });
    let clone = recoded.clone_db().await?;
    assert_eq!(scalar::<i64>(&clone, "select widget_count()").await?, 102, "seeded exactly once");
    clone.cleanup().await?;

    // A changed seed file cannot reuse the seeded data.
    std::fs::write(fixture.config.seed_dir.as_ref().unwrap().join("widgets.sql"), "insert into widget (name) values ('only');")?;
    let reseeded = fixture.ensure(SEEDED).await?;
    assert!(
        !matches!(reseeded.outcome(), TemplateOutcome::Derived { parent } if parent == recoded.name() || parent == seeded.name()),
        "derived from a template holding the old seed data: {:?}", reseeded.outcome()
    );
    let clone = reseeded.clone_db().await?;
    assert_eq!(scalar::<i64>(&clone, "select widget_count()").await?, 101);
    clone.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn seeded_profile_builds_without_a_schema_template() -> TestResult {
    let fixture = Fixture::new().await?;

    let seeded = fixture.ensure(SEEDED).await?;
    assert_eq!(seeded.outcome(), &TemplateOutcome::Built);
    let clone = seeded.clone_db().await?;
    assert_eq!(scalar::<i64>(&clone, "select widget_count()").await?, 2);
    clone.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn prelude_runs_before_the_migrations() -> TestResult {
    let mut fixture = Fixture::new().await?;
    let prelude = fixture.env.temp_dir.path().join("prelude.sql");
    std::fs::write(&prelude, "create schema stub; create table stub.job (id int);")?;
    fixture.config.template = Some(TemplateSection { prelude: Some(prelude), ..Default::default() });
    fixture.env.write_migration("002_uses_stub", "insert into stub.job values (1);").await?;

    let template = fixture.ensure(SCHEMA_PROFILE).await?;
    let clone = template.clone_db().await?;
    assert_eq!(scalar::<i64>(&clone, "select count(*) from stub.job").await?, 1);
    clone.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn rebuild_starts_from_an_empty_database_and_refuses_a_template_in_use() -> TestResult {
    let fixture = Fixture::new().await?;
    let in_use = fixture.ensure(SCHEMA_PROFILE).await?;

    let refused = Template::rebuild(&fixture.config, &fixture.connection_string, SCHEMA_PROFILE).await;
    assert!(refused.is_err_and(|e| e.to_string().contains("in use")));

    let name = in_use.name().to_string();
    drop(in_use);
    // The lock is released when the session closes, which the drop only starts.
    let mut rebuilt = Template::rebuild(&fixture.config, &fixture.connection_string, SCHEMA_PROFILE).await;
    for _ in 0..50 {
        if rebuilt.is_ok() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        rebuilt = Template::rebuild(&fixture.config, &fixture.connection_string, SCHEMA_PROFILE).await;
    }
    let rebuilt = rebuilt?;
    assert_eq!(rebuilt.outcome(), &TemplateOutcome::Built);
    assert_eq!(rebuilt.name(), name);
    Ok(())
}

#[tokio::test]
async fn concurrent_ensures_build_one_template() -> TestResult {
    let fixture = Fixture::new().await?;

    let (a, b, c) = tokio::join!(
        fixture.ensure(SCHEMA_PROFILE),
        fixture.ensure(SCHEMA_PROFILE),
        fixture.ensure(SCHEMA_PROFILE),
    );
    let outcomes = [a?, b?, c?].map(|template| template.outcome().clone());
    assert_eq!(outcomes.iter().filter(|outcome| **outcome == TemplateOutcome::Built).count(), 1, "{outcomes:?}");
    assert_eq!(outcomes.iter().filter(|outcome| **outcome == TemplateOutcome::Reused).count(), 2, "{outcomes:?}");
    assert_eq!(fixture.database_names("_tpl_").await?.len(), 1);
    Ok(())
}

#[tokio::test]
async fn old_templates_are_pruned_unless_in_use() -> TestResult {
    let mut fixture = Fixture::new().await?;
    fixture.config.template = Some(TemplateSection { keep: Some(2), ..Default::default() });

    let held = fixture.ensure(SCHEMA_PROFILE).await?;
    let mut names = vec![held.name().to_string()];
    for revision in 1..=3 {
        fixture.env.write_sql_file("widget_count.sql", &format!(
            "create function widget_count() returns bigint language sql as 'select count(*) + {revision} from widget';"
        )).await?;
        // Dropped at once: nothing holds these.
        names.push(fixture.ensure(SCHEMA_PROFILE).await?.name().to_string());
        // The use lock goes with the session, which closes asynchronously.
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    }

    let remaining = fixture.database_names("_tpl_").await?;
    assert!(remaining.contains(&names[0]), "the template a run holds survives: {remaining:?}");
    assert!(!remaining.contains(&names[1]), "the oldest unheld template is pruned: {remaining:?}");
    assert!(remaining.contains(&names[2]) && remaining.contains(&names[3]), "the newest two are kept: {remaining:?}");
    Ok(())
}

#[tokio::test]
async fn abandoned_clones_are_swept_and_live_ones_are_not() -> TestResult {
    let fixture = Fixture::new().await?;

    let dead_run = fixture.ensure(SCHEMA_PROFILE).await?;
    let abandoned = dead_run.clone_db().await?;
    let abandoned_name = abandoned.name.clone();
    // Neither dropped nor cleaned up, as when the process is killed.
    std::mem::forget(abandoned);

    let live_run = fixture.ensure(SCHEMA_PROFILE).await?;
    let live = live_run.clone_db().await?;
    assert!(fixture.database_names("_test_").await?.contains(&abandoned_name), "its run is still alive");

    drop(dead_run);
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    let _next_run = fixture.ensure(SCHEMA_PROFILE).await?;

    let clones = fixture.database_names("_test_").await?;
    assert!(!clones.contains(&abandoned_name), "{clones:?}");
    assert!(clones.contains(&live.name), "{clones:?}");
    live.cleanup().await?;
    Ok(())
}

/// A template apply runs without a transaction, where SAVEPOINT is an error;
/// a deleted comment and a deleted cron job are both dropped tolerantly.
#[tokio::test]
async fn deleted_comments_and_cron_jobs_derive_from_the_previous_template() -> TestResult {
    let mut fixture = Fixture::new().await?;
    let prelude = fixture.env.temp_dir.path().join("prelude.sql");
    std::fs::write(&prelude, "
        create schema cron;
        create table cron.job (jobname text primary key);
        create function cron.schedule(text, text, text) returns bigint language sql
            as 'insert into cron.job values ($1) on conflict do nothing; select 1::bigint';
        create function cron.unschedule(text) returns boolean language sql
            as 'delete from cron.job where jobname = $1; select true';
    ")?;
    fixture.config.template = Some(TemplateSection { prelude: Some(prelude), ..Default::default() });

    fixture.env.write_sql_file("widget_count.sql", "
        create function widget_count() returns bigint language sql as 'select count(*) from widget';
        comment on function widget_count() is 'How many widgets there are';
    ").await?;
    fixture.env.write_sql_file("count_job.sql", "select cron.schedule('count_job', '* * * * *', 'select widget_count()');").await?;
    let original = fixture.ensure(SCHEMA_PROFILE).await?;
    assert_eq!(original.outcome(), &TemplateOutcome::Built);

    fixture.env.write_sql_file("widget_count.sql", "create function widget_count() returns bigint language sql as 'select count(*) from widget';").await?;
    fixture.env.delete_sql_file("count_job.sql").await?;
    let derived = fixture.ensure(SCHEMA_PROFILE).await?;
    assert_eq!(derived.outcome(), &TemplateOutcome::Derived { parent: original.name().to_string() });

    let clone = derived.clone_db().await?;
    assert_eq!(scalar::<Option<String>>(&clone, "select obj_description('widget_count()'::regprocedure)").await?, None);
    assert_eq!(scalar::<i64>(&clone, "select count(*) from cron.job").await?, 0);
    clone.cleanup().await?;
    Ok(())
}

/// Nothing is logged while a template is built, so the error itself has to
/// say what failed.
#[tokio::test]
async fn a_failed_derive_reports_the_database_error() -> TestResult {
    let fixture = Fixture::new().await?;
    fixture.ensure(SCHEMA_PROFILE).await?;

    fixture.env.write_migration("002_gadget", "create table gadget (id no_such_type);").await?;
    let error = fixture.ensure(SCHEMA_PROFILE).await.err().expect("the migration cannot apply").to_string();
    assert!(error.contains("up to date: Migration failed"), "{error}");
    assert!(error.contains("002_gadget") && error.contains("no_such_type"), "{error}");
    Ok(())
}
