//! Schema fingerprint: one value that names the schema a set of files
//! describes, so a client can ask "is this database at the schema I was built
//! for?" with a single-row read.
//!
//! The fingerprint is computed from the files alone: the names of the
//! migrations and the type, name and DDL hash of every managed object. It is
//! exactly the state `pgmg plan` compares the database against, so two
//! checkouts have the same fingerprint when, and only when, applying one after
//! the other would leave nothing to do. Like the plan, it ignores the contents
//! of migrations (they are tracked by name) and anything the DDL hash ignores
//! (comments, blank lines).
//!
//! `pgmg apply` records the fingerprint of the files it applied in
//! `pgmg.pgmg_fingerprint`, in the same transaction as the changes. A client
//! built from those files embeds [`from_dirs`]'s result (or reads `pgmg
//! fingerprint` in its build) and compares it with [`stored`] at run time: a
//! process started ahead of its schema waits until they match, and one that
//! has been left behind by a later apply can tell without having been
//! connected to hear the apply's NOTIFY. Every fingerprint the database has
//! been at is kept in `pgmg.pgmg_fingerprint_log`, so a client that does not
//! match can tell being behind the database from being ahead of it
//! ([`was_recorded`]).

use std::path::Path;

use sha2::{Digest, Sha256};
use tokio_postgres::GenericClient;

use crate::db::scanner::{scan_migrations_sync, scan_sql_files_sync};
use crate::sql::objects::state_object_name;
use crate::sql::SqlObject;
use crate::BuiltinCatalog;

/// Bumped whenever the way the fingerprint is derived changes, so values from
/// different derivations can never compare equal.
const VERSION: &str = "pgmg-fingerprint-v1";

/// Fingerprint of a set of migration names and managed objects. The order of
/// either input does not matter.
pub fn of<'a>(migration_names: impl IntoIterator<Item = &'a str>, objects: &[SqlObject]) -> String {
    let mut migrations: Vec<&str> = migration_names.into_iter().collect();
    migrations.sort_unstable();
    migrations.dedup();

    let mut entries: Vec<(String, String, &str)> = objects
        .iter()
        .map(|object| {
            (
                format!("{:?}", object.object_type),
                state_object_name(&object.object_type, &object.qualified_name, object.trigger_table.as_ref()),
                object.ddl_hash.as_str(),
            )
        })
        .collect();
    entries.sort_unstable();

    // Every field is length-prefixed, so no choice of names can make two
    // different sets hash the same input.
    let mut hasher = Sha256::new();
    let mut field = |value: &str| {
        hasher.update((value.len() as u64).to_be_bytes());
        hasher.update(value.as_bytes());
    };
    field(VERSION);
    field(&migrations.len().to_string());
    for name in migrations {
        field(name);
    }
    field(&entries.len().to_string());
    for (object_type, name, ddl_hash) in &entries {
        field(object_type);
        field(name);
        field(ddl_hash);
    }
    format!("{:x}", hasher.finalize())
}

/// Fingerprint of the schema the given directories describe. Reads only the
/// files; no database is involved, so this is usable from a build script.
pub fn from_dirs(
    migrations_dir: Option<&Path>,
    code_dir: Option<&Path>,
) -> Result<String, Box<dyn std::error::Error>> {
    let migrations = match migrations_dir {
        Some(dir) => scan_migrations_sync(dir)?,
        None => Vec::new(),
    };
    let objects = match code_dir {
        // The catalog only filters dependencies, which the fingerprint does
        // not read, so the built-in one gives the same result as a database's.
        Some(dir) => scan_sql_files_sync(dir, &BuiltinCatalog::new())?,
        None => Vec::new(),
    };
    Ok(of(migrations.iter().map(|m| m.name.as_str()), &objects))
}

/// The fingerprint recorded by the last successful `pgmg apply`, or `None`
/// when there is none: the database has never been applied to, the last apply
/// was by a pgmg that predates fingerprints, or an apply outside a transaction
/// (a fresh build) is under way or failed part-way.
pub async fn stored<C: GenericClient>(client: &C) -> Result<Option<String>, tokio_postgres::Error> {
    let exists: bool = client
        .query_one("SELECT to_regclass('pgmg.pgmg_fingerprint') IS NOT NULL", &[])
        .await?
        .get(0);
    if !exists {
        return Ok(None);
    }
    let row = client
        .query_opt("SELECT fingerprint FROM pgmg.pgmg_fingerprint", &[])
        .await?;
    Ok(row.map(|row| row.get(0)))
}

/// Record `fingerprint` as the schema the database is at. A no-op when it is
/// already recorded, so an apply with nothing to do does not write.
pub(crate) async fn store<C: GenericClient>(client: &C, fingerprint: &str) -> Result<(), tokio_postgres::Error> {
    client
        .execute(
            "INSERT INTO pgmg.pgmg_fingerprint (fingerprint) VALUES ($1)
             ON CONFLICT (singleton) DO UPDATE
                SET fingerprint = EXCLUDED.fingerprint, updated_at = NOW()
              WHERE pgmg.pgmg_fingerprint.fingerprint IS DISTINCT FROM EXCLUDED.fingerprint",
            &[&fingerprint],
        )
        .await?;
    client
        .execute(
            "INSERT INTO pgmg.pgmg_fingerprint_log (fingerprint) VALUES ($1) ON CONFLICT DO NOTHING",
            &[&fingerprint],
        )
        .await?;
    Ok(())
}

/// Whether the database has ever been at `fingerprint`, now or before.
///
/// This is what tells a client whose fingerprint differs from [`stored`] which
/// side of the database it is on. One that was recorded is behind: a later
/// apply moved the schema on (an old version still running, or restarted by a
/// rollback). One that was never recorded is ahead: its schema has not been
/// applied yet, and waiting for it makes sense. A schema that returns to an
/// earlier fingerprint (a revert) reads as behind until its apply lands.
pub async fn was_recorded<C: GenericClient>(client: &C, fingerprint: &str) -> Result<bool, tokio_postgres::Error> {
    let exists: bool = client
        .query_one("SELECT to_regclass('pgmg.pgmg_fingerprint_log') IS NOT NULL", &[])
        .await?
        .get(0);
    if !exists {
        return Ok(false);
    }
    let row = client
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM pgmg.pgmg_fingerprint_log WHERE fingerprint = $1)",
            &[&fingerprint],
        )
        .await?;
    Ok(row.get(0))
}

/// Forget the recorded fingerprint: the database is about to be changed
/// outside a transaction, and until that finishes it matches no set of files.
pub(crate) async fn clear<C: GenericClient>(client: &C) -> Result<(), tokio_postgres::Error> {
    client.execute("DELETE FROM pgmg.pgmg_fingerprint", &[]).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::{Dependencies, ObjectType, QualifiedIdent};

    fn object(object_type: ObjectType, name: &str, ddl: &str) -> SqlObject {
        SqlObject::new(
            object_type,
            QualifiedIdent::from_qualified_name(name),
            ddl.to_string(),
            Dependencies::default(),
            None,
        )
    }

    fn sample() -> Vec<SqlObject> {
        vec![
            object(ObjectType::View, "api.items", "create view api.items as select 1 as id"),
            object(ObjectType::Function, "api.get_item", "create function api.get_item() returns int language sql as $$ select 1 $$"),
        ]
    }

    #[test]
    fn is_independent_of_input_order() {
        let objects = sample();
        let reversed: Vec<SqlObject> = objects.iter().rev().cloned().collect();
        assert_eq!(of(["001_a", "002_b"], &objects), of(["002_b", "001_a"], &reversed));
    }

    #[test]
    fn changes_with_a_migration_or_an_object() {
        let objects = sample();
        let base = of(["001_a"], &objects);

        assert_ne!(base, of(["001_a", "002_b"], &objects), "a new migration");
        assert_ne!(base, of([], &objects), "a removed migration");

        let mut edited = sample();
        edited[0] = object(ObjectType::View, "api.items", "create view api.items as select 2 as id");
        assert_ne!(base, of(["001_a"], &edited), "an edited object");

        assert_ne!(base, of(["001_a"], &objects[..1]), "a removed object");

        let mut retyped = sample();
        retyped[0] = object(ObjectType::MaterializedView, "api.items", "create view api.items as select 1 as id");
        assert_ne!(base, of(["001_a"], &retyped), "the same name as another kind of object");
    }

    #[test]
    fn ignores_what_the_ddl_hash_ignores() {
        let commented = vec![
            object(ObjectType::View, "api.items", "-- the items\ncreate view api.items as select 1 as id"),
            sample().remove(1),
        ];
        assert_eq!(of(["001_a"], &sample()), of(["001_a"], &commented));
    }

    #[test]
    fn a_migration_name_is_not_confused_with_an_object() {
        // Same strings, split differently between the two lists.
        let as_migrations = of(["a", "b"], &[]);
        let as_one = of(["ab"], &[]);
        assert_ne!(as_migrations, as_one);
    }

    #[test]
    fn from_dirs_reads_files_and_skips_tests() {
        let dir = tempfile::tempdir().unwrap();
        let migrations = dir.path().join("migrations");
        let code = dir.path().join("code");
        std::fs::create_dir_all(&migrations).unwrap();
        std::fs::create_dir_all(code.join("nested")).unwrap();
        std::fs::write(migrations.join("001_a.sql"), "create table t (id int);").unwrap();
        std::fs::write(code.join("nested/v.sql"), "create view v as select id from t;").unwrap();

        let first = from_dirs(Some(&migrations), Some(&code)).unwrap();
        assert_eq!(first, from_dirs(Some(&migrations), Some(&code)).unwrap());
        assert_eq!(first.len(), 64);

        // A migration's contents are not part of the fingerprint, and neither
        // is a test file.
        std::fs::write(migrations.join("001_a.sql"), "create table t (id bigint);").unwrap();
        std::fs::write(code.join("nested/v.test.sql"), "select 1;").unwrap();
        assert_eq!(first, from_dirs(Some(&migrations), Some(&code)).unwrap());

        std::fs::write(code.join("nested/v.sql"), "create view v as select id, 1 as one from t;").unwrap();
        assert_ne!(first, from_dirs(Some(&migrations), Some(&code)).unwrap());

        assert_ne!(from_dirs(None, None).unwrap(), first);
    }
}
