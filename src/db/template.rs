//! Template databases: what test databases are cloned from.
//!
//! A template is an immutable database named after a fingerprint of what it
//! holds (`<database>_tpl_<profile>_<fingerprint>`): the prelude, the
//! migrations, the managed code and the profile's seed files. Whether the
//! template for a working tree exists is therefore one catalog lookup, and two
//! working trees with different SQL never share one.
//!
//! Every template is built the same way: clone a parent, bring the clone up to
//! date with an ordinary apply, publish it. The parent is the newest template
//! the apply can start from (one whose migrations are a prefix of those on
//! disk), so an edited function costs a clone and an incremental apply. With no
//! such parent the build starts from an empty database.
//!
//! All locks are advisory locks taken in the server's `postgres` database:
//! - a *use* lock per template, shared by every run cloning from it and taken
//!   exclusively to drop it;
//! - a *build* lock per template, held while building it;
//! - a *run* lock per `Template` handle, which is how a later run tells a live
//!   run's clones from abandoned ones.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio_postgres::error::SqlState;
use tokio_postgres::Client;
use tracing::{debug, info, warn};

use crate::config::PgmgConfig;
use crate::db::connection::connect_with_url;
use crate::db::scanner::scan_migrations;
use crate::db::test_utils::{build_connection_string, parse_connection_string, ConnectionComponents, TestDatabase};

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// The built-in profile with no seed files: migrations and managed code only.
pub const SCHEMA_PROFILE: &str = "schema";

/// Bumped when a template built by an older pgmg must not be reused or derived from.
const FORMAT: u32 = 1;
const DEFAULT_KEEP: usize = 3;
const BUILDING_SUFFIX: &str = "_building";
const MAX_IDENTIFIER_LEN: usize = 63;

/// What a template holds, stored as its database comment so that choosing a
/// parent never has to connect to a candidate.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct Metadata {
    pgmg_template: u32,
    profile: String,
    base: String,
    seed: String,
    migrations: usize,
    migration_prefix: String,
}

/// The content a template is named after.
#[derive(Debug, Clone)]
pub struct Fingerprint {
    /// The pgmg template format and the prelude.
    base: String,
    /// `migration_chain[n]` identifies the first `n` migrations in name order.
    migration_chain: Vec<String>,
    code: String,
    /// Empty for a profile without seed files.
    seed: String,
}

impl Fingerprint {
    pub fn compute(config: &PgmgConfig, profile: &str) -> Result<Self, BoxError> {
        let mut base = Sha256::new();
        base.update(FORMAT.to_le_bytes());
        if let Some(prelude) = prelude_path(config) {
            hash_named(&mut base, "prelude", &fs::read(prelude).map_err(|e| format!("Cannot read prelude {}: {e}", prelude.display()))?);
        }
        for extension in config.template.iter().flat_map(|template| &template.skip_extensions) {
            hash_named(&mut base, "skip_extension", extension.as_bytes());
        }

        let mut migration_chain = vec![hex(Sha256::new())];
        if let Some(dir) = &config.migrations_dir {
            for migration in scan_migrations_sync(dir)? {
                let mut link = Sha256::new();
                link.update(migration_chain.last().expect("chain starts non-empty"));
                hash_named(&mut link, &migration.name, &fs::read(&migration.path)?);
                migration_chain.push(hex(link));
            }
        }

        let mut code = Sha256::new();
        if let Some(dir) = &config.code_dir {
            let mut files = Vec::new();
            collect_code_files(dir, &mut files)?;
            files.sort();
            for file in files {
                let relative = file.strip_prefix(dir).unwrap_or(&file).to_string_lossy().into_owned();
                // Hashed as apply hashes an object's DDL, so that an edit apply
                // would not act on (a comment, whitespace) keeps the template.
                let normalized = crate::sql::objects::calculate_ddl_hash(&fs::read_to_string(&file)?);
                hash_named(&mut code, &relative, normalized.as_bytes());
            }
        }

        let seed_files = config.profile_seed_files(profile)?;
        let seed = if seed_files.is_empty() {
            String::new()
        } else {
            seed_fingerprint(&seed_files, config.seed_dir.as_deref())?
        };

        Ok(Self { base: hex(base), migration_chain, code: hex(code), seed })
    }

    /// The twelve hex digits a template of this content is named with.
    fn id(&self, profile: &str) -> String {
        let mut id = Sha256::new();
        for part in [&self.base, self.migration_chain.last().expect("chain starts non-empty"), &self.code, &self.seed] {
            hash_named(&mut id, "", part.as_bytes());
        }
        id.update(profile);
        hex(id)[..12].to_string()
    }

    fn metadata(&self, profile: &str) -> Metadata {
        Metadata {
            pgmg_template: FORMAT,
            profile: profile.to_string(),
            base: self.base.clone(),
            seed: self.seed.clone(),
            migrations: self.migration_chain.len() - 1,
            migration_prefix: self.migration_chain.last().expect("chain starts non-empty").clone(),
        }
    }

    /// Whether an apply of this working tree can start from a template holding
    /// `parent`: same prelude, and every migration it ran is still on disk,
    /// unedited, with none on disk sorting before the last of them.
    fn can_derive_from(&self, parent: &Metadata) -> bool {
        parent.pgmg_template == FORMAT
            && parent.base == self.base
            && self.migration_chain.get(parent.migrations) == Some(&parent.migration_prefix)
    }
}

fn hex(hasher: Sha256) -> String {
    format!("{:x}", hasher.finalize())
}

/// Hash a name and its content so that neither can run into the other.
fn hash_named(hasher: &mut Sha256, name: &str, content: &[u8]) {
    hasher.update((name.len() as u64).to_le_bytes());
    hasher.update(name);
    hasher.update((content.len() as u64).to_le_bytes());
    hasher.update(content);
}

fn scan_migrations_sync(dir: &Path) -> Result<Vec<crate::db::scanner::MigrationFile>, BoxError> {
    // scan_migrations is async in signature only.
    futures_util::FutureExt::now_or_never(scan_migrations(dir))
        .expect("scan_migrations does not suspend")
}

/// The managed code an apply reads: every `.sql` under the code directory but
/// the pgTAP tests, as the scanner has it.
fn collect_code_files(dir: &Path, files: &mut Vec<PathBuf>) -> Result<(), BoxError> {
    if !dir.exists() {
        return Ok(());
    }
    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        if path.is_dir() {
            collect_code_files(&path, files)?;
        } else if path.extension().and_then(|e| e.to_str()) == Some("sql")
            && !path.file_name().and_then(|n| n.to_str()).is_some_and(|n| n.contains(".test."))
        {
            files.push(path);
        }
    }
    Ok(())
}

/// Seed files by content, and the data files they load by name, size and
/// modification time: those run to hundreds of megabytes, too much to read on
/// every test run. A data file is any quoted string in a seed file whose last
/// path component names a file beside that seed file or in the seed directory
/// (the directory part is often a path on the server, e.g.
/// `COPY ... FROM '/srv/seeds/product.csv'`).
fn seed_fingerprint(seed_files: &[PathBuf], seed_dir: Option<&Path>) -> Result<String, BoxError> {
    let literal = regex::Regex::new(r"'([^'\n]+)'").expect("valid regex");
    let mut hasher = Sha256::new();
    for seed_file in seed_files {
        let content = fs::read_to_string(seed_file)?;
        let name = seed_file.file_name().unwrap_or_default().to_string_lossy();
        hash_named(&mut hasher, &name, content.as_bytes());

        let beside = seed_file.parent().unwrap_or(Path::new("."));
        let data_files: BTreeSet<PathBuf> = literal
            .captures_iter(&content)
            .filter_map(|capture| Path::new(&capture[1]).file_name().map(|name| name.to_owned()))
            .flat_map(|name| [Some(beside), seed_dir].into_iter().flatten().map(move |dir| dir.join(&name)))
            .filter(|path| path != seed_file && path.is_file())
            .collect();
        for data_file in data_files {
            let stat = fs::metadata(&data_file)?;
            let modified = stat.modified()?.duration_since(UNIX_EPOCH).unwrap_or_default().as_nanos();
            let name = data_file.file_name().unwrap_or_default().to_string_lossy();
            hash_named(&mut hasher, &name, format!("{}:{modified}", stat.len()).as_bytes());
        }
    }
    Ok(hex(hasher))
}

fn prelude_path(config: &PgmgConfig) -> Option<&PathBuf> {
    config.template.as_ref().and_then(|template| template.prelude.as_ref())
}

/// How the template a run uses came to exist.
#[derive(Debug, Clone, PartialEq)]
pub enum Outcome {
    /// It was already there.
    Reused,
    /// Cloned from `parent` and brought up to date.
    Derived { parent: String },
    /// Built from an empty database.
    Built,
}

/// How clones of a template are created.
#[derive(Debug, Clone, Default)]
pub struct CloneOptions {
    /// `STRATEGY` of the `CREATE DATABASE` (PostgreSQL 15+).
    pub strategy: Option<String>,
    pub tablespace: Option<String>,
}

/// One row of `Template::list`.
#[derive(Debug, Clone, Serialize)]
pub struct TemplateInfo {
    pub name: String,
    pub profile: String,
    pub size_bytes: i64,
}

/// A template database this process may clone from for as long as the value
/// lives: it holds the locks that keep the template from being dropped and that
/// mark this run's clones as live.
pub struct Template {
    name: String,
    outcome: Outcome,
    elapsed: Duration,
    components: ConnectionComponents,
    run_id: String,
    clones: AtomicU64,
    clone_options: CloneOptions,
    /// Session holding the use and run locks. Never queried after `ensure`.
    _locks: Client,
}

impl Template {
    /// The template for the working tree `config` describes, built if it does
    /// not exist. `connection_string` names the server and the database the
    /// templates are named after; nothing is read from or written to that
    /// database itself.
    pub async fn ensure(config: &PgmgConfig, connection_string: &str, profile: &str) -> Result<Self, BoxError> {
        Self::obtain(config, connection_string, profile, false).await
    }

    /// Like `ensure`, but builds the template from an empty database even if
    /// it, or a parent it could be derived from, exists.
    pub async fn rebuild(config: &PgmgConfig, connection_string: &str, profile: &str) -> Result<Self, BoxError> {
        Self::obtain(config, connection_string, profile, true).await
    }

    async fn obtain(config: &PgmgConfig, connection_string: &str, profile: &str, mut from_scratch: bool) -> Result<Self, BoxError> {
        let started = Instant::now();
        validate_profile_name(profile)?;
        let components = parse_connection_string(connection_string)?;
        let fingerprint = Fingerprint::compute(config, profile)?;
        let name = format!("{}_tpl_{}_{}", components.database, profile, fingerprint.id(profile));
        if name.len() + BUILDING_SUFFIX.len() > MAX_IDENTIFIER_LEN {
            return Err(format!("Template name '{name}' is too long for a PostgreSQL identifier; shorten the database or profile name").into());
        }

        let admin = connect_admin(&components).await?;
        let run_id = new_run_id();
        lock(&admin, &run_key(&components.database, &run_id), LockMode::Exclusive).await?;
        sweep_abandoned(&admin, &components).await;

        let mut outcome = Outcome::Reused;
        loop {
            // Waits out a concurrent drop of this template.
            lock(&admin, &use_key(&name), LockMode::Shared).await?;
            if !from_scratch && database_exists(&admin, &name).await? {
                break;
            }
            unlock(&admin, &use_key(&name), LockMode::Shared).await?;

            // Waits out a concurrent build of this template, which the next
            // turn of the loop then finds.
            lock(&admin, &build_key(&name), LockMode::Exclusive).await?;
            let built = if !from_scratch && database_exists(&admin, &name).await? {
                Ok(None)
            } else {
                build(&admin, config, &components, profile, &fingerprint, &name, from_scratch).await.map(Some)
            };
            unlock(&admin, &build_key(&name), LockMode::Exclusive).await?;
            if let Some(how) = built? {
                outcome = how;
                prune(&admin, &components.database, profile, &name, keep(config)).await;
            }
            from_scratch = false;
        }

        let options = config.template.clone().unwrap_or_default();
        Ok(Self {
            name,
            outcome,
            elapsed: started.elapsed(),
            components,
            run_id,
            clones: AtomicU64::new(0),
            clone_options: CloneOptions { strategy: options.clone_strategy, tablespace: options.clone_tablespace },
            _locks: admin,
        })
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn outcome(&self) -> &Outcome {
        &self.outcome
    }

    /// How long `ensure` took.
    pub fn elapsed(&self) -> Duration {
        self.elapsed
    }

    /// Replace the clone options read from `[template]` in the configuration.
    pub fn set_clone_options(&mut self, options: CloneOptions) {
        self.clone_options = options;
    }

    /// A new database holding what the template holds, dropped when the
    /// returned value is. Safe to call from many tasks at once.
    pub async fn clone_db(&self) -> Result<TestDatabase, BoxError> {
        let sequence = self.clones.fetch_add(1, Ordering::Relaxed);
        let clone_name = format!("{}_test_{}_{}", self.components.database, self.run_id, sequence);

        let mut sql = format!("CREATE DATABASE {} TEMPLATE {}", quote_ident(&clone_name), quote_ident(&self.name));
        if let Some(strategy) = &self.clone_options.strategy {
            sql.push_str(&format!(" STRATEGY = {}", quote_ident(strategy)));
        }
        if let Some(tablespace) = &self.clone_options.tablespace {
            sql.push_str(&format!(" TABLESPACE {}", quote_ident(tablespace)));
        }

        // Its own connection: clones are created concurrently, and statements
        // on one session run one at a time.
        let admin = connect_admin(&self.components).await?;
        admin.execute(&sql, &[]).await
            .map_err(|e| format!("Failed to clone template {}: {}", self.name, describe(&e)))?;

        Ok(TestDatabase::adopt(&self.components, clone_name))
    }

    /// The templates on the server named after the database in `connection_string`.
    pub async fn list(connection_string: &str) -> Result<Vec<TemplateInfo>, BoxError> {
        let components = parse_connection_string(connection_string)?;
        let admin = connect_admin(&components).await?;
        let rows = admin.query(
            "SELECT datname, shobj_description(oid, 'pg_database'), pg_database_size(oid) \
             FROM pg_database WHERE starts_with(datname, $1) ORDER BY oid DESC",
            &[&template_prefix(&components.database)],
        ).await?;
        Ok(rows.iter().filter_map(|row| {
            let metadata = parse_metadata(row.get(1))?;
            Some(TemplateInfo { name: row.get(0), profile: metadata.profile, size_bytes: row.get(2) })
        }).collect())
    }
}

fn keep(config: &PgmgConfig) -> usize {
    config.template.as_ref().and_then(|template| template.keep).unwrap_or(DEFAULT_KEEP).max(1)
}

fn validate_profile_name(profile: &str) -> Result<(), BoxError> {
    let valid = !profile.is_empty() && profile.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
    if valid {
        Ok(())
    } else {
        Err(format!("Invalid profile name '{profile}': use lowercase letters, digits and underscores").into())
    }
}

fn template_prefix(database: &str) -> String {
    format!("{database}_tpl_")
}

fn clone_prefix(database: &str) -> String {
    format!("{database}_test_")
}

fn new_run_id() -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let mut hasher = Sha256::new();
    hasher.update(std::process::id().to_le_bytes());
    hasher.update(SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_nanos().to_le_bytes());
    hasher.update(COUNTER.fetch_add(1, Ordering::Relaxed).to_le_bytes());
    hex(hasher)[..8].to_string()
}

fn quote_ident(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}

fn describe(error: &tokio_postgres::Error) -> String {
    error.as_db_error().map(|db| db.message().to_string()).unwrap_or_else(|| error.to_string())
}

async fn connect_admin(components: &ConnectionComponents) -> Result<Client, BoxError> {
    connect(&build_connection_string(components, "postgres")).await
}

async fn connect(url: &str) -> Result<Client, BoxError> {
    let (client, connection) = connect_with_url(url).await?;
    connection.spawn();
    Ok(client)
}

#[derive(Clone, Copy)]
enum LockMode {
    Shared,
    Exclusive,
}

/// Advisory lock keys must not depend on the compiler that built pgmg: the CLI
/// and a test harness linking the library take the same locks.
fn lock_key(kind: &str, name: &str) -> i64 {
    let mut hasher = Sha256::new();
    hash_named(&mut hasher, kind, name.as_bytes());
    let digest = hasher.finalize();
    i64::from_le_bytes(digest[..8].try_into().expect("eight bytes"))
}

fn use_key(template: &str) -> i64 {
    lock_key("pgmg-template-use", template)
}

fn build_key(template: &str) -> i64 {
    lock_key("pgmg-template-build", template)
}

fn run_key(database: &str, run_id: &str) -> i64 {
    lock_key("pgmg-template-run", &format!("{database}/{run_id}"))
}

async fn lock(admin: &Client, key: &i64, mode: LockMode) -> Result<(), BoxError> {
    let sql = match mode {
        LockMode::Shared => "SELECT pg_advisory_lock_shared($1)",
        LockMode::Exclusive => "SELECT pg_advisory_lock($1)",
    };
    admin.execute(sql, &[key]).await?;
    Ok(())
}

async fn try_lock_exclusive(admin: &Client, key: &i64) -> Result<bool, BoxError> {
    Ok(admin.query_one("SELECT pg_try_advisory_lock($1)", &[key]).await?.get(0))
}

async fn unlock(admin: &Client, key: &i64, mode: LockMode) -> Result<(), BoxError> {
    let sql = match mode {
        LockMode::Shared => "SELECT pg_advisory_unlock_shared($1)",
        LockMode::Exclusive => "SELECT pg_advisory_unlock($1)",
    };
    admin.execute(sql, &[key]).await?;
    Ok(())
}

async fn database_exists(admin: &Client, name: &str) -> Result<bool, BoxError> {
    Ok(admin.query_one("SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = $1)", &[&name]).await?.get(0))
}

async fn drop_database(admin: &Client, name: &str) -> Result<(), BoxError> {
    // IS_TEMPLATE has no IF EXISTS; a database that is not there fails here
    // and is ignored, as the drop below would ignore it.
    let _ = admin.execute(&format!("ALTER DATABASE {} IS_TEMPLATE false", quote_ident(name)), &[]).await;
    admin.execute(&format!("DROP DATABASE IF EXISTS {} WITH (FORCE)", quote_ident(name)), &[]).await?;
    Ok(())
}

fn parse_metadata(comment: Option<String>) -> Option<Metadata> {
    serde_json::from_str(&comment?).ok()
}

/// Every template named after `database`, newest first.
async fn templates(admin: &Client, database: &str) -> Result<Vec<(String, Metadata)>, BoxError> {
    let rows = admin.query(
        "SELECT datname, shobj_description(oid, 'pg_database') FROM pg_database \
         WHERE starts_with(datname, $1) ORDER BY oid DESC",
        &[&template_prefix(database)],
    ).await?;
    Ok(rows.iter().filter_map(|row| Some((row.get(0), parse_metadata(row.get(1))?))).collect())
}

/// Build the template `name` under its build lock.
async fn build(
    admin: &Client,
    config: &PgmgConfig,
    components: &ConnectionComponents,
    profile: &str,
    fingerprint: &Fingerprint,
    name: &str,
    from_scratch: bool,
) -> Result<Outcome, BoxError> {
    if database_exists(admin, name).await? {
        // Only a rebuild gets here with the template present.
        if !try_lock_exclusive(admin, &use_key(name)).await? {
            return Err(format!("Template {name} is in use by a running test run; rebuild it once that has finished").into());
        }
        let dropped = drop_database(admin, name).await;
        unlock(admin, &use_key(name), LockMode::Exclusive).await?;
        dropped?;
    }

    let building = format!("{name}{BUILDING_SUFFIX}");
    drop_database(admin, &building).await?;

    let result = build_into(admin, config, components, profile, fingerprint, &building, from_scratch).await;
    let outcome = match result {
        Ok(outcome) => outcome,
        Err(error) => {
            let _ = drop_database(admin, &building).await;
            return Err(error);
        }
    };

    let comment = serde_json::to_string(&fingerprint.metadata(profile))?;
    admin.batch_execute(&format!(
        "COMMENT ON DATABASE {} IS '{}'",
        quote_ident(&building),
        comment.replace('\'', "''"),
    )).await?;
    publish(admin, &building, name).await?;
    Ok(outcome)
}

async fn build_into(
    admin: &Client,
    config: &PgmgConfig,
    components: &ConnectionComponents,
    profile: &str,
    fingerprint: &Fingerprint,
    building: &str,
    from_scratch: bool,
) -> Result<Outcome, BoxError> {
    let url = build_connection_string(components, building);
    let seed_files = config.profile_seed_files(profile)?;

    let parent = if from_scratch {
        None
    } else {
        clone_parent(admin, &components.database, profile, fingerprint, building).await?
    };
    let seeded = match &parent {
        Some((_, metadata)) => !metadata.seed.is_empty(),
        None => {
            admin.execute(&format!("CREATE DATABASE {}", quote_ident(building)), &[]).await?;
            if let Some(prelude) = prelude_path(config) {
                let sql = fs::read_to_string(prelude)?;
                let client = connect(&url).await?;
                client.batch_execute(&sql).await
                    .map_err(|e| format!("Prelude {} failed: {}", prelude.display(), describe(&e)))?;
            }
            false
        }
    };

    // The checks and notifications of a development apply are for the
    // developer's own database, which has had this same code applied to it.
    let mut apply_config = config.clone();
    apply_config.connection_string = Some(url.clone());
    apply_config.development_mode = Some(false);
    let applied = crate::commands::apply::execute_apply_with_test_mode(
        config.migrations_dir.clone(),
        config.code_dir.clone(),
        url.clone(),
        &apply_config,
        true,
    ).await.map_err(|e| apply_failure(&parent, &e.to_string()))?;
    if !applied.errors.is_empty() {
        return Err(apply_failure(&parent, &applied.errors.join("\n")));
    }

    if !seeded && !seed_files.is_empty() {
        crate::commands::seed::execute_seed_files(seed_files, url.clone()).await?;
        // Clones inherit the template's planner statistics, and autovacuum
        // may not reach a database this new before it is cloned.
        connect(&url).await?.batch_execute("ANALYZE").await?;
    }

    Ok(match parent {
        Some((parent, _)) => Outcome::Derived { parent },
        None => Outcome::Built,
    })
}

fn apply_failure(parent: &Option<(String, Metadata)>, error: &str) -> BoxError {
    match parent {
        Some((parent, _)) => format!(
            "Failed to bring a clone of template {parent} up to date: {error}\n\
             If the SQL is sound, `pgmg template rebuild` builds the template from an empty database."
        ).into(),
        None => format!("Failed to apply to the new template: {error}").into(),
    }
}

/// Create `building` as a clone of the best parent there is, if there is one:
/// the newest template of this profile with the same seeds or, failing that,
/// the newest unseeded template, which the caller then seeds.
async fn clone_parent(
    admin: &Client,
    database: &str,
    profile: &str,
    fingerprint: &Fingerprint,
    building: &str,
) -> Result<Option<(String, Metadata)>, BoxError> {
    let candidates: Vec<(String, Metadata)> = templates(admin, database).await?
        .into_iter()
        .filter(|(name, metadata)| !name.ends_with(BUILDING_SUFFIX) && fingerprint.can_derive_from(metadata))
        .collect();
    let same_seeds = candidates.iter().filter(|(_, m)| m.profile == profile && m.seed == fingerprint.seed);
    let unseeded = candidates.iter().filter(|(_, m)| m.seed.is_empty());

    for (parent, metadata) in same_seeds.chain(unseeded) {
        // Held for the copy, so that the parent is not pruned from under it.
        lock(admin, &use_key(parent), LockMode::Shared).await?;
        let cloned = admin.execute(
            &format!("CREATE DATABASE {} TEMPLATE {}", quote_ident(building), quote_ident(parent)),
            &[],
        ).await;
        unlock(admin, &use_key(parent), LockMode::Shared).await?;
        match cloned {
            Ok(_) => return Ok(Some((parent.clone(), metadata.clone()))),
            // Pruned by another run between the listing and the lock.
            Err(e) => debug!("Could not clone template {parent}: {}", describe(&e)),
        }
    }
    Ok(None)
}

/// Rename the finished build to its template name. A database cannot be
/// renamed while a session is connected to it, and the sessions that built it
/// close asynchronously: they get a moment to, then are terminated.
async fn publish(admin: &Client, building: &str, name: &str) -> Result<(), BoxError> {
    let rename = format!("ALTER DATABASE {} RENAME TO {}", quote_ident(building), quote_ident(name));
    let mut attempts = 0;
    loop {
        match admin.execute(&rename, &[]).await {
            Ok(_) => break,
            Err(e) if e.code() == Some(&SqlState::OBJECT_IN_USE) && attempts < 100 => {
                attempts += 1;
                if attempts > 10 {
                    admin.execute(
                        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()",
                        &[&building],
                    ).await?;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Err(e) => return Err(format!("Failed to publish template {name}: {}", describe(&e)).into()),
        }
    }
    admin.execute(&format!("ALTER DATABASE {} IS_TEMPLATE true", quote_ident(name)), &[]).await?;
    Ok(())
}

/// Drop all but the newest `keep` templates of a profile, sparing `current`
/// and any a running test run holds. Best-effort.
async fn prune(admin: &Client, database: &str, profile: &str, current: &str, keep: usize) {
    let Ok(all) = templates(admin, database).await else { return };
    let surplus = all.iter()
        .filter(|(name, metadata)| metadata.profile == profile && !name.ends_with(BUILDING_SUFFIX))
        .skip(keep)
        .filter(|(name, _)| name != current);
    for (name, _) in surplus {
        drop_if_unlocked(admin, name, &use_key(name)).await;
    }
}

/// Drop what dead processes left behind: clones whose run lock is free, and
/// builds whose build lock is. Best-effort.
async fn sweep_abandoned(admin: &Client, components: &ConnectionComponents) {
    let database = &components.database;
    let Ok(rows) = admin.query(
        "SELECT datname FROM pg_database WHERE NOT datistemplate AND (starts_with(datname, $1) OR starts_with(datname, $2))",
        &[&clone_prefix(database), &template_prefix(database)],
    ).await else { return };

    for row in rows {
        let name: String = row.get(0);
        if let Some(run_id) = clone_run_id(database, &name) {
            drop_if_unlocked(admin, &name, &run_key(database, run_id)).await;
        } else if let Some(template) = name.strip_suffix(BUILDING_SUFFIX).filter(|t| t.starts_with(&template_prefix(database))) {
            drop_if_unlocked(admin, &name, &build_key(template)).await;
        }
    }
}

/// The run that created the clone `name`, if `name` is a clone's name. Other
/// databases under the clone prefix are not pgmg's to drop.
fn clone_run_id<'a>(database: &str, name: &'a str) -> Option<&'a str> {
    let (run_id, sequence) = name.strip_prefix(&clone_prefix(database))?.split_once('_')?;
    let is_run_id = run_id.len() == 8 && run_id.chars().all(|c| c.is_ascii_hexdigit());
    let is_sequence = !sequence.is_empty() && sequence.chars().all(|c| c.is_ascii_digit());
    (is_run_id && is_sequence).then_some(run_id)
}

async fn drop_if_unlocked(admin: &Client, name: &str, key: &i64) {
    match try_lock_exclusive(admin, key).await {
        Ok(true) => {
            match drop_database(admin, name).await {
                Ok(()) => info!("Dropped abandoned database {name}"),
                Err(e) => warn!("Could not drop database {name}: {e}"),
            }
            let _ = unlock(admin, key, LockMode::Exclusive).await;
        }
        Ok(false) => {}
        Err(e) => warn!("Could not check whether database {name} is in use: {e}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{ProfileSection, TemplateSection};
    use tempfile::tempdir;

    fn config_in(dir: &Path) -> PgmgConfig {
        for sub in ["migrations", "code", "seeds"] {
            fs::create_dir_all(dir.join(sub)).unwrap();
        }
        PgmgConfig {
            migrations_dir: Some(dir.join("migrations")),
            code_dir: Some(dir.join("code")),
            seed_dir: Some(dir.join("seeds")),
            profiles: Some([("test".to_string(), ProfileSection { seeds: vec!["a.sql".into()] })].into()),
            ..Default::default()
        }
    }

    #[test]
    fn id_follows_content_and_profile() {
        let dir = tempdir().unwrap();
        let config = config_in(dir.path());
        fs::write(dir.path().join("seeds/a.sql"), "select 1;").unwrap();
        fs::write(dir.path().join("code/f.sql"), "create function f() returns int language sql as 'select 1';").unwrap();
        fs::write(dir.path().join("code/f.test.sql"), "select plan(1);").unwrap();

        let before = Fingerprint::compute(&config, SCHEMA_PROFILE).unwrap();
        assert_eq!(before.id(SCHEMA_PROFILE), Fingerprint::compute(&config, SCHEMA_PROFILE).unwrap().id(SCHEMA_PROFILE));
        assert_ne!(before.id(SCHEMA_PROFILE), Fingerprint::compute(&config, "test").unwrap().id("test"));

        fs::write(dir.path().join("code/f.test.sql"), "select plan(2);").unwrap();
        assert_eq!(before.id(SCHEMA_PROFILE), Fingerprint::compute(&config, SCHEMA_PROFILE).unwrap().id(SCHEMA_PROFILE));

        fs::write(dir.path().join("code/f.sql"), "-- a comment\ncreate function f() returns int\n  language sql as 'select 1';").unwrap();
        assert_eq!(before.id(SCHEMA_PROFILE), Fingerprint::compute(&config, SCHEMA_PROFILE).unwrap().id(SCHEMA_PROFILE));

        fs::write(dir.path().join("code/f.sql"), "create function f() returns int language sql as 'select 2';").unwrap();
        assert_ne!(before.id(SCHEMA_PROFILE), Fingerprint::compute(&config, SCHEMA_PROFILE).unwrap().id(SCHEMA_PROFILE));
    }

    #[test]
    fn derives_only_from_a_migration_prefix() {
        let dir = tempdir().unwrap();
        let config = config_in(dir.path());
        fs::write(dir.path().join("migrations/001_a.sql"), "create table a ();").unwrap();
        fs::write(dir.path().join("migrations/003_c.sql"), "create table c ();").unwrap();
        let parent = Fingerprint::compute(&config, SCHEMA_PROFILE).unwrap().metadata(SCHEMA_PROFILE);

        fs::write(dir.path().join("migrations/004_d.sql"), "create table d ();").unwrap();
        assert!(Fingerprint::compute(&config, SCHEMA_PROFILE).unwrap().can_derive_from(&parent), "a later migration");

        fs::write(dir.path().join("migrations/002_b.sql"), "create table b ();").unwrap();
        assert!(!Fingerprint::compute(&config, SCHEMA_PROFILE).unwrap().can_derive_from(&parent), "one sorting earlier");
        fs::remove_file(dir.path().join("migrations/002_b.sql")).unwrap();

        fs::write(dir.path().join("migrations/003_c.sql"), "create table c (id int);").unwrap();
        assert!(!Fingerprint::compute(&config, SCHEMA_PROFILE).unwrap().can_derive_from(&parent), "an edited one");
        fs::write(dir.path().join("migrations/003_c.sql"), "create table c ();").unwrap();

        fs::remove_file(dir.path().join("migrations/004_d.sql")).unwrap();
        fs::remove_file(dir.path().join("migrations/003_c.sql")).unwrap();
        assert!(!Fingerprint::compute(&config, SCHEMA_PROFILE).unwrap().can_derive_from(&parent), "a removed one");
    }

    #[test]
    fn prelude_change_blocks_derivation() {
        let dir = tempdir().unwrap();
        let mut config = config_in(dir.path());
        let prelude = dir.path().join("prelude.sql");
        fs::write(&prelude, "create schema cron;").unwrap();
        config.template = Some(TemplateSection { prelude: Some(prelude.clone()), ..Default::default() });
        let parent = Fingerprint::compute(&config, SCHEMA_PROFILE).unwrap().metadata(SCHEMA_PROFILE);

        fs::write(&prelude, "create schema cron; create table cron.job ();").unwrap();
        assert!(!Fingerprint::compute(&config, SCHEMA_PROFILE).unwrap().can_derive_from(&parent));

        fs::write(&prelude, "create schema cron;").unwrap();
        assert!(Fingerprint::compute(&config, SCHEMA_PROFILE).unwrap().can_derive_from(&parent));
        config.template.as_mut().unwrap().skip_extensions = vec!["pg_cron".to_string()];
        assert!(!Fingerprint::compute(&config, SCHEMA_PROFILE).unwrap().can_derive_from(&parent));
    }

    #[test]
    fn seed_fingerprint_covers_referenced_data_files() {
        let dir = tempdir().unwrap();
        let mut config = config_in(dir.path());
        let seeds = dir.path().join("seeds");
        fs::write(seeds.join("a.sql"), "copy t from '/server/path/seeds/t.csv' with (format csv);").unwrap();
        fs::write(seeds.join("t.csv"), "1\n").unwrap();
        fs::write(seeds.join("unrelated.csv"), "1\n").unwrap();
        let before = Fingerprint::compute(&config, "test").unwrap().seed;

        fs::write(seeds.join("unrelated.csv"), "1\n2\n").unwrap();
        assert_eq!(before, Fingerprint::compute(&config, "test").unwrap().seed);

        fs::write(seeds.join("t.csv"), "1\n2\n").unwrap();
        assert_ne!(before, Fingerprint::compute(&config, "test").unwrap().seed);

        // A seed file in a subdirectory loads data files of the seed directory.
        fs::create_dir(seeds.join("sub")).unwrap();
        fs::rename(seeds.join("a.sql"), seeds.join("sub/a.sql")).unwrap();
        config.profiles = Some([("test".to_string(), ProfileSection { seeds: vec!["sub/a.sql".into()] })].into());
        let nested = Fingerprint::compute(&config, "test").unwrap().seed;
        fs::write(seeds.join("t.csv"), "1\n2\n3\n").unwrap();
        assert_ne!(nested, Fingerprint::compute(&config, "test").unwrap().seed);
    }

    #[test]
    fn recognises_only_its_own_clone_names() {
        assert_eq!(clone_run_id("app", "app_test_0a1b2c3d_17"), Some("0a1b2c3d"));
        assert_eq!(clone_run_id("app", "app_test_template"), None);
        assert_eq!(clone_run_id("app", "app_test_1733300000000"), None);
        assert_eq!(clone_run_id("app", "app_test_0a1b2c3d_x"), None);
        assert_eq!(clone_run_id("app", "other_test_0a1b2c3d_17"), None);
    }

    /// A harness may hand these to `tokio::spawn`.
    #[test]
    fn futures_are_send() {
        fn assert_send<T: Send>(_: &T) {}
        let config = PgmgConfig::default();
        assert_send(&Template::ensure(&config, "postgres://localhost/app", SCHEMA_PROFILE));
        assert_send(&Template::rebuild(&config, "postgres://localhost/app", SCHEMA_PROFILE));
        assert_send(&Template::list("postgres://localhost/app"));
        assert_send(&crate::commands::apply::apply_migrations(&config));
        assert_send(&crate::commands::execute_plan(None, None, String::new(), None));
        fn clone_is_send(template: &Template) {
            assert_send(&template.clone_db());
        }
        let _ = clone_is_send;
    }

    #[test]
    fn lock_keys_are_stable() {
        assert_eq!(use_key("app_tpl_schema_000000000000"), use_key("app_tpl_schema_000000000000"));
        assert_ne!(use_key("app_tpl_schema_000000000000"), build_key("app_tpl_schema_000000000000"));
    }
}
