use once_cell::sync::Lazy;
use std::path::PathBuf;
use std::process::Command;
use std::sync::{Arc, Once};
use tempfile::TempDir;
use testcontainers::{core::ImageExt, runners::AsyncRunner, ContainerAsync, ContainerRequest};
use testcontainers_modules::postgres::Postgres;
use tokio::sync::Mutex;
use tokio_postgres::{Client, NoTls, Row};

/// Trait for converting database rows to Rust types
pub trait FromRow: Sized {
    fn from_row(row: Row) -> Self;
}

// Implement FromRow for common tuple types used in tests
impl<A, B> FromRow for (A, B)
where
    A: for<'a> tokio_postgres::types::FromSql<'a>,
    B: for<'a> tokio_postgres::types::FromSql<'a>,
{
    fn from_row(row: Row) -> Self {
        (row.get(0), row.get(1))
    }
}

impl<A, B, C> FromRow for (A, B, C)
where
    A: for<'a> tokio_postgres::types::FromSql<'a>,
    B: for<'a> tokio_postgres::types::FromSql<'a>,
    C: for<'a> tokio_postgres::types::FromSql<'a>,
{
    fn from_row(row: Row) -> Self {
        (row.get(0), row.get(1), row.get(2))
    }
}

impl<A, B, C, D, E> FromRow for (A, B, C, D, E)
where
    A: for<'a> tokio_postgres::types::FromSql<'a>,
    B: for<'a> tokio_postgres::types::FromSql<'a>,
    C: for<'a> tokio_postgres::types::FromSql<'a>,
    D: for<'a> tokio_postgres::types::FromSql<'a>,
    E: for<'a> tokio_postgres::types::FromSql<'a>,
{
    fn from_row(row: Row) -> Self {
        (row.get(0), row.get(1), row.get(2), row.get(3), row.get(4))
    }
}

impl FromRow for String {
    fn from_row(row: Row) -> Self {
        row.get(0)
    }
}

/// Container info stored globally
struct ContainerInfo {
    host_port: u16,
}

/// Docker label on every container this harness starts. List them with
/// `docker ps -a --filter label=pgmg-test-harness`.
pub const HARNESS_LABEL: &str = "pgmg-test-harness";
/// Label carrying the pid of the test process that owns a container, so the startup scrub
/// can tell abandoned containers from those of a concurrently running test binary.
const HARNESS_PID_LABEL: &str = "pgmg-test-harness.pid";
const POSTGRES_TAG: &str = "16-alpine";

/// Shared PostgreSQL container for all tests
static CONTAINER: Lazy<Arc<Mutex<Option<ContainerAsync<Postgres>>>>> =
    Lazy::new(|| Arc::new(Mutex::new(None)));
static CONTAINER_INFO: Lazy<Arc<Mutex<Option<ContainerInfo>>>> =
    Lazy::new(|| Arc::new(Mutex::new(None)));

/// The Postgres image every pgmg test container starts from: pinned to a supported major,
/// labelled, and named `pgmg-test-*` so the containers are identifiable in `docker ps`.
/// The first call in a process also removes containers abandoned by earlier test runs.
pub fn postgres_image() -> ContainerRequest<Postgres> {
    static SCRUB: Once = Once::new();
    SCRUB.call_once(scrub_abandoned_containers);

    let suffix = uuid::Uuid::new_v4().simple().to_string();
    Postgres::default()
        .with_tag(POSTGRES_TAG)
        .with_label(HARNESS_LABEL, "1")
        .with_label(HARNESS_PID_LABEL, std::process::id().to_string())
        .with_container_name(format!("pgmg-test-{}", &suffix[..12]))
}

/// Remove containers left behind by earlier pgmg test processes that died without running
/// the atexit hook (SIGKILL, abort). A container whose owning process is still alive belongs
/// to a concurrently running test binary and is left alone. Best-effort: failures are ignored.
fn scrub_abandoned_containers() {
    let format = format!("{{{{.ID}}}} {{{{.Label \"{HARNESS_PID_LABEL}\"}}}}");
    let Ok(output) = Command::new("docker")
        .args(["ps", "-a", "--filter", &format!("label={HARNESS_LABEL}"), "--format", &format])
        .output()
    else {
        return;
    };
    if !output.status.success() {
        return;
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    let abandoned: Vec<&str> = stdout
        .lines()
        .filter_map(|line| {
            let (id, pid) = line.split_once(' ')?;
            let owner_alive = pid.trim().parse::<u32>().map(process_alive).unwrap_or(false);
            (!owner_alive).then_some(id)
        })
        .collect();
    if abandoned.is_empty() {
        return;
    }
    let _ = Command::new("docker").args(["rm", "-f", "-v"]).args(&abandoned).output();
}

/// Signal 0 checks for existence without signalling. EPERM means the process exists but
/// belongs to another user, which still counts as alive.
#[cfg(unix)]
fn process_alive(pid: u32) -> bool {
    let alive = unsafe { libc::kill(pid as libc::pid_t, 0) } == 0;
    alive || std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
}

#[cfg(not(unix))]
fn process_alive(_pid: u32) -> bool {
    true
}

/// Test environment with isolated database and temporary directories
pub struct TestEnvironment {
    pub database_name: String,
    pub connection_string: String,
    pub temp_dir: TempDir,
    pub migrations_dir: PathBuf,
    pub sql_dir: PathBuf,
    pub client: Client,
}

impl TestEnvironment {
    /// Create a new test environment with isolated database
    pub async fn new() -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        // Register cleanup handlers on first use
        register_cleanup_handlers();
        
        // Ensure container is started
        let container_info = ensure_container_started().await?;
        
        // Generate unique database name
        let database_name = format!("test_db_{}", uuid::Uuid::new_v4().to_string().replace("-", ""));
        
        // Connect to postgres database to create test database
        let host_port = container_info.host_port;
        let admin_conn_string = format!(
            "postgres://postgres:postgres@127.0.0.1:{}/postgres",
            host_port
        );
        
        let (admin_client, admin_connection) = 
            tokio_postgres::connect(&admin_conn_string, NoTls).await?;
        
        tokio::spawn(async move {
            if let Err(e) = admin_connection.await {
                eprintln!("Admin connection error: {}", e);
            }
        });
        
        // Create test database
        admin_client
            .execute(&format!("CREATE DATABASE {}", database_name), &[])
            .await?;
        
        // Connect to test database
        let connection_string = format!(
            "postgres://postgres:postgres@127.0.0.1:{}/{}",
            host_port, database_name
        );
        
        let (client, connection) = 
            tokio_postgres::connect(&connection_string, NoTls).await?;
        
        tokio::spawn(async move {
            if let Err(e) = connection.await {
                eprintln!("Test database connection error: {}", e);
            }
        });
        
        // Create temporary directories
        let temp_dir = TempDir::new()?;
        let migrations_dir = temp_dir.path().join("migrations");
        let sql_dir = temp_dir.path().join("sql");
        
        std::fs::create_dir(&migrations_dir)?;
        std::fs::create_dir(&sql_dir)?;
        
        Ok(Self {
            database_name,
            connection_string,
            temp_dir,
            migrations_dir,
            sql_dir,
            client,
        })
    }
    
    /// Write a migration file to the test environment
    pub async fn write_migration(
        &self,
        name: &str,
        content: &str,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let file_path = self.migrations_dir.join(format!("{}.sql", name));
        std::fs::write(file_path, content)?;
        Ok(())
    }
    
    /// Write a SQL object file to the test environment
    pub async fn write_sql_file(
        &self,
        name: &str,
        content: &str,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let file_path = self.sql_dir.join(name);
        
        // Create parent directories if they don't exist
        if let Some(parent) = file_path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        
        std::fs::write(file_path, content)?;
        Ok(())
    }
    
    /// Execute raw SQL on the test database
    pub async fn execute_sql(&self, sql: &str) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.client.batch_execute(sql).await?;
        Ok(())
    }
    
    /// Check if a table exists in the test database
    pub async fn table_exists(&self, table_name: &str) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
        let row = self.client
            .query_one(
                "SELECT EXISTS (
                    SELECT FROM information_schema.tables 
                    WHERE table_schema = 'public' 
                    AND table_name = $1
                )",
                &[&table_name],
            )
            .await?;
        Ok(row.get(0))
    }
    
    /// Check if a view exists in the test database
    pub async fn view_exists(&self, view_name: &str) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
        let row = self.client
            .query_one(
                "SELECT EXISTS (
                    SELECT FROM information_schema.views 
                    WHERE table_schema = 'public' 
                    AND table_name = $1
                )",
                &[&view_name],
            )
            .await?;
        Ok(row.get(0))
    }
    
    /// Check if a function exists in the test database
    pub async fn function_exists(&self, function_name: &str) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
        let row = self.client
            .query_one(
                "SELECT EXISTS (
                    SELECT FROM information_schema.routines 
                    WHERE routine_schema = 'public' 
                    AND routine_name = $1
                )",
                &[&function_name],
            )
            .await?;
        Ok(row.get(0))
    }
    
    /// Get applied migrations from pgmg_migrations table
    pub async fn get_applied_migrations(&self) -> Result<Vec<String>, Box<dyn std::error::Error + Send + Sync>> {
        let rows = self.client
            .query(
                "SELECT name FROM pgmg.pgmg_migrations ORDER BY name",
                &[],
            )
            .await?;

        Ok(rows.into_iter().map(|row| row.get(0)).collect())
    }
    
    /// Get tracked objects from pgmg_state table
    pub async fn get_tracked_objects(&self) -> Result<Vec<(String, String)>, Box<dyn std::error::Error + Send + Sync>> {
        let rows = self.client
            .query(
                "SELECT object_type, object_name FROM pgmg.pgmg_state ORDER BY object_name",
                &[],
            )
            .await?;
        
        Ok(rows.into_iter().map(|row| (row.get(0), row.get(1))).collect())
    }
    
    /// Execute a query and return a single scalar value
    pub async fn query_scalar<T: for<'a> tokio_postgres::types::FromSql<'a>>(&self, query: &str) -> Result<T, Box<dyn std::error::Error + Send + Sync>> {
        let row = self.client.query_one(query, &[]).await?;
        Ok(row.get(0))
    }
    
    /// Execute a query and return all rows as tuples
    pub async fn query_all<T>(&self, query: &str) -> Result<Vec<T>, Box<dyn std::error::Error + Send + Sync>> 
    where
        T: FromRow,
    {
        let rows = self.client.query(query, &[]).await?;
        Ok(rows.into_iter().map(T::from_row).collect())
    }
    
    /// Delete a SQL file from the test environment
    pub async fn delete_sql_file(&self, filename: &str) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let file_path = self.sql_dir.join(filename);
        tokio::fs::remove_file(file_path).await?;
        Ok(())
    }
}

impl Drop for TestEnvironment {
    fn drop(&mut self) {
        // Clean up test database when test environment is dropped
        let database_name = self.database_name.clone();
        let container_info = CONTAINER_INFO.clone();
        
        tokio::spawn(async move {
            let info_guard = container_info.lock().await;
            if let Some(info) = info_guard.as_ref() {
                    let admin_conn_string = format!(
                        "postgres://postgres:postgres@127.0.0.1:{}/postgres",
                        info.host_port
                    );
                    
                    if let Ok((admin_client, admin_connection)) = 
                        tokio_postgres::connect(&admin_conn_string, NoTls).await {
                        
                        tokio::spawn(async move {
                            if let Err(e) = admin_connection.await {
                                eprintln!("Cleanup admin connection error: {}", e);
                            }
                        });
                        
                        // Drop the test database
                        let _ = admin_client
                            .execute(&format!("DROP DATABASE IF EXISTS {}", database_name), &[])
                            .await;
                    }
                }
        });
    }
}

/// Ensure the shared PostgreSQL container is started
async fn ensure_container_started() -> Result<ContainerInfo, Box<dyn std::error::Error + Send + Sync>> {
    let mut container_guard = CONTAINER.lock().await;
    let mut info_guard = CONTAINER_INFO.lock().await;
    
    if container_guard.is_none() {
        let container = postgres_image().start().await?;
        let host_port = container.get_host_port_ipv4(5432).await?;

        *info_guard = Some(ContainerInfo { host_port });
        *container_guard = Some(container);
    }
    
    Ok(info_guard.as_ref().unwrap().clone())
}

impl Clone for ContainerInfo {
    fn clone(&self) -> Self {
        ContainerInfo {
            host_port: self.host_port,
        }
    }
}

/// Stop the shared PostgreSQL container (called on test completion)
/// Remove the shared PostgreSQL container together with its anonymous data volume.
pub async fn cleanup_shared_container() {
    let container = CONTAINER.lock().await.take();
    *CONTAINER_INFO.lock().await = None;

    if let Some(container) = container {
        match container.rm().await {
            Ok(()) => println!("Cleaned up shared PostgreSQL container"),
            Err(e) => eprintln!("Failed to remove shared PostgreSQL container: {e}"),
        }
    }
}

/// Clean up all test resources - call this at the end of test suites
/// This is automatically called by cleanup handlers but can be called explicitly
pub async fn cleanup_all() {
    cleanup_shared_container().await;
}

/// atexit callback: runs on the main thread after all tests finish, when the per-test
/// tokio runtimes are gone. Removing the container is async (and dropping a
/// `ContainerAsync` outside a runtime panics), so it gets a runtime of its own.
extern "C" fn cleanup_container_at_exit() {
    match tokio::runtime::Runtime::new() {
        Ok(rt) => rt.block_on(cleanup_shared_container()),
        Err(e) => eprintln!("Failed to build a runtime for container cleanup: {e}"),
    }
}

/// Register cleanup handlers to ensure containers are stopped
pub fn register_cleanup_handlers() {
    static INIT: Once = Once::new();
    
    INIT.call_once(|| {
        // Remove the shared container when the test process exits. The static
        // container never drops on its own, which leaks one postgres container
        // (and its volume) per test binary run. Do NOT do this from a panic hook:
        // a failing assertion is a panic, and tearing the container down there
        // kills every other test still running against it (and swallows the
        // panic message).
        unsafe {
            libc::atexit(cleanup_container_at_exit);
        }

        // Register cleanup for SIGINT/SIGTERM
        #[cfg(unix)]
        {
            use std::sync::atomic::{AtomicBool, Ordering};
            use std::sync::Arc;
            
            let running = Arc::new(AtomicBool::new(true));
            
            ctrlc::set_handler(move || {
                if running.load(Ordering::SeqCst) {
                    running.store(false, Ordering::SeqCst);
                    let rt = tokio::runtime::Runtime::new().unwrap();
                    rt.block_on(cleanup_shared_container());
                    std::process::exit(0);
                }
            }).expect("Error setting Ctrl-C handler");
        }
    });
}

// Re-export modules
pub mod assertions;
pub mod fixtures;
pub mod plan_output;
pub mod evolution;

// Add UUID dependency for unique database names
use uuid;