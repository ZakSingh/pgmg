use std::time::{SystemTime, UNIX_EPOCH};
use std::sync::atomic::{AtomicBool, Ordering};
use tokio_postgres::NoTls;
use url::Url;

/// Parse a PostgreSQL connection string and extract its components
pub fn parse_connection_string(conn_str: &str) -> Result<ConnectionComponents, Box<dyn std::error::Error>> {
    let url = Url::parse(conn_str)?;
    
    let host = url.host_str().unwrap_or("localhost").to_string();
    let port = url.port().unwrap_or(5432);
    let database = url.path().trim_start_matches('/').to_string();
    let user = url.username().to_string();
    let password = url.password().map(|p| p.to_string());
    
    Ok(ConnectionComponents {
        host,
        port,
        database,
        user,
        password,
    })
}

#[derive(Debug, Clone)]
pub struct ConnectionComponents {
    pub host: String,
    pub port: u16,
    pub database: String,
    pub user: String,
    pub password: Option<String>,
}

/// Generate a unique test database name
pub fn generate_test_database_name(base_name: &str) -> String {
    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis();
    format!("{}_test_{}", base_name, timestamp)
}

/// Build a connection string from components
pub fn build_connection_string(components: &ConnectionComponents, database: &str) -> String {
    if let Some(password) = &components.password {
        format!(
            "postgresql://{}:{}@{}:{}/{}",
            components.user, password, components.host, components.port, database
        )
    } else {
        format!(
            "postgresql://{}@{}:{}/{}",
            components.user, components.host, components.port, database
        )
    }
}

/// Create a test database
pub async fn create_test_database(
    admin_conn_str: &str,
    test_db_name: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let (client, connection) = tokio_postgres::connect(admin_conn_str, NoTls).await?;
    
    tokio::spawn(async move {
        if let Err(e) = connection.await {
            eprintln!("Admin connection error: {}", e);
        }
    });
    
    // Create the test database
    client
        .execute(&format!("CREATE DATABASE \"{}\"", test_db_name), &[])
        .await?;
    
    Ok(())
}

/// Drop a test database
pub async fn drop_test_database(
    admin_conn_str: &str,
    test_db_name: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let (client, connection) = tokio_postgres::connect(admin_conn_str, NoTls).await?;
    
    tokio::spawn(async move {
        if let Err(e) = connection.await {
            eprintln!("Admin connection error during cleanup: {}", e);
        }
    });
    
    // FORCE (PostgreSQL 13+) terminates the database's sessions and drops it
    // in one step.
    client
        .execute(&format!("DROP DATABASE IF EXISTS \"{}\" WITH (FORCE)", test_db_name), &[])
        .await?;

    Ok(())
}

/// A throwaway database, dropped by `cleanup` or, failing that, on drop.
pub struct TestDatabase {
    pub name: String,
    pub connection_string: String,
    admin_connection_string: String,
    dropped: AtomicBool,
}

impl TestDatabase {
    /// Create an empty test database beside the one `original_conn_str` names.
    pub async fn new(original_conn_str: &str) -> Result<Self, Box<dyn std::error::Error>> {
        let components = parse_connection_string(original_conn_str)?;
        let test_db_name = generate_test_database_name(&components.database);
        let admin_conn_str = build_connection_string(&components, "postgres");

        create_test_database(&admin_conn_str, &test_db_name).await?;

        Ok(Self::adopt(&components, test_db_name))
    }

    /// Take ownership of a database that already exists on the server.
    pub(crate) fn adopt(components: &ConnectionComponents, name: String) -> Self {
        TestDatabase {
            connection_string: build_connection_string(components, &name),
            admin_connection_string: build_connection_string(components, "postgres"),
            name,
            dropped: AtomicBool::new(false),
        }
    }

    pub async fn cleanup(&self) -> Result<(), Box<dyn std::error::Error>> {
        self.dropped.store(true, Ordering::SeqCst);
        drop_test_database(&self.admin_connection_string, &self.name).await
    }
}

impl Drop for TestDatabase {
    fn drop(&mut self) {
        if self.dropped.load(Ordering::SeqCst) {
            return;
        }
        // Outside a runtime there is nothing to run the drop on: the database
        // is left for the next run's sweep of abandoned clones.
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let admin_conn = self.admin_connection_string.clone();
        let db_name = self.name.clone();

        runtime.spawn(async move {
            if let Err(e) = drop_test_database(&admin_conn, &db_name).await {
                eprintln!("Failed to drop test database '{}': {}", db_name, e);
            }
        });
    }
}
