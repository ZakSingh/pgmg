// pgmg - PostgreSQL Migration Manager
// Public API for the library
//
// Without the `engine` feature only the notification payload types (`notify`)
// and the severity scale they carry (`severity`) are compiled, with serde and
// serde_json as the only dependencies. Everything that parses SQL, plans or
// talks to a database is behind `engine`, which `cli` and `tls` both imply.

pub mod notify;
pub mod severity;

#[cfg(feature = "engine")]
pub mod builtin_catalog;
#[cfg(feature = "engine")]
pub mod sql;
#[cfg(feature = "engine")]
pub mod analysis;
#[cfg(feature = "cli")]
pub mod cli;
#[cfg(feature = "engine")]
pub mod db;
#[cfg(feature = "engine")]
pub mod commands;
#[cfg(feature = "engine")]
pub mod config;
#[cfg(feature = "engine")]
pub mod error;
#[cfg(feature = "engine")]
pub mod logging;
#[cfg(feature = "engine")]
pub mod plpgsql_check;
#[cfg(feature = "engine")]
pub mod output;
#[cfg(feature = "engine")]
pub mod style;

pub use severity::{Severity, SeverityCounts};

// Re-export key public APIs for convenience
#[cfg(feature = "engine")]
pub use builtin_catalog::BuiltinCatalog;
#[cfg(feature = "engine")]
pub use sql::{analyze_statement, analyze_plpgsql, filter_builtins, Dependencies, QualifiedIdent, SqlObject, ObjectType};
#[cfg(feature = "engine")]
pub use analysis::{DependencyGraph, ObjectRef, DependencyType};
#[cfg(feature = "engine")]
pub use db::{StateManager, DatabaseConfig, connect_to_database, connect_with_url, scan_sql_files, scan_migrations};
#[cfg(feature = "engine")]
pub use db::{Template, TemplateOutcome, CloneOptions, TemplateInfo, TestDatabase, SCHEMA_PROFILE};
#[cfg(feature = "engine")]
pub use config::PgmgConfig;
#[cfg(feature = "engine")]
pub use error::{PgmgError, Result, ErrorContext};

// Re-export library-friendly command functions
#[cfg(feature = "engine")]
pub use commands::apply::{apply_migrations, apply_migrations_with_options, ApplyResult};
