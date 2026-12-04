#[cfg(feature = "cli")]
use clap::{Parser, Subcommand, ValueEnum};
use std::path::PathBuf;

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum OutputFormat {
    Text,
    Json,
}

#[derive(Parser, Clone)]
#[command(name = "pgmg")]
#[command(about = "PostgreSQL Migration Manager")]
#[command(version = concat!(env!("CARGO_PKG_VERSION"), " (", env!("PGMG_GIT_SHA"), ")"))]
pub struct Cli {
    /// Increase verbosity level (can be used multiple times)
    #[arg(short, long, action = clap::ArgAction::Count)]
    pub verbose: Option<u8>,

    /// Output format for command results
    #[arg(long, global = true, value_enum, default_value = "text")]
    pub format: OutputFormat,

    #[command(subcommand)]
    pub command: Commands,
}

#[derive(Subcommand, Clone, Debug)]
pub enum Commands {
    /// Generate a sample configuration file
    Init,
    /// Analyze what changes need to be applied
    Plan {
        /// Directory containing sequential migration files
        #[arg(long)]
        migrations_dir: Option<PathBuf>,
        
        /// Directory containing declarative SQL objects (views, functions, types)
        #[arg(long)]
        code_dir: Option<PathBuf>,
        
        /// PostgreSQL connection string
        #[arg(long)]
        connection_string: Option<String>,
        
        /// Output dependency graph in Graphviz DOT format to the specified file
        #[arg(long)]
        output_graph: Option<PathBuf>,
    },
    
    /// Show current status (alias for plan)
    Status {
        /// Directory containing sequential migration files
        #[arg(long)]
        migrations_dir: Option<PathBuf>,
        
        /// Directory containing declarative SQL objects (views, functions, types)
        #[arg(long)]
        code_dir: Option<PathBuf>,
        
        /// PostgreSQL connection string
        #[arg(long)]
        connection_string: Option<String>,
        
        /// Output dependency graph in Graphviz DOT format to the specified file
        #[arg(long)]
        output_graph: Option<PathBuf>,
    },
    
    /// Apply pending changes
    Apply {
        /// Directory containing sequential migration files
        #[arg(long)]
        migrations_dir: Option<PathBuf>,
        
        /// Directory containing declarative SQL objects (views, functions, types)
        #[arg(long)]
        code_dir: Option<PathBuf>,
        
        /// PostgreSQL connection string
        #[arg(long)]
        connection_string: Option<String>,
        
        /// Enable development mode (includes NOTIFY events)
        #[arg(long)]
        dev: bool,
    },
    
    /// Apply pending changes (alias for apply)
    Migrate {
        /// Directory containing sequential migration files
        #[arg(long)]
        migrations_dir: Option<PathBuf>,
        
        /// Directory containing declarative SQL objects (views, functions, types)
        #[arg(long)]
        code_dir: Option<PathBuf>,
        
        /// PostgreSQL connection string
        #[arg(long)]
        connection_string: Option<String>,
        
        /// Enable development mode (includes NOTIFY events)
        #[arg(long)]
        dev: bool,
    },
    
    /// Watch for file changes and automatically reload (always runs in development mode)
    Watch {
        /// Directory containing sequential migration files
        #[arg(long)]
        migrations_dir: Option<PathBuf>,
        
        /// Directory containing declarative SQL objects (views, functions, types)
        #[arg(long)]
        code_dir: Option<PathBuf>,
        
        /// PostgreSQL connection string
        #[arg(long)]
        connection_string: Option<String>,
        
        /// Debounce duration in milliseconds (default: 500ms)
        #[arg(long, default_value = "500")]
        debounce_ms: u64,
        
        /// Disable automatic apply after detecting changes
        #[arg(long)]
        no_auto_apply: bool,
    },
    
    /// Reset database (drop and recreate from scratch)
    Reset {
        /// PostgreSQL connection string
        #[arg(long)]
        connection_string: Option<String>,
        
        /// Skip confirmation prompt (dangerous!)
        #[arg(long)]
        force: bool,
    },
    
    /// Run pgTAP tests
    Test {
        /// Path to test file or directory (searches for *.test.sql files)
        #[arg(value_name = "PATH")]
        path: Option<PathBuf>,
        
        /// PostgreSQL connection string
        #[arg(long)]
        connection_string: Option<String>,
        
        /// Show raw TAP output instead of formatted results
        #[arg(long)]
        tap_output: bool,
        
        /// Suppress progress output and only show failures and summary
        #[arg(long)]
        quiet: bool,
        
        /// Run all tests in the project (searches all directories)
        #[arg(long)]
        all: bool,
    },
    
    /// Execute seed SQL files in alphanumeric order
    Seed {
        /// Directory containing seed SQL files
        #[arg(long)]
        seed_dir: Option<PathBuf>,
        
        /// PostgreSQL connection string
        #[arg(long)]
        connection_string: Option<String>,

        /// Run the seed files of this profile ([profiles.<name>] in pgmg.toml)
        /// instead of every file in the seed directory
        #[arg(long, conflicts_with = "seed_dir")]
        profile: Option<String>,
    },

    /// Manage the template databases that test databases are cloned from
    Template {
        #[command(subcommand)]
        action: TemplateAction,
    },
    
    /// Create a new migration file
    New {
        /// Name for the migration (alphanumeric, underscores, and hyphens only).
        /// If omitted, you will be prompted interactively.
        #[arg(value_name = "NAME")]
        name: Option<String>,

        /// Directory containing sequential migration files
        #[arg(long)]
        migrations_dir: Option<PathBuf>,
    },
    
    /// Run plpgsql_check on all user-defined functions
    Check {
        /// Function name to check (optional)
        #[arg(value_name = "FUNCTION_NAME")]
        function_name: Option<String>,
        
        /// PostgreSQL connection string
        #[arg(long)]
        connection_string: Option<String>,
        
        /// Only check specific schema(s)
        #[arg(long)]
        schema: Option<Vec<String>>,
        
        /// Hide warnings and only show errors
        #[arg(long)]
        errors_only: bool,
    },
    
    /// Run a SQL file with full output (including NOTICE messages)
    Run {
        /// Path to the SQL file to execute
        #[arg(value_name = "FILE")]
        file: PathBuf,
        
        /// PostgreSQL connection string
        #[arg(long)]
        connection_string: Option<String>,
    },
}

#[derive(Subcommand, Clone, Debug)]
pub enum TemplateAction {
    /// Print the name of the template for the SQL on disk, building it if needed
    Ensure {
        /// Profile whose seed files the template holds
        #[arg(long, default_value = "schema")]
        profile: String,

        /// PostgreSQL connection string
        #[arg(long)]
        connection_string: Option<String>,
    },

    /// Build the template from an empty database, replacing the existing one
    Rebuild {
        /// Profile whose seed files the template holds
        #[arg(long, default_value = "schema")]
        profile: String,

        /// PostgreSQL connection string
        #[arg(long)]
        connection_string: Option<String>,
    },

    /// List the templates on the server
    List {
        /// PostgreSQL connection string
        #[arg(long)]
        connection_string: Option<String>,
    },
}

impl Cli {
    pub fn parse_args() -> Self {
        Self::parse()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_plan_command_parsing() {
        let args = vec![
            "pgmg",
            "plan",
            "--migrations-dir", "/path/to/migrations",
            "--code-dir", "/path/to/sql",
            "--connection-string", "postgresql://user:pass@localhost/db"
        ];
        
        let cli = Cli::try_parse_from(args).unwrap();
        
        match cli.command {
            Commands::Plan { migrations_dir, code_dir, connection_string, output_graph } => {
                assert_eq!(migrations_dir, Some(PathBuf::from("/path/to/migrations")));
                assert_eq!(code_dir, Some(PathBuf::from("/path/to/sql")));
                assert_eq!(connection_string, Some("postgresql://user:pass@localhost/db".to_string()));
                assert_eq!(output_graph, None);
            }
            _ => panic!("Expected Plan command"),
        }
    }

    #[test]
    fn test_format_flag_after_subcommand() {
        let args = vec!["pgmg", "plan", "--format", "json"];
        let cli = Cli::try_parse_from(args).unwrap();
        assert_eq!(cli.format, OutputFormat::Json);
    }

    #[test]
    fn test_format_flag_before_subcommand() {
        let args = vec!["pgmg", "--format", "json", "apply"];
        let cli = Cli::try_parse_from(args).unwrap();
        assert_eq!(cli.format, OutputFormat::Json);
    }

    #[test]
    fn test_format_defaults_to_text() {
        let args = vec!["pgmg", "plan"];
        let cli = Cli::try_parse_from(args).unwrap();
        assert_eq!(cli.format, OutputFormat::Text);
    }

    #[test]
    fn test_format_rejects_unknown_value() {
        let args = vec!["pgmg", "plan", "--format", "yaml"];
        assert!(Cli::try_parse_from(args).is_err());
    }

    #[test]
    fn test_apply_command_parsing() {
        let args = vec![
            "pgmg",
            "apply",
            "--code-dir", "/path/to/sql",
        ];
        
        let cli = Cli::try_parse_from(args).unwrap();
        
        match cli.command {
            Commands::Apply { migrations_dir, code_dir, connection_string, dev } => {
                assert_eq!(migrations_dir, None);
                assert_eq!(code_dir, Some(PathBuf::from("/path/to/sql")));
                assert_eq!(connection_string, None);
                assert_eq!(dev, false);
            }
            _ => panic!("Expected Apply command"),
        }
    }

    #[test]
    fn test_watch_command_parsing() {
        let args = vec![
            "pgmg",
            "watch",
            "--migrations-dir", "/path/to/migrations",
            "--code-dir", "/path/to/sql",
            "--connection-string", "postgresql://localhost/db",
            "--debounce-ms", "1000",
            "--no-auto-apply"
        ];
        
        let cli = Cli::try_parse_from(args).unwrap();
        
        match cli.command {
            Commands::Watch { migrations_dir, code_dir, connection_string, debounce_ms, no_auto_apply } => {
                assert_eq!(migrations_dir, Some(PathBuf::from("/path/to/migrations")));
                assert_eq!(code_dir, Some(PathBuf::from("/path/to/sql")));
                assert_eq!(connection_string, Some("postgresql://localhost/db".to_string()));
                assert_eq!(debounce_ms, 1000);
                assert_eq!(no_auto_apply, true);
            }
            _ => panic!("Expected Watch command"),
        }
    }

    #[test]
    fn test_plan_command_with_output_graph() {
        let args = vec![
            "pgmg",
            "plan",
            "--code-dir", "/path/to/sql",
            "--output-graph", "/path/to/graph.dot"
        ];
        
        let cli = Cli::try_parse_from(args).unwrap();
        
        match cli.command {
            Commands::Plan { migrations_dir, code_dir, connection_string, output_graph } => {
                assert_eq!(migrations_dir, None);
                assert_eq!(code_dir, Some(PathBuf::from("/path/to/sql")));
                assert_eq!(connection_string, None);
                assert_eq!(output_graph, Some(PathBuf::from("/path/to/graph.dot")));
            }
            _ => panic!("Expected Plan command"),
        }
    }

    #[test]
    fn test_reset_command_parsing() {
        let args = vec![
            "pgmg",
            "reset",
            "--connection-string", "postgresql://localhost/test_db",
            "--force"
        ];
        
        let cli = Cli::try_parse_from(args).unwrap();
        
        match cli.command {
            Commands::Reset { connection_string, force } => {
                assert_eq!(connection_string, Some("postgresql://localhost/test_db".to_string()));
                assert_eq!(force, true);
            }
            _ => panic!("Expected Reset command"),
        }
    }

    #[test]
    fn test_test_command_parsing() {
        let args = vec![
            "pgmg",
            "test",
            "tests/",
            "--connection-string", "postgresql://localhost/test_db",
            "--tap-output"
        ];
        
        let cli = Cli::try_parse_from(args).unwrap();
        
        match cli.command {
            Commands::Test { path, connection_string, tap_output, all, quiet } => {
                assert_eq!(path, Some(PathBuf::from("tests/")));
                assert_eq!(connection_string, Some("postgresql://localhost/test_db".to_string()));
                assert_eq!(tap_output, true);
                assert_eq!(all, false);
                assert_eq!(quiet, false);
            }
            _ => panic!("Expected Test command"),
        }
    }

    #[test]
    fn test_seed_command_parsing() {
        let args = vec![
            "pgmg",
            "seed",
            "--seed-dir", "/path/to/seeds",
            "--connection-string", "postgresql://localhost/test_db"
        ];
        
        let cli = Cli::try_parse_from(args).unwrap();
        
        match cli.command {
            Commands::Seed { seed_dir, connection_string, .. } => {
                assert_eq!(seed_dir, Some(PathBuf::from("/path/to/seeds")));
                assert_eq!(connection_string, Some("postgresql://localhost/test_db".to_string()));
            }
            _ => panic!("Expected Seed command"),
        }
    }

    #[test]
    fn test_template_command_parsing() {
        let cli = Cli::try_parse_from(["pgmg", "template", "ensure", "--profile", "test"]).unwrap();
        match cli.command {
            Commands::Template { action: TemplateAction::Ensure { profile, connection_string } } => {
                assert_eq!(profile, "test");
                assert_eq!(connection_string, None);
            }
            _ => panic!("Expected template ensure"),
        }

        let cli = Cli::try_parse_from(["pgmg", "template", "rebuild"]).unwrap();
        match cli.command {
            Commands::Template { action: TemplateAction::Rebuild { profile, .. } } => assert_eq!(profile, "schema"),
            _ => panic!("Expected template rebuild"),
        }
    }

    #[test]
    fn test_seed_profile_conflicts_with_seed_dir() {
        assert!(Cli::try_parse_from(["pgmg", "seed", "--profile", "test"]).is_ok());
        assert!(Cli::try_parse_from(["pgmg", "seed", "--profile", "test", "--seed-dir", "seeds"]).is_err());
    }

    #[test]
    fn test_seed_command_minimal() {
        let args = vec![
            "pgmg",
            "seed",
        ];
        
        let cli = Cli::try_parse_from(args).unwrap();
        
        match cli.command {
            Commands::Seed { seed_dir, connection_string, .. } => {
                assert_eq!(seed_dir, None);
                assert_eq!(connection_string, None);
            }
            _ => panic!("Expected Seed command"),
        }
    }
}