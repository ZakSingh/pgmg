use tokio_postgres::Client;
use std::collections::{HashMap, HashSet};
use crate::sql::{ObjectType, QualifiedIdent, state_object_name, parse_state_object_name};
use std::time::SystemTime;

#[derive(Debug, Clone)]
pub struct MigrationRecord {
    pub name: String,
    pub applied_at: SystemTime,
}

#[derive(Debug, Clone)]
pub struct ObjectRecord {
    pub object_type: ObjectType,
    pub object_name: QualifiedIdent,
    pub ddl_hash: String,
    pub last_applied: SystemTime,
    /// For triggers only: the table the trigger is defined on (parsed from the
    /// `name:table` state key). None for legacy-format trigger rows.
    pub trigger_table: Option<QualifiedIdent>,
}

const DEPENDENCY_ANALYSIS_KEY: &str = "dependency_analysis";

/// Bumped when the dependency analysis starts finding dependencies it used to
/// miss, so that the rows of objects applied before the change are recorded
/// again. 2: calls made by a plpgsql statement that ends in one, CALL, MERGE.
const DEPENDENCY_ANALYSIS_VERSION: &str = "2";

pub struct StateManager<'a> {
    client: &'a Client,
}

impl<'a> StateManager<'a> {
    pub fn new(client: &'a Client) -> Self {
        Self { client }
    }

    /// Initialize the state tracking tables if they don't exist
    pub async fn initialize(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        // Suppress NOTICE messages during initialization
        // (PostgreSQL emits "already exists, skipping" for IF NOT EXISTS)
        self.client.execute("SET client_min_messages = 'WARNING'", &[]).await?;

        // Create pgmg schema if it doesn't exist
        self.client.execute(
            r#"
            CREATE SCHEMA IF NOT EXISTS pgmg
            "#,
            &[],
        ).await?;

        // Create pgmg_migrations table
        self.client.execute(
            r#"
            CREATE TABLE IF NOT EXISTS pgmg.pgmg_migrations (
                name TEXT PRIMARY KEY,
                applied_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
            )
            "#,
            &[],
        ).await?;

        // Facts about the state itself, such as which version of the
        // dependency analysis recorded pgmg_dependencies
        self.client.execute(
            r#"
            CREATE TABLE IF NOT EXISTS pgmg.pgmg_meta (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            )
            "#,
            &[],
        ).await?;

        // Create pgmg_state table for object tracking
        self.client.execute(
            r#"
            CREATE TABLE IF NOT EXISTS pgmg.pgmg_state (
                object_type TEXT NOT NULL,
                object_name TEXT NOT NULL,
                ddl_hash TEXT NOT NULL,
                last_applied TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
                PRIMARY KEY (object_type, object_name)
            )
            "#,
            &[],
        ).await?;

        // Create pgmg_dependencies table for tracking object dependencies
        self.client.execute(
            r#"
            CREATE TABLE IF NOT EXISTS pgmg.pgmg_dependencies (
                dependent_type TEXT NOT NULL,
                dependent_name TEXT NOT NULL,
                dependency_type TEXT NOT NULL,
                dependency_name TEXT NOT NULL,
                dependency_kind TEXT NOT NULL,
                PRIMARY KEY (dependent_type, dependent_name, dependency_type, dependency_name)
            )
            "#,
            &[],
        ).await?;

        // Create indexes for performance optimization
        // Index on object_type for filtering queries by type
        self.client.execute(
            r#"
            CREATE INDEX IF NOT EXISTS idx_pgmg_state_object_type
            ON pgmg.pgmg_state (object_type)
            "#,
            &[],
        ).await?;

        // Index on last_applied for time-based queries
        self.client.execute(
            r#"
            CREATE INDEX IF NOT EXISTS idx_pgmg_state_last_applied
            ON pgmg.pgmg_state (last_applied)
            "#,
            &[],
        ).await?;

        // Index on migrations applied_at for chronological queries
        self.client.execute(
            r#"
            CREATE INDEX IF NOT EXISTS idx_pgmg_migrations_applied_at
            ON pgmg.pgmg_migrations (applied_at)
            "#,
            &[],
        ).await?;

        // Indexes for dependency lookups
        self.client.execute(
            r#"
            CREATE INDEX IF NOT EXISTS idx_pgmg_dependencies_dependent
            ON pgmg.pgmg_dependencies (dependent_type, dependent_name)
            "#,
            &[],
        ).await?;

        self.client.execute(
            r#"
            CREATE INDEX IF NOT EXISTS idx_pgmg_dependencies_dependency
            ON pgmg.pgmg_dependencies (dependency_type, dependency_name)
            "#,
            &[],
        ).await?;

        self.upgrade_legacy_trigger_identity().await?;

        // Restore default message level
        self.client.execute("SET client_min_messages = 'NOTICE'", &[]).await?;

        Ok(())
    }

    /// One-time upgrade of legacy trigger state keys from `name` to `name:table`.
    ///
    /// Trigger identity used to be the bare trigger name, which collides when
    /// two triggers share a name on different tables. Legacy rows (no ':' in
    /// the key) are expanded into one row per recorded relation dependency,
    /// carrying the legacy hash. A trigger with several relation deps (e.g. a
    /// constraint trigger, or a name shared by two triggers whose deps merged
    /// under the one key) gets one row per table — at worst a spurious row
    /// that resolves as a no-op `DROP TRIGGER IF EXISTS` or a cheap recreate
    /// on the next apply. Legacy rows with no relation dep are dropped; the
    /// trigger re-plans as a create, which pre-drops defensively.
    ///
    /// Idempotent: upgraded keys contain ':', so re-runs match nothing.
    /// Comment rows also contain ':' but have object_type = 'comment' and are
    /// never touched.
    async fn upgrade_legacy_trigger_identity(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        // batch_execute runs all statements in one implicit transaction
        self.client.batch_execute(
            r#"
            -- 1. Expand each legacy trigger state row into one row per relation dep.
            INSERT INTO pgmg.pgmg_state (object_type, object_name, ddl_hash, last_applied)
            SELECT s.object_type,
                   s.object_name || ':' || d.dependency_name,
                   s.ddl_hash,
                   s.last_applied
            FROM pgmg.pgmg_state s
            JOIN pgmg.pgmg_dependencies d
              ON d.dependent_type = 'trigger'
             AND d.dependent_name = s.object_name
             AND d.dependency_type = 'relation'
            WHERE s.object_type = 'trigger'
              AND position(':' in s.object_name) = 0
            ON CONFLICT (object_type, object_name) DO NOTHING;

            -- 2. Drop all legacy trigger state rows.
            DELETE FROM pgmg.pgmg_state
            WHERE object_type = 'trigger'
              AND position(':' in object_name) = 0;

            -- 3. Rewrite legacy trigger dependency rows: each relation dep
            --    attaches to its own composite identity; function/type deps
            --    replicate to every expanded identity (safe over-approximation,
            --    replaced wholesale on the trigger's next recreate).
            INSERT INTO pgmg.pgmg_dependencies
              (dependent_type, dependent_name, dependency_type, dependency_name, dependency_kind)
            SELECT d.dependent_type,
                   d.dependent_name || ':' || r.dependency_name,
                   d.dependency_type,
                   d.dependency_name,
                   d.dependency_kind
            FROM pgmg.pgmg_dependencies d
            JOIN pgmg.pgmg_dependencies r
              ON r.dependent_type = 'trigger'
             AND r.dependent_name = d.dependent_name
             AND r.dependency_type = 'relation'
            WHERE d.dependent_type = 'trigger'
              AND position(':' in d.dependent_name) = 0
              AND (d.dependency_type <> 'relation' OR d.dependency_name = r.dependency_name)
            ON CONFLICT DO NOTHING;

            -- 4. Drop all legacy trigger dependency rows.
            DELETE FROM pgmg.pgmg_dependencies
            WHERE dependent_type = 'trigger'
              AND position(':' in dependent_name) = 0;
            "#,
        ).await?;

        Ok(())
    }

    /// Get all applied migrations
    pub async fn get_applied_migrations(&self) -> Result<Vec<MigrationRecord>, Box<dyn std::error::Error + Send + Sync>> {
        let rows = self.client.query(
            "SELECT name, applied_at FROM pgmg.pgmg_migrations ORDER BY applied_at",
            &[],
        ).await?;

        let mut migrations = Vec::new();
        for row in rows {
            migrations.push(MigrationRecord {
                name: row.get(0),
                applied_at: row.get(1),
            });
        }

        Ok(migrations)
    }

    /// Record a migration as applied
    pub async fn record_migration(&self, name: &str) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.client.execute(
            "INSERT INTO pgmg.pgmg_migrations (name) VALUES ($1) ON CONFLICT (name) DO NOTHING",
            &[&name],
        ).await?;

        Ok(())
    }

    /// Get all tracked objects with their current hashes
    pub async fn get_tracked_objects(&self) -> Result<Vec<ObjectRecord>, Box<dyn std::error::Error + Send + Sync>> {
        let rows = self.client.query(
            "SELECT object_type, object_name, ddl_hash, last_applied FROM pgmg.pgmg_state ORDER BY object_name",
            &[],
        ).await?;

        let mut objects = Vec::new();
        for row in rows {
            let object_type_str: String = row.get(0);
            let object_type = match self.string_to_object_type(&object_type_str) {
                Some(object_type) => object_type,
                None => continue, // Skip unknown types
            };

            let object_name_str: String = row.get(1);
            let (object_name, trigger_table) = parse_state_object_name(&object_type, &object_name_str);

            objects.push(ObjectRecord {
                object_type,
                object_name,
                ddl_hash: row.get(2),
                last_applied: row.get(3),
                trigger_table,
            });
        }

        Ok(objects)
    }

    /// Check if pgmg has never applied anything to this database (fresh build):
    /// no recorded migrations AND no tracked objects. Checking migrations alone
    /// would misclassify migration-less (declarative-only) projects as fresh on
    /// every apply, silently disabling transactional mode.
    pub async fn is_empty(&self) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
        let count: i64 = self.client.query_one(
            "SELECT (SELECT COUNT(*) FROM pgmg.pgmg_migrations)
                  + (SELECT COUNT(*) FROM pgmg.pgmg_state)",
            &[],
        ).await?.get(0);
        Ok(count == 0)
    }

    /// Update or insert an object's hash
    pub async fn update_object_hash(
        &self,
        object_type: &ObjectType,
        object_name: &QualifiedIdent,
        trigger_table: Option<&QualifiedIdent>,
        ddl_hash: &str,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let object_type_str = self.object_type_to_string(object_type);
        let qualified_name = state_object_name(object_type, object_name, trigger_table);

        self.client.execute(
            r#"
            INSERT INTO pgmg.pgmg_state (object_type, object_name, ddl_hash) 
            VALUES ($1, $2, $3)
            ON CONFLICT (object_type, object_name) 
            DO UPDATE SET ddl_hash = $3, last_applied = NOW()
            "#,
            &[&object_type_str, &qualified_name, &ddl_hash],
        ).await?;

        Ok(())
    }

    /// Remove an object from tracking (when it's deleted)
    pub async fn remove_object(
        &self,
        object_type: &ObjectType,
        object_name: &QualifiedIdent,
        trigger_table: Option<&QualifiedIdent>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let object_type_str = self.object_type_to_string(object_type);
        let qualified_name = state_object_name(object_type, object_name, trigger_table);

        self.client.execute(
            "DELETE FROM pgmg.pgmg_state WHERE object_type = $1 AND object_name = $2",
            &[&object_type_str, &qualified_name],
        ).await?;

        // Also remove dependencies
        self.remove_object_dependencies(object_type, object_name, trigger_table).await?;

        Ok(())
    }

    /// Get the hash for a specific object, if it exists
    pub async fn get_object_hash(
        &self,
        object_type: &ObjectType,
        object_name: &QualifiedIdent,
        trigger_table: Option<&QualifiedIdent>,
    ) -> Result<Option<String>, Box<dyn std::error::Error + Send + Sync>> {
        let object_type_str = self.object_type_to_string(object_type);
        let qualified_name = state_object_name(object_type, object_name, trigger_table);

        let rows = self.client.query(
            "SELECT ddl_hash FROM pgmg.pgmg_state WHERE object_type = $1 AND object_name = $2",
            &[&object_type_str, &qualified_name],
        ).await?;

        if let Some(row) = rows.first() {
            Ok(Some(row.get(0)))
        } else {
            Ok(None)
        }
    }

    /// Get names of all applied migrations
    pub async fn get_applied_migration_names(&self) -> Result<HashSet<String>, Box<dyn std::error::Error + Send + Sync>> {
        let rows = self.client.query(
            "SELECT name FROM pgmg.pgmg_migrations",
            &[],
        ).await?;

        let mut names = HashSet::new();
        for row in rows {
            names.insert(row.get(0));
        }

        Ok(names)
    }

    /// Record again the dependencies of every object that is unchanged since
    /// it was applied, if they were recorded by an older dependency analysis.
    ///
    /// An object's dependencies are stored when it is applied, so an object
    /// that has not changed since keeps what the analysis of that day found,
    /// and a later fix to the analysis never reaches it. What a migration's
    /// altered table takes with it is read from those rows. An object whose
    /// file has changed is left alone: its rows describe the definition in the
    /// database, and are replaced when the new one is applied.
    pub async fn refresh_stale_dependencies(
        &self,
        file_objects: &[crate::sql::SqlObject],
        db_objects: &[ObjectRecord],
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let recorded: Option<String> = self.client
            .query_opt("SELECT value FROM pgmg.pgmg_meta WHERE key = $1", &[&DEPENDENCY_ANALYSIS_KEY])
            .await?
            .map(|row| row.get(0));
        if recorded.as_deref() == Some(DEPENDENCY_ANALYSIS_VERSION) {
            return Ok(());
        }

        let applied: HashMap<(String, String), &str> = db_objects.iter()
            .map(|object| {
                let name = state_object_name(&object.object_type, &object.object_name, object.trigger_table.as_ref());
                ((self.object_type_to_string(&object.object_type).to_string(), name), object.ddl_hash.as_str())
            })
            .collect();
        let unchanged: Vec<&crate::sql::SqlObject> = file_objects.iter()
            .filter(|object| {
                let name = state_object_name(&object.object_type, &object.qualified_name, object.trigger_table.as_ref());
                let key = (self.object_type_to_string(&object.object_type).to_string(), name);
                applied.get(&key) == Some(&object.ddl_hash.as_str())
            })
            .collect();

        self.client.batch_execute("BEGIN").await?;
        let refreshed = async {
            for object in &unchanged {
                self.store_object_dependencies(
                    &object.object_type,
                    &object.qualified_name,
                    object.trigger_table.as_ref(),
                    &object.dependencies,
                ).await?;
            }
            self.client.execute(
                "INSERT INTO pgmg.pgmg_meta (key, value) VALUES ($1, $2) \
                 ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
                &[&DEPENDENCY_ANALYSIS_KEY, &DEPENDENCY_ANALYSIS_VERSION],
            ).await?;
            Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
        }.await;
        match refreshed {
            Ok(()) => self.client.batch_execute("COMMIT").await?,
            Err(error) => {
                let _ = self.client.batch_execute("ROLLBACK").await;
                return Err(error);
            }
        }
        if !unchanged.is_empty() {
            tracing::info!(objects = unchanged.len(), "Recorded dependencies again with the current analysis");
        }
        Ok(())
    }

    /// Store dependencies for an object
    pub async fn store_object_dependencies(
        &self,
        object_type: &ObjectType,
        object_name: &QualifiedIdent,
        trigger_table: Option<&QualifiedIdent>,
        dependencies: &crate::sql::Dependencies,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let object_type_str = self.object_type_to_string(object_type);
        let qualified_name = state_object_name(object_type, object_name, trigger_table);

        // First, remove existing dependencies for this object
        self.client.execute(
            "DELETE FROM pgmg.pgmg_dependencies WHERE dependent_type = $1 AND dependent_name = $2",
            &[&object_type_str, &qualified_name],
        ).await?;
        
        // Store relation dependencies
        for dep in &dependencies.relations {
            let dep_qualified = self.format_qualified_name(dep);
            // Relations could be tables, views, or materialized views - we store as generic "relation"
            self.client.execute(
                r#"
                INSERT INTO pgmg.pgmg_dependencies 
                (dependent_type, dependent_name, dependency_type, dependency_name, dependency_kind)
                VALUES ($1, $2, 'relation', $3, 'hard')
                "#,
                &[&object_type_str, &qualified_name, &dep_qualified],
            ).await?;
        }
        
        // Store function dependencies
        for dep in &dependencies.functions {
            let dep_qualified = self.format_qualified_name(dep);
            // Determine dependency kind based on dependent object type
            let dep_kind = match object_type {
                ObjectType::Function | ObjectType::Procedure => "soft",
                _ => "hard",
            };
            self.client.execute(
                r#"
                INSERT INTO pgmg.pgmg_dependencies 
                (dependent_type, dependent_name, dependency_type, dependency_name, dependency_kind)
                VALUES ($1, $2, 'function', $3, $4)
                "#,
                &[&object_type_str, &qualified_name, &dep_qualified, &dep_kind],
            ).await?;
        }
        
        // Store type dependencies
        for dep in &dependencies.types {
            let dep_qualified = self.format_qualified_name(dep);
            self.client.execute(
                r#"
                INSERT INTO pgmg.pgmg_dependencies 
                (dependent_type, dependent_name, dependency_type, dependency_name, dependency_kind)
                VALUES ($1, $2, 'type', $3, 'hard')
                "#,
                &[&object_type_str, &qualified_name, &dep_qualified],
            ).await?;
        }
        
        Ok(())
    }
    
    /// Remove all dependencies for an object (when it's deleted)
    pub async fn remove_object_dependencies(
        &self,
        object_type: &ObjectType,
        object_name: &QualifiedIdent,
        trigger_table: Option<&QualifiedIdent>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let object_type_str = self.object_type_to_string(object_type);
        let qualified_name = state_object_name(object_type, object_name, trigger_table);

        // Remove as dependent
        self.client.execute(
            "DELETE FROM pgmg.pgmg_dependencies WHERE dependent_type = $1 AND dependent_name = $2",
            &[&object_type_str, &qualified_name],
        ).await?;
        
        // Remove as dependency (cleanup references from other objects)
        self.client.execute(
            "DELETE FROM pgmg.pgmg_dependencies WHERE dependency_type = $1 AND dependency_name = $2",
            &[&object_type_str, &qualified_name],
        ).await?;
        
        Ok(())
    }
    
    /// Get stored dependencies for deleted objects.
    ///
    /// `deleted_objects` names are the raw state strings (`name:table` for
    /// triggers); the returned tuples carry the parsed name and trigger table.
    pub async fn get_deleted_object_dependencies(
        &self,
        deleted_objects: &[(ObjectType, String)],
    ) -> Result<Vec<(ObjectType, QualifiedIdent, Option<QualifiedIdent>, crate::sql::Dependencies)>, Box<dyn std::error::Error + Send + Sync>> {
        if deleted_objects.is_empty() {
            return Ok(Vec::new());
        }
        
        let mut result = Vec::new();
        
        for (object_type, object_name) in deleted_objects {
            let object_type_str = self.object_type_to_string(object_type);
            
            // Query dependencies for this deleted object
            let rows = self.client.query(
                r#"
                SELECT dependency_type, dependency_name, dependency_kind
                FROM pgmg.pgmg_dependencies
                WHERE dependent_type = $1 AND dependent_name = $2
                "#,
                &[&object_type_str, object_name],
            ).await?;
            
            let mut dependencies = crate::sql::Dependencies::default();
            
            for row in rows {
                let dep_type: String = row.get(0);
                let dep_name: String = row.get(1);
                let dep_qualified = QualifiedIdent::from_qualified_name(&dep_name);
                
                match dep_type.as_str() {
                    "relation" => {
                        dependencies.relations.insert(dep_qualified);
                    }
                    "function" => {
                        dependencies.functions.insert(dep_qualified);
                    }
                    "type" => {
                        dependencies.types.insert(dep_qualified);
                    }
                    _ => {} // Ignore unknown dependency types
                }
            }
            
            let (object_qualified, trigger_table) = parse_state_object_name(object_type, object_name);
            result.push((object_type.clone(), object_qualified, trigger_table, dependencies));
        }
        
        Ok(result)
    }
    
    // Helper method to convert ObjectType to string
    fn object_type_to_string(&self, object_type: &ObjectType) -> &'static str {
        match object_type {
            ObjectType::Table => "table",
            ObjectType::View => "view",
            ObjectType::MaterializedView => "materialized_view",
            ObjectType::Function => "function",
            ObjectType::Procedure => "procedure",
            ObjectType::Type => "type",
            ObjectType::Domain => "domain",
            ObjectType::Index => "index",
            ObjectType::Trigger => "trigger",
            ObjectType::Comment => "comment",
            ObjectType::CronJob => "cron_job",
            ObjectType::Aggregate => "aggregate",
            ObjectType::Operator => "operator",
        }
    }
    
    // Helper method to format qualified names consistently
    fn format_qualified_name(&self, name: &QualifiedIdent) -> String {
        match &name.schema {
            Some(schema) => format!("{}.{}", schema, name.name),
            None => name.name.clone(),
        }
    }

    // Helper method to convert string back to ObjectType
    fn string_to_object_type(&self, s: &str) -> Option<ObjectType> {
        match s {
            "table" => Some(ObjectType::Table),
            "view" => Some(ObjectType::View),
            "materialized_view" => Some(ObjectType::MaterializedView),
            "function" => Some(ObjectType::Function),
            "procedure" => Some(ObjectType::Procedure),
            "type" => Some(ObjectType::Type),
            "domain" => Some(ObjectType::Domain),
            "index" => Some(ObjectType::Index),
            "trigger" => Some(ObjectType::Trigger),
            "comment" => Some(ObjectType::Comment),
            "cron_job" => Some(ObjectType::CronJob),
            "aggregate" => Some(ObjectType::Aggregate),
            "operator" => Some(ObjectType::Operator),
            _ => None,
        }
    }

    /// Find all managed objects that depend on the given relations (tables).
    ///
    /// This is used to identify objects that need to be pre-dropped before
    /// migrations that alter these tables.
    ///
    /// Relation dependencies are stored exactly as the managed SQL spelled them, so
    /// a view reading `public.accounts` and a migration altering `accounts` name the
    /// same table two ways. Both sides are compared with an unqualified name taken
    /// to mean the `public` schema, the same default the dependency graph uses.
    pub async fn find_dependents_of_relations(
        &self,
        relations: &[QualifiedIdent],
    ) -> Result<Vec<(ObjectType, String)>, Box<dyn std::error::Error + Send + Sync>> {
        if relations.is_empty() {
            return Ok(Vec::new());
        }

        let relations: Vec<String> = relations
            .iter()
            .map(|r| format!("{}.{}", r.schema.as_deref().unwrap_or("public"), r.name))
            .collect();

        let rows = self.client.query(
            r#"
            SELECT DISTINCT dependent_type, dependent_name
            FROM pgmg.pgmg_dependencies
            WHERE dependency_type = 'relation'
            AND CASE WHEN position('.' IN dependency_name) = 0
                     THEN 'public.' || dependency_name
                     ELSE dependency_name
                END = ANY($1)
            "#,
            &[&relations],
        ).await?;

        let mut result = Vec::new();
        for row in rows {
            let dep_type_str: String = row.get(0);
            let dep_name: String = row.get(1);

            if let Some(obj_type) = self.string_to_object_type(&dep_type_str) {
                result.push((obj_type, dep_name));
            }
        }

        Ok(result)
    }

    /// Find all managed objects that depend on any of the given types or
    /// domains. As with relations, an unqualified name on either side of the
    /// comparison means `public`.
    pub async fn find_dependents_of_types(
        &self,
        types: &[QualifiedIdent],
    ) -> Result<Vec<(ObjectType, String)>, Box<dyn std::error::Error + Send + Sync>> {
        if types.is_empty() {
            return Ok(Vec::new());
        }

        let types: Vec<String> = types
            .iter()
            .map(|t| format!("{}.{}", t.schema.as_deref().unwrap_or("public"), t.name))
            .collect();

        let rows = self.client.query(
            r#"
            SELECT DISTINCT dependent_type, dependent_name
            FROM pgmg.pgmg_dependencies
            WHERE dependency_type = 'type'
            AND CASE WHEN position('.' IN dependency_name) = 0
                     THEN 'public.' || dependency_name
                     ELSE dependency_name
                END = ANY($1)
            ORDER BY 1, 2
            "#,
            &[&types],
        ).await?;

        Ok(rows.iter()
            .filter_map(|row| {
                let dep_type: String = row.get(0);
                self.string_to_object_type(&dep_type).map(|t| (t, row.get::<_, String>(1)))
            })
            .collect())
    }

    /// What the catalog knows about a constraint a pending migration drops.
    ///
    /// An unqualified table name means `public`, as everywhere in pgmg.
    pub async fn dropped_constraint_use(
        &self,
        table: &QualifiedIdent,
        constraint: &str,
    ) -> Result<ConstraintUse, Box<dyn std::error::Error + Send + Sync>> {
        let schema = table.schema.as_deref().unwrap_or("public");
        let row = self.client.query_one(
            r#"
            SELECT
                count(DISTINCT r.oid) AS tables,
                count(c.oid) AS found,
                count(d.objid) AS dependents
            FROM pg_class r
            JOIN pg_namespace n ON n.oid = r.relnamespace
            LEFT JOIN pg_constraint c ON c.conrelid = r.oid AND c.conname = $3
            LEFT JOIN pg_depend d
                ON d.refclassid = 'pg_constraint'::regclass
               AND d.refobjid = c.oid
               AND d.deptype = 'n'
            WHERE n.nspname = $1 AND r.relname = $2
            "#,
            &[&schema, &table.name, &constraint],
        ).await?;

        let tables: i64 = row.get("tables");
        let found: i64 = row.get("found");
        let dependents: i64 = row.get("dependents");
        Ok(if tables == 0 {
            ConstraintUse::UnknownTable
        } else if found == 0 {
            ConstraintUse::NoSuchConstraint
        } else if dependents > 0 {
            ConstraintUse::DependedOn
        } else {
            ConstraintUse::Unused
        })
    }
}

/// See [`StateManager::dropped_constraint_use`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConstraintUse {
    /// Something in the catalog depends on the constraint itself (a view that
    /// groups by a primary key and selects other columns does).
    DependedOn,
    /// The constraint exists and nothing depends on it.
    Unused,
    /// The table exists but has no constraint of that name. Nothing existing
    /// can depend on it, unless an earlier pending migration gives an
    /// existing constraint that name.
    NoSuchConstraint,
    /// The table cannot be found (it may be created or renamed by an earlier
    /// pending migration), so nothing is known.
    UnknownTable,
}

#[cfg(test)]
mod tests {
    use super::*;
    
    // Note: These tests would require a real database connection
    // For now, we'll add integration tests that can be run manually
    
    #[test]
    fn test_object_type_string_conversion() {
        let view_type = ObjectType::View;
        let type_str = match view_type {
            ObjectType::Table => "table",
            ObjectType::View => "view",
            ObjectType::MaterializedView => "materialized_view",
            ObjectType::Function => "function",
            ObjectType::Procedure => "procedure",
            ObjectType::Type => "type",
            ObjectType::Domain => "domain",
            ObjectType::Index => "index",
            ObjectType::Trigger => "trigger",
            ObjectType::Comment => "comment",
            ObjectType::CronJob => "cron_job",
            ObjectType::Aggregate => "aggregate",
            ObjectType::Operator => "operator",
        };
        
        assert_eq!(type_str, "view");
    }

    #[test]
    fn test_qualified_name_formatting() {
        let qualified = QualifiedIdent::new(Some("api".to_string()), "user_stats".to_string());
        let formatted = match &qualified.schema {
            Some(schema) => format!("{}.{}", schema, qualified.name),
            None => qualified.name.clone(),
        };
        
        assert_eq!(formatted, "api.user_stats");
        
        let unqualified = QualifiedIdent::from_name("users".to_string());
        let formatted2 = match &unqualified.schema {
            Some(schema) => format!("{}.{}", schema, unqualified.name),
            None => unqualified.name.clone(),
        };
        
        assert_eq!(formatted2, "users");
    }
}