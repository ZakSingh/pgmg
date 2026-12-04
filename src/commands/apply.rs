use std::path::PathBuf;
use std::time::Duration;
use std::collections::HashSet;
use crate::db::{StateManager, connect_to_database, DatabaseConfig, AdvisoryLockManager, AdvisoryLockError};
use crate::db::introspect::{get_existing_function_signatures, quote_qualified_identifier};
use crate::sql::{SqlObject, ObjectType, state_object_name, parse_state_object_name, objects::{calculate_ddl_hash, extract_trigger_table}, splitter::split_sql_file, migration_analyzer::extract_enum_add_value_statements};
use crate::commands::plan::{execute_plan, ChangeOperation, PlanResult};
use crate::config::PgmgConfig;
use crate::analysis::{ObjectRef, Severity, SeverityCounts};
use crate::notify::{ObjectLoadedNotification, emit_object_loaded_notification, ApplyInitiatedNotification, emit_apply_initiated_notification, ApplyFailedNotification, emit_apply_failed_notification, ApplySucceededNotification, emit_apply_succeeded_notification};
use crate::plpgsql_check::{check_modified_functions, check_soft_dependent_functions, display_check_errors};
use crate::error::format_postgres_error_with_details;
use tracing::{info, warn, debug, error};
use tokio_postgres::GenericClient;
use tokio_postgres::error::SqlState;

#[cfg(feature = "cli")]
use crate::style::Colorize;

#[derive(Debug, Default, serde::Serialize)]
pub struct ApplyResult {
    pub migrations_applied: Vec<String>,
    pub objects_created: Vec<String>,
    pub objects_updated: Vec<String>,
    pub objects_deleted: Vec<String>,
    pub errors: Vec<String>,
    pub plpgsql_errors_found: usize,
    pub plpgsql_warnings_found: usize,
    /// Worst client-compatibility impact of what this run planned to apply
    /// (Safe when there was nothing to do), as `pgmg plan` reports it.
    pub severity: Severity,
    pub severity_counts: SeverityCounts,
}

/// How many times the apply transaction runs before a lost deadlock fails the
/// apply. Dropping an object takes its lock after its dependents', while a
/// query reading through them takes the same locks in its own order, so an
/// apply under live traffic can be picked as the deadlock victim through no
/// fault of the plan.
const APPLY_ATTEMPTS: u32 = 3;

/// Pause before retrying, multiplied by the number of attempts made so far.
const DEADLOCK_RETRY_PAUSE: Duration = Duration::from_millis(500);

/// A failed apply attempt. The message is what the apply reports; the SQLSTATE
/// is that of the statement that failed, if one did, kept so a lost deadlock
/// can be told apart from an error a retry would only repeat.
#[derive(Debug)]
struct ApplyFailure {
    message: String,
    sqlstate: Option<SqlState>,
}

impl ApplyFailure {
    fn new(message: impl Into<String>, sqlstate: Option<SqlState>) -> Self {
        Self { message: message.into(), sqlstate }
    }
}

impl std::fmt::Display for ApplyFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ApplyFailure {}

/// The SQLSTATE behind an error from the apply transaction, if PostgreSQL
/// raised it.
fn sqlstate_of(error: &(dyn std::error::Error + 'static)) -> Option<SqlState> {
    if let Some(failure) = error.downcast_ref::<ApplyFailure>() {
        return failure.sqlstate.clone();
    }
    error.downcast_ref::<tokio_postgres::Error>().and_then(|e| e.code().cloned())
}

pub async fn execute_apply(
    migrations_dir: Option<PathBuf>,
    code_dir: Option<PathBuf>,
    connection_string: String,
    config: &PgmgConfig,
) -> Result<ApplyResult, Box<dyn std::error::Error + Send + Sync>> {
    execute_apply_with_test_mode(migrations_dir, code_dir, connection_string, config, false).await
}

/// Execute apply with test mode support
pub async fn execute_apply_with_test_mode(
    migrations_dir: Option<PathBuf>,
    code_dir: Option<PathBuf>,
    connection_string: String,
    config: &PgmgConfig,
    test_mode: bool,
) -> Result<ApplyResult, Box<dyn std::error::Error + Send + Sync>> {
    execute_apply_with_lock_management(migrations_dir, code_dir, connection_string, config, test_mode).await
}

/// Library-friendly version of execute_apply
/// 
/// All output goes through the tracing system. Configure your tracing subscriber
/// to control how output is displayed or logged.
/// 
/// # Example
/// ```no_run
/// use pgmg::{PgmgConfig, apply_migrations};
/// use tracing_subscriber;
///
/// # async fn example() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
/// // Initialize tracing (you control the output format)
/// tracing_subscriber::fmt::init();
///
/// let config = PgmgConfig::load_from_file()?.unwrap_or_default();
/// let result = apply_migrations(&config).await?;
/// # Ok(())
/// # }
/// ```
pub async fn apply_migrations(
    config: &PgmgConfig,
) -> Result<ApplyResult, Box<dyn std::error::Error + Send + Sync>> {
    apply_migrations_with_options(config, None, None).await
}

/// Library-friendly version with custom directory options
pub async fn apply_migrations_with_options(
    config: &PgmgConfig,
    migrations_dir: Option<PathBuf>,
    code_dir: Option<PathBuf>,
) -> Result<ApplyResult, Box<dyn std::error::Error + Send + Sync>> {
    use tracing::{info_span, Instrument};
    
    // Get connection string from config
    let connection_string = config.connection_string.clone()
        .ok_or("No database connection string configured")?;
    
    info!("Starting database migrations");
    debug!(?migrations_dir, ?code_dir, "Migration directories");
    
    // Use default directories if not provided
    let migrations_dir = migrations_dir.or_else(|| config.migrations_dir.clone());
    let code_dir = code_dir.or_else(|| config.code_dir.clone());
    
    // Execute with detailed tracing
    let span = info_span!("apply_migrations");
    let result = execute_apply_with_lock_management(
        migrations_dir,
        code_dir,
        connection_string,
        config,
        false, // test_mode = false for normal apply
    ).instrument(span).await?;
    
    // Log summary information
    info!(
        migrations_applied = result.migrations_applied.len(),
        objects_created = result.objects_created.len(),
        objects_updated = result.objects_updated.len(),
        objects_deleted = result.objects_deleted.len(),
        "Migration completed successfully"
    );
    
    // Log details at debug level
    for migration in &result.migrations_applied {
        debug!(migration, "Applied migration");
    }
    for object in &result.objects_created {
        debug!(object, "Created object");
    }
    for object in &result.objects_updated {
        debug!(object, "Updated object");
    }
    for object in &result.objects_deleted {
        debug!(object, "Deleted object");
    }
    
    // Log any errors that were collected
    for error in &result.errors {
        error!(error, "Migration error");
    }
    
    // Warnings for PL/pgSQL issues
    if result.plpgsql_errors_found > 0 {
        error!(
            errors = result.plpgsql_errors_found,
            "PL/pgSQL errors found - functions may not work correctly"
        );
    }
    if result.plpgsql_warnings_found > 0 {
        warn!(
            warnings = result.plpgsql_warnings_found,
            "PL/pgSQL warnings found"
        );
    }
    
    Ok(result)
}

/// Execute apply with advisory lock management
async fn execute_apply_with_lock_management(
    migrations_dir: Option<PathBuf>,
    code_dir: Option<PathBuf>,
    connection_string: String,
    config: &PgmgConfig,
    test_mode: bool,
) -> Result<ApplyResult, Box<dyn std::error::Error + Send + Sync>> {
    // Parse base config from URL
    let mut db_config = DatabaseConfig::from_url(&connection_string)?;

    // Merge TLS config from PgmgConfig if present
    if let Ok(file_tls) = config.build_tls_config() {
        db_config = db_config.merge_tls_config(file_tls);
    }

    // Connect with merged TLS config
    let (client, connection) = connect_to_database(&db_config).await?;

    // Spawn connection handler
    connection.spawn();

    // Pass test_mode through to the inner function
    execute_apply_inner(client, migrations_dir, code_dir, connection_string, config, test_mode).await
}

async fn execute_apply_inner(
    mut client: tokio_postgres::Client,
    migrations_dir: Option<PathBuf>,
    code_dir: Option<PathBuf>,
    connection_string: String,
    config: &PgmgConfig,
    test_mode: bool,
) -> Result<ApplyResult, Box<dyn std::error::Error + Send + Sync>> {

    // Acquire advisory lock to prevent concurrent apply operations
    let mut lock_manager = AdvisoryLockManager::new(&connection_string);
    
    // Try to acquire lock with 30-second timeout
    match lock_manager.acquire_lock(&client, Duration::from_secs(30)).await {
        Ok(()) => {
            info!("Acquired concurrency lock for apply operation");
        }
        Err(AdvisoryLockError::Timeout { timeout_seconds }) => {
            return Err(format!(
                "Could not acquire lock for apply operation after {} seconds.\n\
                Another pgmg apply process may be running against this database.\n\
                If you're sure no other process is running, the lock may be stale and will be cleaned up when that session ends.",
                timeout_seconds
            ).into());
        }
        Err(e) => {
            return Err(format!("Failed to acquire advisory lock: {}", e).into());
        }
    }

    // Execute the apply operation
    let apply_result = execute_apply_internal(
        migrations_dir,
        code_dir,
        connection_string,
        config,
        &mut client,
        test_mode,
    ).await;

    // Always attempt to release the lock
    if let Err(e) = lock_manager.release_lock(&client).await {
        warn!("Failed to release advisory lock: {}", e);
        // Don't fail the operation if lock release fails - it will be cleaned up by PostgreSQL
    }

    apply_result
}


/// Internal apply function that runs with the lock already acquired
async fn execute_apply_internal(
    migrations_dir: Option<PathBuf>,
    code_dir: Option<PathBuf>,
    connection_string: String,
    config: &PgmgConfig,
    client: &mut tokio_postgres::Client,
    test_mode: bool,
) -> Result<ApplyResult, Box<dyn std::error::Error + Send + Sync>> {

    // Initialize state tracking
    let state_manager = StateManager::new(client);
    state_manager.initialize().await?;

    // Step 1: Get the plan to understand what needs to be applied
    let plan_result = execute_plan(
        migrations_dir.clone(),
        code_dir.clone(),
        connection_string.clone(),
        None, // No graph output for apply
    ).await?;

    let mut apply_result = ApplyResult {
        severity: plan_result.severity,
        severity_counts: plan_result.severity_counts,
        ..Default::default()
    };

    if plan_result.changes.is_empty() && plan_result.new_migrations.is_empty() {
        info!("No changes to apply. Database is up to date.");
        return Ok(apply_result);
    }

    // Logged before anything runs, so a failed apply still leaves a record of
    // what it set out to do.
    info!(
        severity = ?plan_result.severity,
        safe = plan_result.severity_counts.safe,
        transient = plan_result.severity_counts.transient,
        breaking = plan_result.severity_counts.breaking,
        changes = plan_result.changes.len(),
        migrations = plan_result.new_migrations.len(),
        "Applying plan"
    );

    // Announce the apply — and its overall client-compatibility severity —
    // before any change runs, so listeners can prepare (e.g. pause traffic
    // ahead of a breaking apply). Issued on the plain client (auto-commit):
    // inside the apply transaction the NOTIFY would only be delivered at
    // commit, after the changes had already landed.
    emit_apply_initiated(client, &plan_result).await;

    // Steps 2-3: execute the plan. Every apply_initiated gets closure: a
    // failure anywhere past this point is announced on pgmg.apply_failed
    // (a success announces on pgmg.apply_succeeded from within).
    if let Err(e) = apply_planned_changes(
        &migrations_dir,
        &code_dir,
        config,
        client,
        test_mode,
        &plan_result,
        &mut apply_result,
    ).await {
        emit_apply_failed(client, &plan_result, &apply_result, &e).await;
        return Err(e);
    }

    Ok(apply_result)
}

/// Steps 2-3 of an apply run: decide the transaction mode, pre-commit enum
/// values, and execute all planned changes. Split out so execute_apply_internal
/// can report any failure on the pgmg.apply_failed channel.
async fn apply_planned_changes(
    migrations_dir: &Option<PathBuf>,
    code_dir: &Option<PathBuf>,
    config: &PgmgConfig,
    client: &mut tokio_postgres::Client,
    test_mode: bool,
    plan_result: &PlanResult,
    apply_result: &mut ApplyResult,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // Step 2: Determine if we should use transaction mode
    // Use auto-commit mode for fresh builds and test mode
    // This allows ALTER TYPE ADD VALUE and other non-transactional DDL
    let state_manager = StateManager::new(client);
    let is_fresh_build = state_manager.is_empty().await?;
    let use_transaction = !test_mode && !is_fresh_build;

    if !test_mode {
        if use_transaction {
            debug!("Running in transactional mode (safe rollback on error)");
        } else {
            info!("Running in auto-commit mode (fresh build detected)");
            debug!("Note: Changes cannot be rolled back");
        }
    }

    // Step 2.5: Pre-commit ALTER TYPE ADD VALUE statements outside the transaction.
    // PostgreSQL prohibits using newly added enum values within the same transaction
    // they were added in. We extract these statements, run them with IF NOT EXISTS
    // in auto-commit mode, then skip them during the main migration.
    let mut pre_committed_enum_stmts: HashSet<String> = HashSet::new();

    if use_transaction {
        if let Some(migrations_dir) = migrations_dir {
            for migration_name in &plan_result.new_migrations {
                let migration_path = migrations_dir.join(format!("{}.sql", migration_name));
                if let Ok(content) = std::fs::read_to_string(&migration_path) {
                    if let Ok(enum_stmts) = extract_enum_add_value_statements(&content) {
                        for (original, rewritten) in &enum_stmts {
                            match client.execute(rewritten.as_str(), &[]).await {
                                Ok(_) => {
                                    debug!(sql = %rewritten, "Pre-committed enum value");
                                    pre_committed_enum_stmts.insert(original.clone());
                                }
                                Err(e) => {
                                    return Err(format!(
                                        "Failed to pre-commit enum value: {}\nSQL: {}",
                                        e, rewritten
                                    ).into());
                                }
                            }
                        }
                    }
                }
            }
        }

        if !pre_committed_enum_stmts.is_empty() {
            info!(
                count = pre_committed_enum_stmts.len(),
                "Pre-committed enum values outside transaction"
            );
        }
    }

    // Step 3: Execute changes in either transaction or auto-commit mode
    if use_transaction {
        // A lost deadlock rolled the whole transaction back, so the database is
        // as the plan found it and the same plan can run again. The advisory
        // lock is still held, and listeners hear of one apply however many
        // attempts it takes.
        let mut attempt = 1;
        loop {
            let error = match apply_in_transaction(client, apply_result, plan_result,
                                                   migrations_dir, code_dir, config, test_mode,
                                                   &pre_committed_enum_stmts).await {
                Ok(()) => break,
                Err(error) => error,
            };
            if attempt == APPLY_ATTEMPTS || sqlstate_of(&*error) != Some(SqlState::T_R_DEADLOCK_DETECTED) {
                return Err(error);
            }
            warn!(
                attempt,
                max_attempts = APPLY_ATTEMPTS,
                "Apply was rolled back as a deadlock victim; retrying"
            );
            // What the failed attempt recorded was rolled back with it.
            *apply_result = ApplyResult {
                severity: apply_result.severity,
                severity_counts: apply_result.severity_counts,
                ..Default::default()
            };
            tokio::time::sleep(DEADLOCK_RETRY_PAUSE * attempt).await;
            attempt += 1;
        }
        print_apply_success_message(apply_result, test_mode);
    } else {
        execute_all_changes(client, apply_result, plan_result,
                           migrations_dir, code_dir, config, test_mode,
                           &pre_committed_enum_stmts).await?;
        // Auto-commit mode: changes are already committed, so emit immediately.
        emit_apply_succeeded_if_changed(client, apply_result, plan_result).await;
        print_apply_success_message(apply_result, test_mode);
    }

    Ok(())
}

/// One attempt at the apply transaction: every planned change, then commit.
/// An error leaves the transaction rolled back.
async fn apply_in_transaction(
    client: &mut tokio_postgres::Client,
    apply_result: &mut ApplyResult,
    plan_result: &PlanResult,
    migrations_dir: &Option<PathBuf>,
    code_dir: &Option<PathBuf>,
    config: &PgmgConfig,
    test_mode: bool,
    pre_committed_enum_stmts: &HashSet<String>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let transaction = client.transaction().await?;
    execute_all_changes(&transaction, apply_result, plan_result,
                       migrations_dir, code_dir, config, test_mode,
                       pre_committed_enum_stmts).await?;
    // Emit the schema-changed NOTIFY inside the transaction so it is delivered
    // atomically on commit (and discarded if the commit below were to fail).
    emit_apply_succeeded_if_changed(&transaction, apply_result, plan_result).await;
    transaction.commit().await?;
    Ok(())
}

/// Emit the `pgmg.apply_initiated` NOTIFY announcing that an apply with pending
/// changes is about to execute, with the plan's severity rollup. Best-effort:
/// failures are logged but never abort the apply.
async fn emit_apply_initiated<C: GenericClient>(client: &C, plan_result: &PlanResult) {
    if plan_result.changes.is_empty() {
        return;
    }
    let notification = ApplyInitiatedNotification {
        severity: plan_result.severity,
        severity_counts: plan_result.severity_counts,
        changes: plan_result.changes.len(),
    };
    if let Err(e) = emit_apply_initiated_notification(client, &notification).await {
        warn!(error = %e, "Failed to emit pgmg.apply_initiated NOTIFY event");
    }
}

/// Emit the `pgmg.apply_failed` NOTIFY reporting that the apply announced on
/// `pgmg.apply_initiated` failed before committing. Must run on the plain
/// client after any rollback — a NOTIFY inside the failed transaction would be
/// discarded. Best-effort: failures are logged but never mask the apply error.
async fn emit_apply_failed<C: GenericClient>(
    client: &C,
    plan_result: &PlanResult,
    apply_result: &ApplyResult,
    error: &Box<dyn std::error::Error + Send + Sync>,
) {
    // Prefer the detailed per-operation errors recorded during the run over
    // the generic "Apply operation failed" the error itself carries.
    let detail = if apply_result.errors.is_empty() {
        error.to_string()
    } else {
        apply_result.errors.join("; ")
    };
    // Keep well under the 8000-byte NOTIFY payload cap.
    let truncated: String = detail.chars().take(1000).collect();

    let notification = ApplyFailedNotification {
        severity: plan_result.severity,
        severity_counts: plan_result.severity_counts,
        changes: plan_result.changes.len(),
        error: truncated,
    };
    if let Err(e) = emit_apply_failed_notification(client, &notification).await {
        warn!(error = %e, "Failed to emit pgmg.apply_failed NOTIFY event");
    }
}

/// Emit the `pgmg.apply_succeeded` NOTIFY when an apply run actually changed the
/// schema, so listening clients can reset their statement caches. Fires in all
/// environments (not gated by development mode). Best-effort: failures are logged
/// but never abort the apply.
async fn emit_apply_succeeded_if_changed<C: GenericClient>(
    client: &C,
    apply_result: &ApplyResult,
    plan_result: &PlanResult,
) {
    let notification = ApplySucceededNotification {
        severity: plan_result.severity,
        severity_counts: plan_result.severity_counts,
        migrations_applied: apply_result.migrations_applied.len(),
        objects_created: apply_result.objects_created.len(),
        objects_updated: apply_result.objects_updated.len(),
        objects_deleted: apply_result.objects_deleted.len(),
    };

    // Nothing changed — don't ask clients to invalidate caches needlessly.
    if notification.is_empty() {
        return;
    }

    if let Err(e) = emit_apply_succeeded_notification(client, &notification).await {
        warn!(error = %e, "Failed to emit pgmg.apply_succeeded NOTIFY event");
    }
}

/// SQL-language routines the apply left in place although something they
/// reach at run time was changed: the ones the plan marked for re-checking
/// (they read a table a migration altered, dropped or renamed), and the ones
/// that query a relation or call a function this apply created or recreated.
fn routines_to_revalidate<'a>(
    plan_result: &'a PlanResult,
    modified_objects: &[&SqlObject],
) -> Vec<&'a SqlObject> {
    let modified: HashSet<ObjectRef> = modified_objects.iter().map(|object| ObjectRef::from(*object)).collect();
    let mut seen: HashSet<ObjectRef> = HashSet::new();
    let mut routines: Vec<&SqlObject> = Vec::new();

    let mut consider = |object: &'a SqlObject| {
        let object_ref = ObjectRef::from(object);
        if matches!(object.object_type, ObjectType::Function | ObjectType::Procedure)
            && !modified.contains(&object_ref)
            && seen.insert(object_ref)
            && crate::sql::is_sql_language_routine(&object.ddl_statement)
        {
            routines.push(object);
        }
    };

    for object in &plan_result.recheck_objects {
        consider(object);
    }
    if let Some(graph) = &plan_result.dependency_graph {
        for dependent in modified.iter().flat_map(|object| graph.soft_dependents_of(object)) {
            if let Some(object) = plan_result.file_objects.iter().find(|object| ObjectRef::from(*object) == dependent) {
                consider(object);
            }
        }
    }

    // Hash iteration order must not decide which broken routine is reported.
    routines.sort_by_key(|object| format_object_name(object));
    routines
}

// Helper function to execute all changes using GenericClient (works with both Transaction and Client)
async fn execute_all_changes<C: GenericClient>(
    client: &C,
    apply_result: &mut ApplyResult,
    plan_result: &PlanResult,
    migrations_dir: &Option<PathBuf>,
    _code_dir: &Option<PathBuf>,
    config: &PgmgConfig,
    test_mode: bool,
    pre_committed_enum_stmts: &HashSet<String>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // Step 2.5: Pre-drop managed objects if there are migrations
    // This unblocks migrations that would otherwise be blocked by dependent objects
    let mut pre_dropped_objects: HashSet<String> = HashSet::new();

    if !plan_result.changes.is_empty() {
        // Collect all objects that need dropping (both updates and deletes)
        // These must be combined and sorted together by dependency order because
        // dependencies can cross between the two groups
        // Updates applied in place (CREATE OR REPLACE) are not dropped at all.
        let all_to_drop: Vec<&ChangeOperation> = plan_result.changes.iter()
            .filter(|change| matches!(change,
                ChangeOperation::UpdateObject { in_place: false, .. } | ChangeOperation::DeleteObject { .. }
            ))
            .collect();

        if !all_to_drop.is_empty() {
            if !test_mode {
                info!(count = all_to_drop.len(), "Dropping objects for update/delete");
            }

            // Get dependency order for proper dropping
            let deletion_order = plan_result.dependency_graph.as_ref()
                .and_then(|g| g.deletion_order().ok());

            // Sort ALL objects together by deletion order (dependents first, then dependencies)
            // This ensures correct ordering regardless of whether objects are being deleted or updated
            let ordered_drops = order_changes_by_deletion(&all_to_drop, &deletion_order);

            for change in ordered_drops {
                match change {
                    ChangeOperation::UpdateObject { object, .. } => {
                        // Pre-drop for update (will be recreated after migrations)
                        match apply_drop_for_update(client, object).await {
                            Ok(_) => {
                                pre_dropped_objects.insert(format!("{:?}:{}",
                                    object.object_type,
                                    state_object_name(&object.object_type, &object.qualified_name, object.trigger_table.as_ref())
                                ));

                                if !test_mode {
                                    info!(
                                        object_type = %format!("{:?}", object.object_type).to_lowercase(),
                                        object_name = %format_object_name(object),
                                        "Pre-dropped object (will be recreated after migration)"
                                    );
                                }
                            }
                            Err(e) => {
                                let error_msg = format_db_error_details(&e);
                                apply_result.errors.push(format!("Failed to pre-drop {} for update: {}", format_object_name(object), error_msg));
                                if !test_mode {
                                    error!(
                                        object_name = %format_object_name(object),
                                        error = %error_msg,
                                        "Failed to pre-drop object"
                                    );
                                }
                                return Err(ApplyFailure::new("Pre-drop failed", sqlstate_of(&*e)).into());
                            }
                        }
                    }
                    ChangeOperation::DeleteObject { object_type, object_name, .. } => {
                        // Permanent deletion
                        match apply_delete_object(client, object_type, object_name).await {
                            Ok(_) => {
                                pre_dropped_objects.insert(format!("{:?}:{}", object_type, object_name));
                                apply_result.objects_deleted.push(object_name.clone());

                                if !test_mode {
                                    info!(
                                        object_type = %format!("{:?}", object_type).to_lowercase(),
                                        object_name = %object_name,
                                        "Deleted object"
                                    );
                                }
                            }
                            Err(e) => {
                                let error_msg = format_db_error_details(&e);
                                apply_result.errors.push(format!("Failed to delete {}: {}", object_name, error_msg));
                                if !test_mode {
                                    error!(
                                        object_name = %object_name,
                                        error = %error_msg,
                                        "Failed to delete object"
                                    );
                                }
                                return Err(ApplyFailure::new("Pre-drop failed", sqlstate_of(&*e)).into());
                            }
                        }
                    }
                    _ => {} // Skip other change types (creates, migrations)
                }
            }

            if !test_mode {
                debug!("Pre-drop phase completed");
            }
        }
    }

    // SQLSTATE of the statement that fails the apply, where the failure is
    // recorded in one place and returned from another.
    let mut failed_sqlstate: Option<SqlState> = None;

    // Step 3: Apply migrations first (they need to be applied in order)
    if !plan_result.new_migrations.is_empty() {
        if !test_mode {
            info!(count = plan_result.new_migrations.len(), "Applying new migrations");
        }
        
        if let Some(ref migrations_dir) = migrations_dir {
            for migration_name in &plan_result.new_migrations {
                match apply_migration(client, migrations_dir, migration_name, skipped_extensions(config, test_mode), pre_committed_enum_stmts).await {
                    Ok(_) => {
                        apply_result.migrations_applied.push(migration_name.clone());
                        if !test_mode {
                            info!(migration = %migration_name, "Applied migration");
                        }
                    }
                    Err(e) => {
                        // The error from apply_migration already contains detailed formatting
                        failed_sqlstate = sqlstate_of(&*e);
                        apply_result.errors.push(e.to_string());
                        error!(migration = %migration_name, error = %e, "Failed migration");
                        break; // Stop processing migrations on first error
                    }
                }
            }
        }
    }

    // Check for migration errors before proceeding to object changes
    if !apply_result.errors.is_empty() {
        error!(error_count = apply_result.errors.len(), "Failed due to migration errors");
        for err in &apply_result.errors {
            error!(error = %err, "Migration error");
        }
        return Err(ApplyFailure::new("Migration failed", failed_sqlstate).into());
    }

    // Track modified objects for plpgsql_check
    let mut modified_objects: Vec<&SqlObject> = Vec::new();
    
    // Step 4: Apply object changes based on dependency order
    if !plan_result.changes.is_empty() {
        if !test_mode {
            info!(count = plan_result.changes.len(), "Applying object changes");
        }
        
        // Separate the changes into phases
        let (_migrations, non_migrations): (Vec<_>, Vec<_>) = plan_result.changes.iter()
            .partition(|change| matches!(change, ChangeOperation::ApplyMigration { .. }));
        
        let (creates, non_creates): (Vec<_>, Vec<_>) = non_migrations.into_iter()
            .partition(|change| matches!(change, ChangeOperation::CreateObject { .. }));
        
        let (updates, _deletes): (Vec<_>, Vec<_>) = non_creates.into_iter()
            .partition(|change| matches!(change, ChangeOperation::UpdateObject { .. }));

        // Get creation order if available (deletion order is handled in the unified drop phase above)
        let creation_order = if let Some(ref dependency_graph) = plan_result.dependency_graph {
            match dependency_graph.creation_order() {
                Ok(create_ord) => Some(create_ord),
                _ => {
                    warn!("Could not determine dependency order. Applying changes in original order.");
                    None
                }
            }
        } else {
            None
        };

        // Track if transaction has been aborted
        let mut transaction_aborted = false;

        // Phase 2: Create new objects and recreate updated objects (in dependency order)
        if !transaction_aborted && (creates.len() + updates.len() > 0) {
            if !test_mode {
                debug!("Phase 2: Creating objects");
            }
            
            // Combine creates and updates (which need recreation)
            // (object, is an update, is replaced in place)
            let mut all_creates: Vec<(&SqlObject, bool, bool)> = Vec::new();
            
            // Add regular creates
            for change in &creates {
                if let ChangeOperation::CreateObject { object, .. } = change {
                    all_creates.push((object, false, false));
                }
            }
            
            // Add updates (which need recreation)
            for change in &updates {
                if let ChangeOperation::UpdateObject { object, in_place, .. } = change {
                    all_creates.push((object, true, *in_place));
                }
            }
            
            // Sort by creation order if available
            if let Some(ref create_order) = creation_order {
                all_creates.sort_by_key(|(obj, _, _)| {
                    create_order.iter().position(|ref_|
                        ref_.object_type == obj.object_type &&
                        ref_.qualified_name == obj.qualified_name &&
                        ref_.trigger_table == obj.trigger_table
                    ).unwrap_or(usize::MAX)
                });
            }
            
            for (object, is_update, in_place) in all_creates {
                if transaction_aborted { break; }
                
                match apply_create_object(client, object, config, test_mode, in_place).await {
                    Ok(_) => {
                        // Track modified objects for plpgsql_check
                        modified_objects.push(object);

                        if is_update {
                            apply_result.objects_updated.push(format_object_name(object));
                            if !test_mode {
                                info!(
                                    object_type = %format!("{:?}", object.object_type).to_lowercase(),
                                    object_name = %format_object_name(object),
                                    in_place,
                                    "{}", if in_place { "Replaced object in place" } else { "Recreated object (updated)" }
                                );
                            }
                        } else {
                            apply_result.objects_created.push(format_object_name(object));
                            if !test_mode {
                                info!(
                                    object_type = %format!("{:?}", object.object_type).to_lowercase(),
                                    object_name = %format_object_name(object),
                                    "Created object"
                                );
                            }
                        }
                    }
                    Err(e) => {
                        failed_sqlstate = sqlstate_of(&*e);
                        let action = if is_update { "recreate" } else { "create" };

                        // Try to downcast to tokio_postgres::Error for detailed formatting
                        let detailed_error = if let Some(pg_err) = e.downcast_ref::<tokio_postgres::Error>() {
                            format_postgres_error_with_details(
                                &format_object_name(object),
                                object.source_file.as_deref(),
                                object.start_line,
                                &object.ddl_statement,
                                pg_err
                            )
                        } else {
                            format!("Failed to {} {}: {}", action, format_object_name(object), e)
                        };

                        apply_result.errors.push(detailed_error.clone());
                        error!(error = %detailed_error, "Object creation failed");
                        transaction_aborted = true;
                    }
                }
            }
        }
    }

    // Handle SQL errors
    if !apply_result.errors.is_empty() {
        error!(error_count = apply_result.errors.len(), "Failed due to errors");
        for err in &apply_result.errors {
            error!(error = %err, "Apply error");
        }
        return Err(ApplyFailure::new("Apply operation failed", failed_sqlstate).into());
    }
    
    // Step 4.4: Re-validate SQL-language routines that were left in place
    // while something they use at run time changed underneath them. Nothing
    // in the catalog ties such a routine to what its body references, so the
    // change went through; replacing the routine with its own, unchanged
    // definition makes PostgreSQL check the body against the new schema (and
    // keeps its OID and privileges). A body the change broke fails the apply
    // here instead of failing its callers later.
    for object in routines_to_revalidate(plan_result, &modified_objects) {
        let Some(ddl) = crate::sql::with_or_replace(&object.ddl_statement) else { continue };
        if let Err(e) = client.execute(&ddl, &[]).await {
            let detailed_error = format!(
                "{} was left in place, but its body is no longer valid after this change:\n{}",
                format_object_name(object),
                format_postgres_error_with_details(
                    &format_object_name(object),
                    object.source_file.as_deref(),
                    object.start_line,
                    &object.ddl_statement,
                    &e,
                ),
            );
            error!(error = %detailed_error, "Routine validation failed");
            apply_result.errors.push(detailed_error);
            return Err(ApplyFailure::new("Apply operation failed", e.code().cloned()).into());
        }
        debug!(routine = %format_object_name(object), "Re-validated routine left in place");
    }

    // Step 4.5: Run plpgsql_check on modified functions if in development mode
    // IMPORTANT: Run plpgsql_check WITHIN the transaction before committing
    //
    // Functions that read a table a migration changed are checked too, even
    // though they were left in place: their bodies are parsed at run time, so
    // this is where a reference the new column made ambiguous surfaces.
    for object in &plan_result.recheck_objects {
        let already_tracked = modified_objects.iter().any(|modified|
            modified.object_type == object.object_type &&
            modified.qualified_name == object.qualified_name
        );
        if !already_tracked {
            modified_objects.push(object);
        }
    }

    if config.development_mode.unwrap_or(false) && 
       config.check_plpgsql.unwrap_or(false) &&
       !modified_objects.is_empty() {
        
        // Collect all plpgsql_check errors before displaying
        let mut all_plpgsql_errors = Vec::new();
        
        // Check the modified functions themselves using the transaction
        match check_modified_functions(client, &modified_objects).await {
            Ok(mut check_errors) => {
                for error in &check_errors {
                    if let Some(level) = &error.check_result.level {
                        match level.as_str() {
                            "error" => apply_result.plpgsql_errors_found += 1,
                            "warning" => apply_result.plpgsql_warnings_found += 1,
                            _ => {}
                        }
                    }
                }
                all_plpgsql_errors.append(&mut check_errors);
            }
            Err(e) => {
                // Log but don't fail the operation
                warn!(error = %e, "Failed to run plpgsql_check");
            }
        }
        
        // Also check soft dependents if we have a dependency graph
        if let Some(ref dependency_graph) = plan_result.dependency_graph {
            match check_soft_dependent_functions(
                client,
                dependency_graph, 
                &modified_objects,
                &plan_result.file_objects
            ).await {
                Ok(mut check_errors) => {
                    for error in &check_errors {
                        if let Some(level) = &error.check_result.level {
                            match level.as_str() {
                                "error" => apply_result.plpgsql_errors_found += 1,
                                "warning" => apply_result.plpgsql_warnings_found += 1,
                                _ => {}
                            }
                        }
                    }
                    all_plpgsql_errors.append(&mut check_errors);
                }
                Err(e) => {
                    // Log but don't fail the operation
                    warn!(error = %e, "Failed to check dependent functions");
                }
            }
        }
        
        // Display all plpgsql_check errors at once (sorted by severity)
        if !all_plpgsql_errors.is_empty() {
            display_check_errors(&all_plpgsql_errors);
        }
        
        // If there are plpgsql_check errors, fail
        if apply_result.plpgsql_errors_found > 0 {
            error!(
                error_count = apply_result.plpgsql_errors_found,
                "Apply blocked due to PL/pgSQL errors. Fix the errors above and try again."
            );
            return Err("Apply operation blocked due to PL/pgSQL compilation errors".into());
        }
    }

    Ok(())
}


async fn apply_migration<C: GenericClient>(
    client: &C,
    migrations_dir: &PathBuf,
    migration_name: &str,
    skip_extensions: &[String],
    pre_committed_enum_stmts: &HashSet<String>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let migration_path = migrations_dir.join(format!("{}.sql", migration_name));
    let migration_content = std::fs::read_to_string(&migration_path)?;
    
    // Split migration into statements and execute each one
    let statements = split_sql_file(&migration_content)?;
    
    // Check if we're on AWS RDS once at the beginning
    let is_rds = is_aws_rds(client).await;
    if is_rds {
        info!("Detected AWS RDS environment - will skip plpgsql_check related statements");
    }
    
    for (idx, statement) in statements.iter().enumerate() {
        if !statement.sql.trim().is_empty() {
            if names_skipped_extension(&statement.sql, skip_extensions) {
                debug!("Skipping extension statement in a template: {}", statement.sql.lines().next().unwrap_or(""));
                continue;
            }
            
            // Skip plpgsql_check related statements on RDS
            if is_rds && should_skip_plpgsql_check_on_rds(&statement.sql) {
                debug!("Skipping plpgsql_check statement on RDS: {}", statement.sql.lines().next().unwrap_or(""));
                warn!("Skipping plpgsql_check statement (not available on AWS RDS)");
                continue;
            }

            // Skip ALTER TYPE ADD VALUE statements that were pre-committed
            if !pre_committed_enum_stmts.is_empty() {
                if let Ok(parsed) = pg_query::parse(&statement.sql) {
                    let is_pre_committed = parsed.protobuf.stmts.iter().any(|s| {
                        if let Some(node) = &s.stmt {
                            if let Some(pg_query::NodeEnum::AlterEnumStmt(alter_enum)) = &node.node {
                                if let Ok(deparsed) = pg_query::NodeEnum::AlterEnumStmt(alter_enum.clone()).deparse() {
                                    return pre_committed_enum_stmts.contains(&deparsed);
                                }
                            }
                        }
                        false
                    });
                    if is_pre_committed {
                        debug!(sql = %statement.sql, "Skipping pre-committed enum value statement");
                        continue;
                    }
                }
            }

            match client.execute(&statement.sql, &[]).await {
                Ok(_) => {},
                Err(e) => {
                    // Create a detailed error message with context
                    let detailed_error = format_postgres_error_with_details(
                        &format!("migration {} (statement {})", migration_name, idx + 1),
                        Some(&migration_path),
                        statement.start_line,
                        &statement.sql,
                        &e
                    );
                    return Err(ApplyFailure::new(detailed_error, e.code().cloned()).into());
                }
            }
        }
    }
    
    // Record migration as applied in pgmg_migrations table
    client.execute(
        "INSERT INTO pgmg.pgmg_migrations (name) VALUES ($1) ON CONFLICT (name) DO NOTHING",
        &[&migration_name],
    ).await?;
    
    Ok(())
}

async fn apply_create_object<C: GenericClient>(
    client: &C,
    object: &SqlObject,
    config: &PgmgConfig,
    test_mode: bool,
    in_place: bool,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    if names_skipped_extension(&object.ddl_statement, skipped_extensions(config, test_mode)) {
        debug!("Skipping extension object in a template: {}", object.qualified_name.name);
        return Ok(());
    }

    // CREATE TRIGGER has no OR REPLACE (before PG14) and fails if the trigger
    // already exists — e.g. a live trigger that lost its state row during the
    // legacy trigger-identity upgrade. Drop defensively; recreation is cheap.
    if object.object_type == ObjectType::Trigger {
        if let Some(table) = &object.trigger_table {
            let drop_statement = format!(
                "DROP TRIGGER IF EXISTS {} ON {}",
                quote_qualified_identifier(object.qualified_name.schema.as_deref(), &object.qualified_name.name),
                quote_qualified_identifier(table.schema.as_deref(), &table.name)
            );
            client.execute(&drop_statement, &[]).await?;
        }
    }

    // Execute the DDL statement. An in-place update was not dropped
    // beforehand, so it has to replace the existing definition.
    if in_place {
        let ddl = crate::sql::with_or_replace(&object.ddl_statement).ok_or_else(|| format!(
            "{} cannot be replaced in place: not a function or procedure definition",
            format_object_name(object)
        ))?;
        client.execute(&ddl, &[]).await?;
    } else {
        client.execute(&object.ddl_statement, &[]).await?;
    }

    // Update state tracking with object hash
    let ddl_hash = calculate_ddl_hash(&object.ddl_statement);
    update_object_hash(client, &object.object_type, &object.qualified_name, object.trigger_table.as_ref(), &ddl_hash).await?;

    // Store object dependencies
    store_object_dependencies(client, &object.object_type, &object.qualified_name, object.trigger_table.as_ref(), &object.dependencies).await?;
    
    // Emit NOTIFY event if in development mode
    if config.development_mode.unwrap_or(false) && config.emit_notify_events.unwrap_or(false) {
        let mut notification = ObjectLoadedNotification::from_sql_object(object);

        // Try to get the OID of the created object
        if let Ok(oid) = get_object_oid(client, &object.object_type, &object.qualified_name).await {
            notification.oid = Some(oid);
        }

        if let Err(e) = emit_object_loaded_notification(client, &notification).await {
            // Log the error but don't fail the operation
            warn!(error = %e, "Failed to emit NOTIFY event");
        }
    }
    
    Ok(())
}

async fn apply_drop_for_update<C: GenericClient>(
    client: &C,
    object: &SqlObject,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // Handle special cases for object types that can't be dropped normally
    if object.object_type == ObjectType::Comment {
        // Comments can't be dropped, only set to NULL
        let comment_null_statement = generate_comment_null_statement_from_object(object)?;
        client.execute(&comment_null_statement, &[]).await?;
        return Ok(());
    }

    // Cron jobs are not dropped before recreation. cron.schedule(name, ...) has
    // upserted on the job name since pg_cron 1.3, so re-running the file's
    // statement updates the existing row in place. That keeps the jobid (and
    // its cron.job_run_details history), avoids pg_cron cancelling a run that
    // is in flight when the launcher reloads, and halves the writes to
    // cron.job inside the apply transaction.
    if object.object_type == ObjectType::CronJob {
        debug!("Skipping pre-drop of cron job {} (cron.schedule upserts by name)", object.qualified_name.name);
        return Ok(());
    }

    // Just drop the object - creation will happen in a separate phase
    let drop_statement = match object.object_type {
        ObjectType::Operator => {
            // DROP OPERATOR requires the argument types; look up the live
            // signature(s) from pg_operator like the delete path does.
            let existing_signatures = get_existing_function_signatures(client, &object.object_type, &object.qualified_name).await?;
            for signature in existing_signatures {
                let drop_statement = format!("DROP OPERATOR IF EXISTS {}", signature);
                client.execute(&drop_statement, &[]).await?;
            }
            return Ok(());
        }
        ObjectType::Trigger => {
            // The table is part of the trigger's identity; re-parse the DDL only
            // if it's somehow missing (e.g. objects built outside the parser)
            let table_name = match &object.trigger_table {
                Some(table) => table.clone(),
                None => extract_trigger_table(&object.ddl_statement)
                    .map_err(|e| format!("Could not extract table name from trigger DDL: {}", e))?,
            };
            let trigger_name = quote_qualified_identifier(
                object.qualified_name.schema.as_deref(),
                &object.qualified_name.name
            );
            let table_full_name = quote_qualified_identifier(
                table_name.schema.as_deref(),
                &table_name.name
            );
            format!("DROP TRIGGER IF EXISTS {} ON {}", trigger_name, table_full_name)
        }
        ObjectType::Function | ObjectType::Procedure | ObjectType::Aggregate => {
            // For functions, procedures, and aggregates, we need to drop all existing overloads
            let existing_signatures = get_existing_function_signatures(client, &object.object_type, &object.qualified_name).await?;
            
            if existing_signatures.is_empty() {
                // No existing function found, nothing to drop
                return Ok(());
            }
            
            let object_type_str = match object.object_type {
                ObjectType::Function => "FUNCTION",
                ObjectType::Procedure => "PROCEDURE",
                ObjectType::Aggregate => "AGGREGATE",
                _ => unreachable!(),
            };
            
            // Drop all existing overloads
            for signature in existing_signatures {
                let drop_statement = format!("DROP {} IF EXISTS {}", object_type_str, signature);
                client.execute(&drop_statement, &[]).await?;
            }
            
            return Ok(());
        }
        _ => generate_drop_statement(&object.object_type, &object.qualified_name)
    };
    client.execute(&drop_statement, &[]).await?;
    Ok(())
}

async fn apply_delete_object<C: GenericClient>(
    client: &C,
    object_type: &ObjectType,
    object_name: &str,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // Parse the state name ("name:table" for triggers)
    let (qualified_name, trigger_table) = parse_state_object_name(object_type, object_name);

    // Handle comment deletion specially - comments can't be dropped, only set to NULL
    if object_type == &ObjectType::Comment {
        let comment_null_statement = generate_comment_null_statement(object_name)?;
        
        // Create a savepoint before attempting the comment deletion
        client.execute("SAVEPOINT comment_deletion", &[]).await?;
        
        // Try to execute the comment deletion
        match client.execute(&comment_null_statement, &[]).await {
            Ok(_) => {
                // Comment successfully deleted, release the savepoint
                client.execute("RELEASE SAVEPOINT comment_deletion", &[]).await?;
            }
            Err(_) => {
                // Any error in comment deletion - just rollback the savepoint
                // The comment is either already gone or can't be deleted
                client.execute("ROLLBACK TO SAVEPOINT comment_deletion", &[]).await?;
            }
        }
        
        // Always remove from state tracking, regardless of whether the SQL succeeded
        // This ensures we don't try to delete non-existent comments repeatedly
        remove_object_from_state(client, object_type, &qualified_name, trigger_table.as_ref()).await?;
        return Ok(());
    } else if matches!(object_type, ObjectType::Function | ObjectType::Procedure | ObjectType::Aggregate | ObjectType::Operator) {
        // For functions, procedures, aggregates, and operators, drop all existing overloads
        let existing_signatures = get_existing_function_signatures(client, object_type, &qualified_name).await?;
        
        if !existing_signatures.is_empty() {
            let object_type_str = match object_type {
                ObjectType::Function => "FUNCTION",
                ObjectType::Procedure => "PROCEDURE",
                ObjectType::Aggregate => "AGGREGATE",
                ObjectType::Operator => "OPERATOR",
                _ => unreachable!(),
            };
            
            // Drop all existing overloads
            for signature in existing_signatures {
                let drop_statement = format!("DROP {} IF EXISTS {}", object_type_str, signature);
                match client.execute(&drop_statement, &[]).await {
                    Ok(_) => {},
                    Err(e) => {
                        // Check if this is a dependency error
                        let error_msg = e.to_string();
                        if error_msg.contains("because other objects depend on it") {
                            return Err(format!(
                                "Cannot drop {} {} because other objects depend on it. This usually means there are triggers, views, or other functions that reference this {}. You may need to drop those dependent objects first or review your migration strategy.",
                                object_type_str.to_lowercase(),
                                signature,
                                object_type_str.to_lowercase()
                            ).into());
                        } else {
                            // Re-throw the original error
                            return Err(e.into());
                        }
                    }
                }
            }
        }
    } else if object_type == &ObjectType::Trigger {
        // The table is part of the trigger's state identity ("name:table").
        // Fall back to the recorded relation dependency only for legacy-format
        // rows that predate the table-in-identity keys.
        let table = match &trigger_table {
            Some(table) => table.clone(),
            None => {
                let stored = get_trigger_table_from_dependencies(client, &qualified_name).await?;
                crate::sql::QualifiedIdent::from_qualified_name(&stored)
            }
        };

        let trigger_name = quote_qualified_identifier(
            qualified_name.schema.as_deref(),
            &qualified_name.name
        );
        let quoted_table = quote_qualified_identifier(table.schema.as_deref(), &table.name);

        let drop_statement = format!("DROP TRIGGER IF EXISTS {} ON {}", trigger_name, quoted_table);
        client.execute(&drop_statement, &[]).await?;
    } else if object_type == &ObjectType::CronJob {
        // cron.unschedule(name) has no IF EXISTS: it errors when no row matches
        // the name for the current user (already unscheduled by hand, or scheduled
        // under another role). Either way there is nothing pgmg can drop, so treat
        // it like a comment: tolerate the failure and forget the object.
        let drop_statement = generate_drop_statement(object_type, &qualified_name);
        client.execute("SAVEPOINT cron_unschedule", &[]).await?;
        match client.execute(&drop_statement, &[]).await {
            Ok(_) => {
                client.execute("RELEASE SAVEPOINT cron_unschedule", &[]).await?;
            }
            Err(e) => {
                client.execute("ROLLBACK TO SAVEPOINT cron_unschedule", &[]).await?;
                warn!(
                    job = %qualified_name.name,
                    error = %e,
                    "cron.unschedule failed; removing the job from pgmg state anyway"
                );
            }
        }
    } else {
        // Drop the object
        let drop_statement = generate_drop_statement(object_type, &qualified_name);
        client.execute(&drop_statement, &[]).await?;
    }
    
    // Remove from state tracking
    remove_object_from_state(client, object_type, &qualified_name, trigger_table.as_ref()).await?;

    Ok(())
}


fn generate_comment_null_statement_from_object(object: &SqlObject) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    let comment_identifier = &object.qualified_name.name;
    
    // Parse comment identifiers like:
    // "table:users" -> "COMMENT ON TABLE users IS NULL"
    // "column:users.email" -> "COMMENT ON COLUMN users.email IS NULL"  
    // "function:api.get_user" -> "COMMENT ON FUNCTION api.get_user IS NULL"
    // "trigger:my_trigger:my_table" -> "COMMENT ON TRIGGER my_trigger ON my_table IS NULL"
    // "aggregate:my_aggregate" -> "COMMENT ON AGGREGATE my_aggregate IS NULL"
    
    let parts: Vec<&str> = comment_identifier.split(':').collect();
    
    match parts.as_slice() {
        ["table", name] => Ok(format!("COMMENT ON TABLE {} IS NULL", name)),
        ["view", name] => Ok(format!("COMMENT ON VIEW {} IS NULL", name)),
        ["materialized_view", name] => Ok(format!("COMMENT ON MATERIALIZED VIEW {} IS NULL", name)),
        ["function", name] => {
            // Since pgmg prevents function overloading, we can use the name without parentheses
            // Remove any trailing () if present in the identifier
            let func_name = name.trim_end_matches("()");
            Ok(format!("COMMENT ON FUNCTION {} IS NULL", func_name))
        }
        ["type", name] => Ok(format!("COMMENT ON TYPE {} IS NULL", name)),
        ["domain", name] => Ok(format!("COMMENT ON DOMAIN {} IS NULL", name)),
        ["column", name] => Ok(format!("COMMENT ON COLUMN {} IS NULL", name)),
        ["trigger", trigger_name, table_name] => {
            Ok(format!("COMMENT ON TRIGGER {} ON {} IS NULL", trigger_name, table_name))
        }
        ["aggregate", name] => {
            // Since pgmg prevents aggregate overloading, we can use the name without parentheses
            let agg_name = name.trim_end_matches("()");
            Ok(format!("COMMENT ON AGGREGATE {} IS NULL", agg_name))
        }
        ["procedure", name] => {
            // Since pgmg prevents procedure overloading, we can use the name without parentheses
            let proc_name = name.trim_end_matches("()");
            Ok(format!("COMMENT ON PROCEDURE {} IS NULL", proc_name))
        }
        ["operator", name] => {
            // Operators need their full signature, which should be stored in the comment identifier
            // Format: operator:name(lefttype,righttype)
            Ok(format!("COMMENT ON OPERATOR {} IS NULL", name))
        }
        _ => Err(format!("Unknown comment identifier format: {}", comment_identifier).into()),
    }
}

fn generate_comment_null_statement(comment_identifier: &str) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    // Parse comment identifiers like:
    // "table:users" -> "COMMENT ON TABLE users IS NULL"
    // "column:users.email" -> "COMMENT ON COLUMN users.email IS NULL"  
    // "function:api.get_user" -> "COMMENT ON FUNCTION api.get_user IS NULL"
    // "trigger:my_trigger:my_table" -> "COMMENT ON TRIGGER my_trigger ON my_table IS NULL"
    // "aggregate:my_aggregate" -> "COMMENT ON AGGREGATE my_aggregate IS NULL"
    
    let parts: Vec<&str> = comment_identifier.split(':').collect();
    
    match parts.as_slice() {
        ["table", name] => Ok(format!("COMMENT ON TABLE {} IS NULL", name)),
        ["view", name] => Ok(format!("COMMENT ON VIEW {} IS NULL", name)),
        ["materialized_view", name] => Ok(format!("COMMENT ON MATERIALIZED VIEW {} IS NULL", name)),
        ["function", name] => {
            // Since pgmg prevents function overloading, we can use the name without parentheses
            let func_name = name.trim_end_matches("()");
            Ok(format!("COMMENT ON FUNCTION {} IS NULL", func_name))
        }
        ["type", name] => Ok(format!("COMMENT ON TYPE {} IS NULL", name)),
        ["domain", name] => Ok(format!("COMMENT ON DOMAIN {} IS NULL", name)),
        ["column", name] => Ok(format!("COMMENT ON COLUMN {} IS NULL", name)),
        ["trigger", trigger_name, table_name] => {
            Ok(format!("COMMENT ON TRIGGER {} ON {} IS NULL", trigger_name, table_name))
        }
        ["aggregate", name] => {
            // Since pgmg prevents aggregate overloading, we can use the name without parentheses
            let agg_name = name.trim_end_matches("()");
            Ok(format!("COMMENT ON AGGREGATE {} IS NULL", agg_name))
        }
        ["procedure", name] => {
            // Since pgmg prevents procedure overloading, we can use the name without parentheses
            let proc_name = name.trim_end_matches("()");
            Ok(format!("COMMENT ON PROCEDURE {} IS NULL", proc_name))
        }
        ["operator", name] => {
            // Operators need their full signature, which should be stored in the comment identifier
            // Format: operator:name(lefttype,righttype)
            Ok(format!("COMMENT ON OPERATOR {} IS NULL", name))
        }
        _ => Err(format!("Unknown comment identifier format: {}", comment_identifier).into()),
    }
}

fn generate_drop_statement(object_type: &ObjectType, qualified_name: &crate::sql::QualifiedIdent) -> String {
    let object_type_str = match object_type {
        ObjectType::Table => "TABLE",
        ObjectType::View => "VIEW",
        ObjectType::MaterializedView => "MATERIALIZED VIEW",
        ObjectType::Function => "FUNCTION",
        ObjectType::Procedure => "PROCEDURE",
        ObjectType::Type => "TYPE",
        ObjectType::Domain => "DOMAIN",
        ObjectType::Index => "INDEX",
        ObjectType::Trigger => "TRIGGER",
        ObjectType::Comment => "COMMENT",
        ObjectType::CronJob => "CRON_JOB",  // Will be handled specially
        ObjectType::Aggregate => "AGGREGATE",
        ObjectType::Operator => "OPERATOR",
    };
    
    let full_name = match &qualified_name.schema {
        Some(schema) => format!("{}.{}", schema, qualified_name.name),
        None => qualified_name.name.clone(),
    };
    
    // Note: Triggers are not handled here because DROP TRIGGER requires the table name
    // (e.g., DROP TRIGGER trigger_name ON table_name). Since this function only has
    // access to the object name and type, triggers must be handled specially in the
    // calling code (see apply_drop_for_update and apply_delete_object).
    match object_type {
        ObjectType::Function => {
            // pgmg prevents function overloading, so CASCADE is not needed
            // This ensures safety - unmanaged objects depending on this function will block the drop
            format!("DROP {} IF EXISTS {}", object_type_str, full_name)
        }
        ObjectType::Procedure => {
            // pgmg prevents procedure overloading, so CASCADE is not needed
            // This ensures safety - unmanaged objects depending on this procedure will block the drop
            format!("DROP {} IF EXISTS {}", object_type_str, full_name)
        }
        ObjectType::CronJob => {
            // For cron jobs, we use cron.unschedule
            format!("SELECT cron.unschedule('{}')", qualified_name.name)
        }
        ObjectType::Operator => {
            // Operators need special handling as they require their signature
            // For now, we'll use a simplified approach
            // TODO: Store and retrieve operator signatures properly
            format!("DROP {} IF EXISTS {}", object_type_str, full_name)
        }
        _ => {
            format!("DROP {} IF EXISTS {}", object_type_str, full_name)
        }
    }
}

fn object_type_str(object_type: &ObjectType) -> &'static str {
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

async fn update_object_hash<C: GenericClient>(
    client: &C,
    object_type: &ObjectType,
    object_name: &crate::sql::QualifiedIdent,
    trigger_table: Option<&crate::sql::QualifiedIdent>,
    ddl_hash: &str,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let object_type_str = object_type_str(object_type);
    let qualified_name = state_object_name(object_type, object_name, trigger_table);

    client.execute(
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

async fn store_object_dependencies<C: GenericClient>(
    client: &C,
    object_type: &ObjectType,
    object_name: &crate::sql::QualifiedIdent,
    trigger_table: Option<&crate::sql::QualifiedIdent>,
    dependencies: &crate::sql::Dependencies,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let object_type_str = object_type_str(object_type);
    let qualified_name = state_object_name(object_type, object_name, trigger_table);

    // First, remove existing dependencies for this object
    client.execute(
        "DELETE FROM pgmg.pgmg_dependencies WHERE dependent_type = $1 AND dependent_name = $2",
        &[&object_type_str, &qualified_name],
    ).await?;
    
    // Store relation dependencies
    for dep in &dependencies.relations {
        let dep_qualified = match &dep.schema {
            Some(schema) => format!("{}.{}", schema, dep.name),
            None => dep.name.clone(),
        };
        // Relations could be tables, views, or materialized views - we store as generic "relation"
        client.execute(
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
        let dep_qualified = match &dep.schema {
            Some(schema) => format!("{}.{}", schema, dep.name),
            None => dep.name.clone(),
        };
        // Determine dependency kind based on dependent object type
        let dep_kind = match object_type {
            ObjectType::Function | ObjectType::Procedure => "soft",
            _ => "hard",
        };
        client.execute(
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
        let dep_qualified = match &dep.schema {
            Some(schema) => format!("{}.{}", schema, dep.name),
            None => dep.name.clone(),
        };
        client.execute(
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

async fn remove_object_from_state<C: GenericClient>(
    client: &C,
    object_type: &ObjectType,
    object_name: &crate::sql::QualifiedIdent,
    trigger_table: Option<&crate::sql::QualifiedIdent>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let object_type_str = object_type_str(object_type);
    let qualified_name = state_object_name(object_type, object_name, trigger_table);

    client.execute(
        "DELETE FROM pgmg.pgmg_state WHERE object_type = $1 AND object_name = $2",
        &[&object_type_str, &qualified_name],
    ).await?;
    
    // Also remove dependencies
    client.execute(
        "DELETE FROM pgmg.pgmg_dependencies WHERE dependent_type = $1 AND dependent_name = $2",
        &[&object_type_str, &qualified_name],
    ).await?;
    
    client.execute(
        "DELETE FROM pgmg.pgmg_dependencies WHERE dependency_type = $1 AND dependency_name = $2",
        &[&object_type_str, &qualified_name],
    ).await?;
    
    // Also remove any comments that reference this object
    match object_type {
        ObjectType::Table | ObjectType::View | ObjectType::MaterializedView | ObjectType::Type => {
            // Remove column comments for this object
            let column_comment_pattern = format!("column:{}.", qualified_name);
            client.execute(
                "DELETE FROM pgmg.pgmg_state WHERE object_type = 'comment' AND object_name LIKE $1",
                &[&format!("{}%", column_comment_pattern)],
            ).await?;
            
            // Remove the object's own comment
            let object_comment = format!("{}:{}", object_type_str, qualified_name);
            client.execute(
                "DELETE FROM pgmg.pgmg_state WHERE object_type = 'comment' AND object_name = $1",
                &[&object_comment],
            ).await?;
        }
        ObjectType::Function | ObjectType::Procedure | ObjectType::Operator => {
            // Remove function/procedure/operator comments
            let object_comment = format!("{}:{}", object_type_str, qualified_name);
            client.execute(
                "DELETE FROM pgmg.pgmg_state WHERE object_type = 'comment' AND object_name = $1",
                &[&object_comment],
            ).await?;
        }
        ObjectType::Trigger => {
            // Trigger comments are keyed "trigger:<name>:<table>". Match the
            // exact table (tolerating a public./bare qualification mismatch) so
            // we don't wipe comments of same-named triggers on other tables.
            // Only legacy rows with no recorded table fall back to the broad
            // name-prefix match.
            let trigger_name = crate::sql::format_qualified_name(object_name);
            match trigger_table {
                Some(table) => {
                    let table_str = crate::sql::format_qualified_name(table);
                    let mut variants = vec![format!("trigger:{}:{}", trigger_name, table_str)];
                    if let Some(stripped) = table_str.strip_prefix("public.") {
                        variants.push(format!("trigger:{}:{}", trigger_name, stripped));
                    } else if !table_str.contains('.') {
                        variants.push(format!("trigger:{}:public.{}", trigger_name, table_str));
                    }
                    client.execute(
                        "DELETE FROM pgmg.pgmg_state WHERE object_type = 'comment' AND object_name = ANY($1)",
                        &[&variants],
                    ).await?;
                }
                None => {
                    let pattern = format!("trigger:{}:%", trigger_name);
                    client.execute(
                        "DELETE FROM pgmg.pgmg_state WHERE object_type = 'comment' AND object_name LIKE $1",
                        &[&pattern],
                    ).await?;
                }
            }
        }
        _ => {
            // For other object types that might have comments
            let object_comment = format!("{}:{}", object_type_str, qualified_name);
            client.execute(
                "DELETE FROM pgmg.pgmg_state WHERE object_type = 'comment' AND object_name = $1",
                &[&object_comment],
            ).await?;
        }
    }

    Ok(())
}

async fn get_object_oid<C: GenericClient>(
    client: &C,
    object_type: &ObjectType,
    qualified_name: &crate::sql::QualifiedIdent,
) -> Result<u32, Box<dyn std::error::Error + Send + Sync>> {
    let (schema_name, object_name) = match &qualified_name.schema {
        Some(s) => (s.as_str(), qualified_name.name.as_str()),
        None => ("public", qualified_name.name.as_str()),
    };
    
    let query = match object_type {
        ObjectType::Table => {
            "SELECT c.oid FROM pg_class c 
             JOIN pg_namespace n ON n.oid = c.relnamespace 
             WHERE n.nspname = $1 AND c.relname = $2 AND c.relkind = 'r'"
        }
        ObjectType::View => {
            "SELECT c.oid FROM pg_class c 
             JOIN pg_namespace n ON n.oid = c.relnamespace 
             WHERE n.nspname = $1 AND c.relname = $2 AND c.relkind = 'v'"
        }
        ObjectType::MaterializedView => {
            "SELECT c.oid FROM pg_class c 
             JOIN pg_namespace n ON n.oid = c.relnamespace 
             WHERE n.nspname = $1 AND c.relname = $2 AND c.relkind = 'm'"
        }
        ObjectType::Function => {
            "SELECT p.oid FROM pg_proc p 
             JOIN pg_namespace n ON n.oid = p.pronamespace 
             WHERE n.nspname = $1 AND p.proname = $2 AND p.prokind = 'f'"
        }
        ObjectType::Procedure => {
            "SELECT p.oid FROM pg_proc p 
             JOIN pg_namespace n ON n.oid = p.pronamespace 
             WHERE n.nspname = $1 AND p.proname = $2 AND p.prokind = 'p'"
        }
        ObjectType::Type => {
            "SELECT t.oid FROM pg_type t 
             JOIN pg_namespace n ON n.oid = t.typnamespace 
             WHERE n.nspname = $1 AND t.typname = $2 
             AND t.typtype IN ('c', 'e')"
        }
        ObjectType::Domain => {
            "SELECT t.oid FROM pg_type t 
             JOIN pg_namespace n ON n.oid = t.typnamespace 
             WHERE n.nspname = $1 AND t.typname = $2 
             AND t.typtype = 'd'"
        }
        ObjectType::Index => {
            "SELECT c.oid FROM pg_class c 
             JOIN pg_namespace n ON n.oid = c.relnamespace 
             WHERE n.nspname = $1 AND c.relname = $2 AND c.relkind = 'i'"
        }
        ObjectType::Trigger => {
            // Triggers don't have their own OID in pg_class, they're in pg_trigger
            // This requires both trigger name and table name, which is complex
            // For now, we'll return an error for triggers
            return Err("Trigger OID lookup not yet implemented".into());
        }
        ObjectType::Comment => {
            // Comments don't have OIDs - they're metadata attached to objects
            return Err("Comment OID lookup not applicable".into());
        }
        ObjectType::CronJob => {
            // Cron jobs are stored in the cron.job table, not in pg_catalog
            return Err("Cron job OID lookup not yet implemented".into());
        }
        ObjectType::Aggregate => {
            "SELECT p.oid FROM pg_proc p 
             JOIN pg_namespace n ON n.oid = p.pronamespace 
             WHERE n.nspname = $1 AND p.proname = $2 AND p.prokind = 'a'"
        }
        ObjectType::Operator => {
            "SELECT o.oid FROM pg_operator o 
             JOIN pg_namespace n ON n.oid = o.oprnamespace 
             WHERE n.nspname = $1 AND o.oprname = $2"
        }
    };
    
    let row = client.query_one(query, &[&schema_name, &object_name]).await?;
    let oid: u32 = row.get(0);
    Ok(oid)
}

/// Print the appropriate success message based on SQL and plpgsql_check results
fn print_apply_success_message(result: &ApplyResult, test_mode: bool) {
    if test_mode {
        return; // Don't print success messages in test mode
    }

    if result.plpgsql_errors_found > 0 {
        error!(
            plpgsql_errors = result.plpgsql_errors_found,
            plpgsql_warnings = result.plpgsql_warnings_found,
            "Changes applied with errors in PL/pgSQL functions"
        );
    } else if result.plpgsql_warnings_found > 0 {
        warn!(
            plpgsql_warnings = result.plpgsql_warnings_found,
            "Changes applied successfully with warnings"
        );
    } else {
        info!("All changes applied successfully");
    }
}

fn format_object_name(object: &SqlObject) -> String {
    match &object.qualified_name.schema {
        Some(schema) => format!("{}.{}", schema, object.qualified_name.name),
        None => object.qualified_name.name.clone(),
    }
}

/// Format a database error with full PostgreSQL details for better debugging.
/// This extracts the error message, detail, hint, and error code from PostgreSQL errors.
fn format_db_error_details(e: &Box<dyn std::error::Error + Send + Sync>) -> String {
    // Try to downcast to tokio_postgres::Error
    if let Some(pg_err) = e.downcast_ref::<tokio_postgres::Error>() {
        if let Some(details) = crate::error::extract_postgres_error_details(pg_err) {
            let mut msg = details.message.clone();
            if let Some(detail) = &details.detail {
                msg.push_str(&format!("\n    Detail: {}", detail));
            }
            if let Some(hint) = &details.hint {
                msg.push_str(&format!("\n    Hint: {}", hint));
            }
            msg.push_str(&format!("\n    Code: {} ({})", details.code, details.severity));
            return msg;
        }
    }
    e.to_string()
}


async fn get_trigger_table_from_dependencies<C: GenericClient>(
    client: &C,
    trigger_name: &crate::sql::QualifiedIdent,
) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    let qualified_trigger_name = match &trigger_name.schema {
        Some(schema) => format!("{}.{}", schema, trigger_name.name),
        None => trigger_name.name.clone(),
    };
    
    // Query the dependencies table to find the table this trigger depends on
    let row = client.query_one(
        r#"
        SELECT dependency_name 
        FROM pgmg.pgmg_dependencies 
        WHERE dependent_type = 'trigger' 
          AND dependent_name = $1 
          AND dependency_type = 'relation'
        LIMIT 1
        "#,
        &[&qualified_trigger_name],
    ).await.map_err(|_| format!("Could not find table dependency for trigger {}", qualified_trigger_name))?;
    
    let table_name: String = row.get(0);
    Ok(table_name)
}

#[cfg(feature = "cli")]
pub fn print_apply_summary(result: &ApplyResult) {
    println!("\n{}", "=== PGMG Apply Summary ===".bold().blue());
    
    if !result.migrations_applied.is_empty() {
        println!("\n{}:", "Migrations Applied".bold().green());
        for migration in &result.migrations_applied {
            println!("  {} {}", "✓".green().bold(), migration.cyan());
        }
    }
    
    if !result.objects_created.is_empty() {
        println!("\n{}:", "Objects Created".bold().green());
        for object in &result.objects_created {
            println!("  {} {}", "+".green().bold(), object.cyan());
        }
    }
    
    if !result.objects_updated.is_empty() {
        println!("\n{}:", "Objects Updated".bold().yellow());
        for object in &result.objects_updated {
            println!("  {} {}", "~".yellow().bold(), object.cyan());
        }
    }
    
    if !result.objects_deleted.is_empty() {
        println!("\n{}:", "Objects Deleted".bold().red());
        for object in &result.objects_deleted {
            println!("  {} {}", "-".red().bold(), object.cyan());
        }
    }
    
    if !result.errors.is_empty() {
        println!("\n{}:", "Errors".bold().red());
        for error in &result.errors {
            println!("  {} {}", "✗".red().bold(), error.red());
        }
    }
    
    let total_changes = result.migrations_applied.len() + 
                       result.objects_created.len() + 
                       result.objects_updated.len() + 
                       result.objects_deleted.len();
    
    if total_changes == 0 && result.errors.is_empty() {
        println!("\n{}", "No changes applied. Database was already up to date.".green());
    } else if result.errors.is_empty() {
        if result.plpgsql_errors_found > 0 {
            println!("\n{} {} {} {} {}", 
                "✓".yellow().bold(), 
                "Applied".yellow().bold(),
                format!("{} changes", total_changes).yellow(),
                "with".yellow().bold(),
                "PL/pgSQL errors".red().bold()
            );
        } else if result.plpgsql_warnings_found > 0 {
            println!("\n{} {} {} {} {}", 
                "✓".yellow().bold(), 
                "Applied".yellow().bold(),
                format!("{} changes", total_changes).yellow(),
                "with".yellow().bold(),
                "PL/pgSQL warnings".yellow().bold()
            );
        } else {
            println!("\n{} {} {}", 
                "✓".green().bold(), 
                "Successfully applied".green().bold(), 
                format!("{} changes", total_changes).yellow()
            );
        }
    } else {
        println!("\n{} {} {}", 
            "✗".red().bold(), 
            "Apply failed with".red().bold(), 
            format!("{} errors", result.errors.len()).yellow()
        );
    }
    
    // Show plpgsql_check summary if there were any issues
    if result.plpgsql_errors_found > 0 || result.plpgsql_warnings_found > 0 {
        println!();
        println!("{}:", "PL/pgSQL Check Results".bold().yellow());
        if result.plpgsql_errors_found > 0 {
            println!("  {} {} errors found", "✗".red(), result.plpgsql_errors_found.to_string().red().bold());
        }
        if result.plpgsql_warnings_found > 0 {
            println!("  {} {} warnings found", "⚠".yellow(), result.plpgsql_warnings_found.to_string().yellow().bold());
        }
    }
}

/// Check if we're running on AWS RDS by looking for the rdsadmin database
async fn is_aws_rds<C: GenericClient>(client: &C) -> bool {
    match client.query_one(
        "SELECT 1 FROM pg_database WHERE datname = 'rdsadmin'",
        &[]
    ).await {
        Ok(_) => true,
        Err(_) => false,
    }
}

/// The extensions whose statements this apply leaves out: those the
/// configuration lists under `[template] skip_extensions`, when building a
/// template database, and none otherwise.
fn skipped_extensions(config: &PgmgConfig, test_mode: bool) -> &[String] {
    match &config.template {
        Some(template) if test_mode => &template.skip_extensions,
        _ => &[],
    }
}

/// Whether a statement creates, or comments on, one of the named extensions.
/// Some extensions cannot be installed in a template (pg_cron only installs in
/// the database `cron.database_name` names), and no prelude can stand in for
/// the `CREATE EXTENSION` itself.
fn names_skipped_extension(sql: &str, skip_extensions: &[String]) -> bool {
    if skip_extensions.is_empty() {
        return false;
    }
    let Ok(parsed) = pg_query::parse(sql) else { return false };
    parsed.protobuf.stmts.iter().any(|statement| {
        let extension = match statement.stmt.as_ref().and_then(|node| node.node.as_ref()) {
            Some(pg_query::NodeEnum::CreateExtensionStmt(create)) => Some(create.extname.as_str()),
            Some(pg_query::NodeEnum::CommentStmt(comment))
                if comment.objtype == pg_query::protobuf::ObjectType::ObjectExtension as i32 =>
            {
                match comment.object.as_ref().and_then(|object| object.node.as_ref()) {
                    Some(pg_query::NodeEnum::String(name)) => Some(name.sval.as_str()),
                    _ => None,
                }
            }
            _ => None,
        };
        extension.is_some_and(|name| skip_extensions.iter().any(|skipped| skipped.eq_ignore_ascii_case(name)))
    })
}

/// Check if a SQL statement is related to plpgsql_check and should be skipped on RDS
fn should_skip_plpgsql_check_on_rds(sql: &str) -> bool {
    let sql_lower = sql.to_lowercase();

    // Skip plpgsql_check extension creation
    if sql_lower.contains("plpgsql_check") {
        return true;
    }

    false
}

/// Helper to order changes by deletion order from dependency graph
fn order_changes_by_deletion<'a>(
    changes: &[&'a ChangeOperation],
    deletion_order: &Option<Vec<ObjectRef>>,
) -> Vec<&'a ChangeOperation> {
    if let Some(del_order) = deletion_order {
        let mut ordered = Vec::new();
        let mut added_indices = std::collections::HashSet::new();

        // Add changes in the order specified by the dependency graph
        for object_ref in del_order {
            for (idx, change) in changes.iter().enumerate() {
                let matches = match change {
                    ChangeOperation::UpdateObject { object, .. } =>
                        object.object_type == object_ref.object_type &&
                        object.qualified_name == object_ref.qualified_name &&
                        object.trigger_table == object_ref.trigger_table,
                    ChangeOperation::DeleteObject { object_type, object_name, .. } => {
                        let (qname, ttable) = parse_state_object_name(object_type, object_name);
                        object_type == &object_ref.object_type &&
                        qname == object_ref.qualified_name &&
                        ttable == object_ref.trigger_table
                    }
                    _ => false,
                };

                if matches && !added_indices.contains(&idx) {
                    ordered.push(*change);
                    added_indices.insert(idx);
                    break;
                }
            }
        }

        // Add any changes not in dependency graph at the end
        for (idx, change) in changes.iter().enumerate() {
            if !added_indices.contains(&idx) {
                ordered.push(*change);
            }
        }

        ordered
    } else {
        // No dependency order available, return as-is
        changes.to_vec()
    }
}

#[cfg(test)]
mod skip_extension_tests {
    use super::names_skipped_extension;

    #[test]
    fn only_statements_about_a_listed_extension_are_skipped() {
        let skip = vec!["pg_cron".to_string()];
        assert!(names_skipped_extension("create extension if not exists pg_cron with schema pg_catalog", &skip));
        assert!(names_skipped_extension("COMMENT ON EXTENSION pg_cron IS 'Job scheduler'", &skip));
        assert!(!names_skipped_extension("create extension if not exists pgcrypto", &skip));
        assert!(!names_skipped_extension("select cron.schedule('job', '* * * * *', 'select 1')", &skip));
        assert!(!names_skipped_extension("comment on function f() is 'installs pg_cron jobs; see create extension'", &skip));
        assert!(!names_skipped_extension("create extension pg_cron", &[]));
    }
}
