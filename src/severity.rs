//! The client-compatibility severity scale and its per-plan tally.
//!
//! These are plain data types with no dependency on the migration engine, so
//! they compile without the `engine` feature: a service that only listens for
//! pgmg's `pgmg.apply_*` notifications can name them without building the SQL
//! parser. The classification logic that produces them lives in
//! `analysis::severity`, behind `engine`.

use serde::{Deserialize, Serialize};

/// Client-compatibility impact of a planned change. Variant order gives the
/// `Ord`: Safe < Transient < Breaking, so a plan's rollup is `max()`.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Severity {
    /// Old clients unaffected.
    #[default]
    Safe,
    /// Old clients briefly error until statement caches flush: the interface
    /// is unchanged but the object's OID churns.
    Transient,
    /// Old clients permanently broken until redeployed.
    Breaking,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SeverityCounts {
    pub safe: usize,
    pub transient: usize,
    pub breaking: usize,
}

impl SeverityCounts {
    pub fn record(&mut self, severity: Severity) {
        match severity {
            Severity::Safe => self.safe += 1,
            Severity::Transient => self.transient += 1,
            Severity::Breaking => self.breaking += 1,
        }
    }
}
