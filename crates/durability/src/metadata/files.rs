//! Names of the metadata files that make up a database's durable state.
//!
//! These names appear in opening, refusal of older formats and accounting. Spelling them as literals in each place let the lists drift
//! apart, so every caller reads them from here.

/// Format marker written when a database is created.
pub const FORMAT: &str = "FORMAT";
/// Current manifest.
pub const MANIFEST: &str = "manifest.json";
/// Checkpointed manifest snapshot.
pub const MANIFEST_SNAPSHOT: &str = "manifest.snapshot.json";
/// Manifest edit journal.
pub const JOURNAL: &str = "manifest.journal";
/// Pending DDL intent log.
pub const INTENT_LOG: &str = "intent_log.json";
