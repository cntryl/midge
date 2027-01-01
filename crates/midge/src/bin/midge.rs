use cntryl_midge::{EngineHealth, MidgeError, Severity, StorageVerificationReport};
use serde::Serialize;
use std::ffi::OsString;
use std::path::{Path, PathBuf};

#[path = "midge/salvage.rs"]
mod salvage;

// The binary owns the process allocator; the library installs none. See
// `docs/operations/performance-tuning.md`.
#[cfg(feature = "alloc-mimalloc")]
#[global_allocator]
static GLOBAL_ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

const EXIT_HEALTHY: i32 = 0;
const EXIT_DEGRADED: i32 = 1;
const EXIT_USAGE: i32 = 2;
const EXIT_STORAGE: i32 = 3;
const EXIT_CORRUPTION: i32 = 4;
const EXIT_INTERNAL: i32 = 5;
const JSON_SCHEMA_VERSION: u32 = 1;
const JSON_VERIFICATION_SCOPE: &str = "local_path";
const USAGE: &str = "usage: midge verify [--json] <db-path>";
const SALVAGE_USAGE: &str = "usage: midge salvage --json [--wal-only] <db-path>";
const HELP: &str = "midge storage diagnostics\n\n\
Usage:\n  midge verify [--json] <db-path>\n  midge salvage --json [--wal-only] <db-path>\n\n\
Verify JSON uses schema_version 1 and verification_scope local_path.\n\
Salvage exports raw local FORMAT 12 WAL and SST records as JSON Lines.\n\
Use --wal-only to skip table export. Visibility is unknown.\n\
Discard any export missing its final summary.\n\n\
Exit codes:\n  0  storage is healthy or export completed without omissions\n  1  storage is degraded, in salvage mode, or write-stalled\n  2  command-line usage error\n  3  storage path is missing or inaccessible\n  4  storage corruption, export omissions or incompatible persisted state\n  5  unexpected internal failure";

fn main() {
    let outcome = run(std::env::args_os().skip(1));
    outcome.render();
    std::process::exit(outcome.exit_code);
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OutputFormat {
    Plain,
    Json,
}

#[derive(Debug)]
enum ParsedCommand {
    Help,
    Salvage { path: PathBuf, wal_only: bool },
    Verify { path: PathBuf, format: OutputFormat },
}

#[derive(Debug)]
struct ParseFailure {
    message: String,
    format: OutputFormat,
}

#[derive(Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum ErrorKind {
    Usage,
    Storage,
    Corruption,
    Internal,
}

#[derive(Debug, Serialize)]
struct ErrorOutput {
    schema_version: u32,
    verification_scope: &'static str,
    status: &'static str,
    error_kind: ErrorKind,
    message: String,
}

#[derive(Debug, Serialize)]
struct JsonReportOutput<'a> {
    schema_version: u32,
    verification_scope: &'static str,
    #[serde(flatten)]
    report: &'a StorageVerificationReport,
}

#[derive(Debug)]
enum OutcomePayload {
    Help,
    Streamed,
    Report(StorageVerificationReport),
    Error(ErrorOutput),
}

#[derive(Debug)]
struct CliOutcome {
    exit_code: i32,
    format: OutputFormat,
    payload: OutcomePayload,
}

impl CliOutcome {
    fn help() -> Self {
        Self {
            exit_code: EXIT_HEALTHY,
            format: OutputFormat::Plain,
            payload: OutcomePayload::Help,
        }
    }

    fn report(report: StorageVerificationReport, format: OutputFormat) -> Self {
        Self {
            exit_code: exit_code_for_health(report.health),
            format,
            payload: OutcomePayload::Report(report),
        }
    }

    fn error(
        exit_code: i32,
        format: OutputFormat,
        error_kind: ErrorKind,
        message: impl Into<String>,
    ) -> Self {
        Self {
            exit_code,
            format,
            payload: OutcomePayload::Error(ErrorOutput {
                schema_version: JSON_SCHEMA_VERSION,
                verification_scope: JSON_VERIFICATION_SCOPE,
                status: "error",
                error_kind,
                message: message.into(),
            }),
        }
    }

    fn render(&self) {
        match (&self.payload, self.format) {
            (OutcomePayload::Help, _) => println!("{HELP}"),
            (OutcomePayload::Streamed, _) => {}
            (OutcomePayload::Report(report), OutputFormat::Json) => {
                let output = JsonReportOutput {
                    schema_version: JSON_SCHEMA_VERSION,
                    verification_scope: JSON_VERIFICATION_SCOPE,
                    report,
                };
                println!(
                    "{}",
                    serde_json::to_string_pretty(&output)
                        .expect("storage verification reports must serialize")
                );
            }
            (OutcomePayload::Report(report), OutputFormat::Plain) => {
                println!(
                    "health={:?} authoritative={} manifest_epoch={} manifest_files_verified={} sst_files_verified={} bytes_verified={} data_blocks_verified={} wal_boundary={:?} wal_recovery_records_replayed={} wal_recovery_bytes_replayed={} intent_entries_loaded={}",
                    report.health,
                    report.authoritative,
                    report.manifest_epoch,
                    report.manifest_files_verified,
                    report.sst_files_verified,
                    report.bytes_verified,
                    report.data_blocks_verified,
                    report.wal_boundary,
                    report.wal_recovery_records_replayed,
                    report.wal_recovery_bytes_replayed,
                    report.intent_entries_loaded
                );
            }
            (OutcomePayload::Error(error), OutputFormat::Json) => {
                println!(
                    "{}",
                    serde_json::to_string_pretty(error)
                        .expect("typed command errors must serialize")
                );
            }
            (OutcomePayload::Error(error), OutputFormat::Plain) => {
                eprintln!("midge: {}", error.message);
            }
        }
    }
}

fn run(args: impl IntoIterator<Item = OsString>) -> CliOutcome {
    let command = match parse_args(args) {
        Ok(command) => command,
        Err(error) => {
            return CliOutcome::error(EXIT_USAGE, error.format, ErrorKind::Usage, error.message);
        }
    };

    match command {
        ParsedCommand::Help => CliOutcome::help(),
        ParsedCommand::Salvage { path, wal_only } => CliOutcome {
            exit_code: salvage::run(&path, wal_only),
            format: OutputFormat::Json,
            payload: OutcomePayload::Streamed,
        },
        ParsedCommand::Verify { path, format } => {
            if let Err(message) = validate_storage_path(&path) {
                return CliOutcome::error(EXIT_STORAGE, format, ErrorKind::Storage, message);
            }
            match cntryl_midge::StorageVerifier::verify_path(&path) {
                Ok(report) => CliOutcome::report(report, format),
                Err(error) => outcome_for_verification_error(&error, format),
            }
        }
    }
}

fn parse_args(args: impl IntoIterator<Item = OsString>) -> Result<ParsedCommand, ParseFailure> {
    let args: Vec<OsString> = args.into_iter().collect();
    let format = if args.iter().any(|arg| arg == "--json") {
        OutputFormat::Json
    } else {
        OutputFormat::Plain
    };
    let Some(command) = args.first() else {
        return Err(ParseFailure {
            message: USAGE.to_string(),
            format,
        });
    };
    if command == "--help" || command == "-h" {
        return Ok(ParsedCommand::Help);
    }
    let salvage = command == "salvage";
    if command != "verify" && !salvage {
        return Err(ParseFailure {
            message: format!("unknown command '{}'; {USAGE}", command.to_string_lossy()),
            format,
        });
    }

    let usage = if salvage { SALVAGE_USAGE } else { USAGE };
    let mut path = None;
    let mut wal_only = false;
    for arg in args.into_iter().skip(1) {
        if arg == "--json" {
            continue;
        }
        if salvage && arg == "--wal-only" {
            wal_only = true;
            continue;
        }
        if arg == "--help" || arg == "-h" {
            return Ok(ParsedCommand::Help);
        }
        if arg.to_string_lossy().starts_with("--") {
            return Err(ParseFailure {
                message: format!("unknown flag '{}'; {usage}", arg.to_string_lossy()),
                format,
            });
        }
        if path.replace(PathBuf::from(arg)).is_some() {
            return Err(ParseFailure {
                message: usage.to_string(),
                format,
            });
        }
    }

    match (path, salvage, format) {
        (Some(path), true, OutputFormat::Json) => Ok(ParsedCommand::Salvage { path, wal_only }),
        (Some(path), false, _) => Ok(ParsedCommand::Verify { path, format }),
        _ => Err(ParseFailure {
            message: usage.to_string(),
            format,
        }),
    }
}

fn validate_storage_path(path: &Path) -> Result<(), String> {
    let metadata = std::fs::metadata(path).map_err(|error| {
        if error.kind() == std::io::ErrorKind::NotFound {
            format!("storage path '{}' does not exist", path.display())
        } else {
            format!("storage path '{}' is inaccessible: {error}", path.display())
        }
    })?;
    if !metadata.is_dir() {
        return Err(format!(
            "storage path '{}' is not a directory",
            path.display()
        ));
    }
    std::fs::read_dir(path)
        .map(|_| ())
        .map_err(|error| format!("storage path '{}' is inaccessible: {error}", path.display()))?;

    // Opening a directory as a read-only file succeeds on some platforms.
    // Distinguish that access failure from damaged selected bytes.
    for name in ["FORMAT", "NAMESPACE", "ROOT"] {
        let entry = path.join(name);
        match std::fs::symlink_metadata(&entry) {
            Ok(metadata) if metadata.is_file() => {}
            Ok(metadata) if metadata.is_dir() => {
                return Err(format!(
                    "storage file '{}' is inaccessible: Is a directory",
                    entry.display()
                ));
            }
            Ok(_) => {
                return Err(format!(
                    "storage entry '{}' is not a regular file",
                    entry.display()
                ))
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                return Err(format!(
                    "storage entry '{}' is inaccessible: {error}",
                    entry.display()
                ))
            }
        }
    }
    Ok(())
}

/// Map a verification failure onto the process contract.
///
/// Classification is delegated to `MidgeError::severity()` so that a new error
/// variant is classified in exactly one place. Backpressure reports as
/// `EXIT_DEGRADED`; an unknown write outcome reports as storage because it
/// needs reconciliation and does not prove corruption.
fn classify_error(error: &MidgeError) -> (i32, ErrorKind) {
    if matches!(error, MidgeError::NotFound | MidgeError::InvalidPath) {
        return (EXIT_STORAGE, ErrorKind::Storage);
    }
    match error.severity() {
        Severity::Caller => (EXIT_USAGE, ErrorKind::Usage),
        // A lost lease is an authority change, and transient faults are
        // environmental; both are storage-domain conditions.
        Severity::Transient | Severity::Fenced | Severity::OutcomeUnknown => {
            (EXIT_STORAGE, ErrorKind::Storage)
        }
        Severity::Backpressure => (EXIT_DEGRADED, ErrorKind::Storage),
        Severity::Defect => (EXIT_INTERNAL, ErrorKind::Internal),
        Severity::Fatal => (EXIT_CORRUPTION, ErrorKind::Corruption),
    }
}

fn outcome_for_verification_error(error: &MidgeError, format: OutputFormat) -> CliOutcome {
    let (exit_code, kind) = classify_error(error);
    CliOutcome::error(exit_code, format, kind, error.to_string())
}

/// Stable public process contract for successful verification reports.
///
/// `0` means healthy; `1` means degraded, salvage, or write-stalled. Parser,
/// storage-access, corruption, and unexpected internal failures use `2`, `3`,
/// `4`, and `5`, respectively.
fn exit_code_for_health(health: EngineHealth) -> i32 {
    match health {
        EngineHealth::Healthy => EXIT_HEALTHY,
        EngineHealth::Degraded | EngineHealth::SalvageMode | EngineHealth::WriteStalled => {
            EXIT_DEGRADED
        }
        EngineHealth::Corrupt => EXIT_CORRUPTION,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cntryl_midge::{ResourceLimitReason, WriteStallReason};

    #[test]
    fn should_refuse_a_populated_legacy_store_when_verifying_a_local_path() {
        // Arrange
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/compatibility/v9_populated_v5_sst_db");

        // Act
        let result = run(["verify".into(), "--json".into(), path.into_os_string()]);

        // Assert
        assert_eq!(result.exit_code, EXIT_CORRUPTION, "{result:?}");
        assert_eq!(result.format, OutputFormat::Json);
        let OutcomePayload::Error(error) = result.payload else {
            panic!("expected a compatibility error");
        };
        assert_eq!(error.error_kind, ErrorKind::Corruption);
        assert_eq!(error.schema_version, JSON_SCHEMA_VERSION);
        assert_eq!(error.verification_scope, JSON_VERIFICATION_SCOPE);
    }

    #[test]
    fn should_preserve_json_format_given_usage_error_when_flag_follows_error() {
        // Arrange
        let args = [
            OsString::from("verify"),
            OsString::from("--bad"),
            OsString::from("--json"),
        ];

        // Act
        let error = parse_args(args).expect_err("unknown flag must fail parsing");

        // Assert
        assert_eq!(error.format, OutputFormat::Json);
        assert!(error.message.contains("unknown flag '--bad'"));
    }

    #[test]
    fn should_report_degraded_when_verification_fails_from_transient_backpressure() {
        // Arrange: pool pressure and deadline exhaustion are operational
        // conditions, not defects. Reporting them as EXIT_INTERNAL tells an
        // operator to file a bug for what is really a retry.
        let errors = [
            MidgeError::Busy("publication turn is active".into()),
            MidgeError::Timeout("deadline exhausted".into()),
            MidgeError::write_stall(WriteStallReason::Deferred, "memtable full".into()),
            MidgeError::NoSpace("device full".into()),
        ];

        for error in errors {
            // Act
            let outcome = outcome_for_verification_error(&error, OutputFormat::Plain);

            // Assert
            assert_eq!(
                outcome.exit_code, EXIT_DEGRADED,
                "{error} must report as degraded, not as an internal defect"
            );
        }
    }

    #[test]
    fn should_report_internal_when_verification_hits_a_permanent_resource_limit() {
        // Arrange
        let error = MidgeError::resource_limit(
            ResourceLimitReason::Other,
            "identity space exhausted".into(),
        );

        // Act
        let outcome = outcome_for_verification_error(&error, OutputFormat::Plain);

        // Assert
        assert_eq!(outcome.exit_code, EXIT_INTERNAL);
    }

    #[test]
    fn should_report_storage_when_required_verification_data_is_missing() {
        // Arrange
        let error = MidgeError::NotFound;

        // Act
        let outcome = outcome_for_verification_error(&error, OutputFormat::Plain);

        // Assert
        assert_eq!(outcome.exit_code, EXIT_STORAGE);
        assert!(matches!(
            outcome.payload,
            OutcomePayload::Error(ErrorOutput {
                error_kind: ErrorKind::Storage,
                ..
            })
        ));
    }

    #[test]
    fn should_report_storage_when_verification_fails_because_writer_was_fenced() {
        // Arrange: losing leadership is an authority change, not a defect.
        let error = MidgeError::Fenced("another leader took over".into());

        // Act
        let outcome = outcome_for_verification_error(&error, OutputFormat::Plain);

        // Assert
        assert_eq!(outcome.exit_code, EXIT_STORAGE);
    }

    #[test]
    fn should_report_storage_when_a_write_outcome_needs_reconciliation() {
        // Arrange
        let error = MidgeError::OutcomeUnknown("sync acknowledgment was lost".into());

        // Act
        let outcome = outcome_for_verification_error(&error, OutputFormat::Plain);

        // Assert
        assert_eq!(outcome.exit_code, EXIT_STORAGE);
        assert!(matches!(
            outcome.payload,
            OutcomePayload::Error(ErrorOutput {
                error_kind: ErrorKind::Storage,
                ..
            })
        ));
    }

    #[test]
    fn should_still_report_corruption_when_verification_finds_unrecoverable_state() {
        // Arrange: the existing contract for data-integrity failures must not move.
        for error in [
            MidgeError::Corruption("bad crc".into()),
            MidgeError::RecoveryFailed("torn manifest".into()),
            MidgeError::CompatibilityError("newer format".into()),
        ] {
            // Act
            let outcome = outcome_for_verification_error(&error, OutputFormat::Plain);

            // Assert
            assert_eq!(outcome.exit_code, EXIT_CORRUPTION, "{error}");
        }
    }
}
