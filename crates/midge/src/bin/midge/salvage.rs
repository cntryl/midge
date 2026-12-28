//! JSON Lines keeps the export bounded by one WAL member. The final
//! summary is emitted only after rechecking the selected root.
use super::{classify_error, ErrorKind, EXIT_CORRUPTION, EXIT_HEALTHY, EXIT_STORAGE};
use cntryl_midge::MidgeResult;
use cntryl_midge_core::io::{FsError, RealFs};
use cntryl_midge_durability::selection::{
    local::{salvage_wal, WalEvidence},
    Identity, Prefix,
};
use cntryl_midge_durability::wal::WalOpKind;
use serde::Serialize;
use std::io::{self, Write};
use std::path::Path;

#[derive(Serialize)]
struct Source {
    database: String,
    segment: u64,
    selected_end: u64,
    digest: String,
}

impl Source {
    fn new(database: Identity, prefix: Prefix) -> Self {
        Self {
            database: hex::encode(database),
            segment: prefix.segment,
            selected_end: prefix.end,
            digest: hex::encode(prefix.digest),
        }
    }
}

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Line {
    Record {
        #[serde(flatten)]
        source: Source,
        transaction: u64,
        begin: u64,
        commit: u64,
        family: u32,
        sequence: u64,
        kind: WalOpKind,
        key_hex: String,
        value_hex: Option<String>,
        range_end_hex: Option<String>,
        expiration: Option<u64>,
        visibility: &'static str,
    },
    Omitted {
        #[serde(flatten)]
        source: Source,
        start: u64,
        end: u64,
        reason: String,
    },
    Summary {
        database: String,
        generation: u64,
        records: u64,
        omitted_extents: u64,
        consistent_snapshot: bool,
    },
    Error {
        error_kind: ErrorKind,
        message: String,
    },
}

impl Line {
    fn write(&self, output: &mut impl Write) -> io::Result<()> {
        serde_json::to_writer(&mut *output, self).map_err(io::Error::other)?;
        output.write_all(b"\n")
    }
}

fn export(path: &Path, output: &mut impl Write) -> MidgeResult<i32> {
    let fs = RealFs::open_existing(path).map_err(FsError::into_midge)?;
    let mut records = 0;
    let mut omitted_extents = 0;
    let root = salvage_wal(&fs, |item| {
        let line = match item {
            WalEvidence::Record(raw) => {
                records += 1;
                let row = raw.record;
                Line::Record {
                    source: Source::new(raw.database, raw.selected),
                    transaction: raw.transaction.id,
                    begin: raw.transaction.begin,
                    commit: raw.transaction.commit,
                    family: row.cf_id,
                    sequence: row.seq,
                    kind: row.op,
                    key_hex: hex::encode(row.key),
                    value_hex: row.value.map(hex::encode),
                    range_end_hex: row.range_end.map(hex::encode),
                    expiration: row.expiration,
                    visibility: "unknown",
                }
            }
            WalEvidence::Omitted {
                database,
                selected,
                bytes,
                reason,
            } => {
                omitted_extents += 1;
                Line::Omitted {
                    source: Source::new(database, selected),
                    start: bytes.start,
                    end: bytes.end,
                    reason: reason.to_string(),
                }
            }
        };
        line.write(output)?;
        Ok(())
    })?;
    Line::Summary {
        database: hex::encode(root.database),
        generation: root.generation,
        records,
        omitted_extents,
        consistent_snapshot: false,
    }
    .write(output)?;
    Ok(if omitted_extents == 0 {
        EXIT_HEALTHY
    } else {
        EXIT_CORRUPTION
    })
}

pub(super) fn run(path: &Path) -> i32 {
    let mut output = io::BufWriter::new(io::stdout().lock());
    let code = match export(path, &mut output) {
        Ok(code) => code,
        Err(error) => {
            let (code, error_kind) = classify_error(&error);
            let failure = Line::Error {
                error_kind,
                message: error.to_string(),
            };
            if failure.write(&mut output).is_err() {
                return EXIT_STORAGE;
            }
            code
        }
    };
    output.flush().map_or(EXIT_STORAGE, |()| code)
}
