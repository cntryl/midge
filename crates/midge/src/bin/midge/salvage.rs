//! JSON Lines encodes one physical record at a time. The final
//! summary is emitted only after rechecking the selected root.
use super::{classify_error, ErrorKind, EXIT_CORRUPTION, EXIT_HEALTHY, EXIT_STORAGE};
use cntryl_midge::{MidgeError, MidgeResult};
use cntryl_midge_core::codec::MAX_DECOMPRESSED_BLOCK_SIZE;
use cntryl_midge_core::common::resource_budget::ResourceBudget;
use cntryl_midge_core::io::{FsError, RealFs};
use cntryl_midge_core::types::{EntryType, KeyState};
use cntryl_midge_durability::selection::{
    local::{salvage_tables, salvage_wal, TableEvidence, WalEvidence},
    table::VerifiedTable,
    Identity, Prefix,
};
use cntryl_midge_durability::wal::WalOpKind;
use serde::Serialize;
use std::io::{self, Write};
use std::path::Path;

#[derive(Serialize)]
struct WalTransaction {
    transaction: u64,
    begin: u64,
    commit: u64,
    family: u32,
}

#[derive(Serialize)]
#[serde(tag = "source", rename_all = "snake_case")]
enum Source {
    Wal {
        database: String,
        segment: u64,
        selected_end: u64,
        digest: String,
        #[serde(flatten)]
        transaction: Option<WalTransaction>,
    },
    Sst {
        database: String,
        table: String,
        family: u32,
        selected_end: u64,
        digest: String,
    },
}

impl Source {
    fn wal(database: Identity, prefix: Prefix, transaction: Option<WalTransaction>) -> Self {
        Self::Wal {
            database: hex::encode(database),
            segment: prefix.segment,
            selected_end: prefix.end,
            digest: hex::encode(prefix.digest),
            transaction,
        }
    }
}

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Line {
    Record {
        #[serde(flatten)]
        source: Source,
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
        wal_only: bool,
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

    fn table(table: &VerifiedTable, item: TableEvidence<'_>) -> MidgeResult<Self> {
        let id = table.id();
        let source = Source::Sst {
            database: hex::encode(id.database),
            table: hex::encode(id.table),
            family: id.family,
            selected_end: table.length(),
            digest: hex::encode(table.digest()),
        };
        let (sequence, kind, key, value_hex, range_end_hex, expiration) = match item {
            TableEvidence::Point { key, state } => match state {
                KeyState::Value(value, seq, expiry, entry) => {
                    let kind = match entry {
                        EntryType::Put => WalOpKind::Put,
                        EntryType::Insert => WalOpKind::Insert,
                        EntryType::Delete | EntryType::Merge => {
                            return Err(MidgeError::Corruption("invalid V12 value kind".into()));
                        }
                    };
                    (seq, kind, key, Some(hex::encode(value)), None, expiry)
                }
                KeyState::Tombstone(seq) => (seq, WalOpKind::Delete, key, None, None, None),
                KeyState::Absent => return Err(MidgeError::Corruption("absent V12 row".into())),
            },
            TableEvidence::Range(range) => (
                range.seq,
                WalOpKind::DeleteRange,
                range.start.as_slice(),
                None,
                Some(hex::encode(&range.end)),
                None,
            ),
            TableEvidence::Omitted(reason) => {
                return Ok(Self::Omitted {
                    source,
                    start: 0,
                    end: table.length(),
                    reason: reason.to_string(),
                });
            }
        };
        Ok(Self::Record {
            source,
            sequence,
            kind,
            key_hex: hex::encode(key),
            value_hex,
            range_end_hex,
            expiration,
            visibility: "unknown",
        })
    }
}

fn export(path: &Path, wal_only: bool, output: &mut impl Write) -> MidgeResult<i32> {
    let fs = RealFs::open_existing(path).map_err(FsError::into_midge)?;
    let mut records = 0;
    let mut omitted_extents = 0;
    let mut emit = |line: Line| {
        line.write(output)?;
        if matches!(line, Line::Record { .. }) {
            records += 1;
        } else {
            omitted_extents += 1;
        }
        Ok(())
    };
    let root = salvage_wal(&fs, |item| {
        emit(match item {
            WalEvidence::Record(raw) => {
                let row = raw.record;
                let transaction = WalTransaction {
                    transaction: raw.transaction.id,
                    begin: raw.transaction.begin,
                    commit: raw.transaction.commit,
                    family: row.cf_id,
                };
                Line::Record {
                    source: Source::wal(raw.database, raw.selected, Some(transaction)),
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
            } => Line::Omitted {
                source: Source::wal(database, selected, None),
                start: bytes.start,
                end: bytes.end,
                reason: reason.to_string(),
            },
        })
    })?;
    if !wal_only {
        let memory = ResourceBudget::new(4 * MAX_DECOMPRESSED_BLOCK_SIZE);
        salvage_tables(&fs, &root, &memory, |table, item| {
            emit(Line::table(table, item)?)
        })?;
    }
    Line::Summary {
        database: hex::encode(root.database),
        generation: root.generation,
        records,
        omitted_extents,
        wal_only,
        consistent_snapshot: false,
    }
    .write(output)?;
    Ok(if omitted_extents == 0 {
        EXIT_HEALTHY
    } else {
        EXIT_CORRUPTION
    })
}

pub(super) fn run(path: &Path, wal_only: bool) -> i32 {
    let mut output = io::BufWriter::new(io::stdout().lock());
    let code = match export(path, wal_only, &mut output) {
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
