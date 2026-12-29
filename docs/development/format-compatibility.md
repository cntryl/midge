# Format Compatibility Policy

This document defines the rules Midge will use to freeze and verify on-disk compatibility on the path to `1.0`.

## Shared specification target

The normative profile in [`cntryl/lsm-spec`](https://github.com/cntryl/lsm-spec)
describes the FORMAT 8 baseline at commit
`111bccdd5fa6c9ea2d13d1131b17807016c770c` (`1.0.0-dev`). FORMAT 12 is not part
of it, and no shared parity is claimed. Release qualification follows the
[release checklist](../operations/release-checklist.md).

## Covered Formats

The compatibility policy applies to:

- the storage claim (`NAMESPACE`), the `FORMAT` marker and the selection root
- manifest, intent and WAL history objects
- WAL segments and their transaction frames
- SST V12 tables
- the cloud control object and object keys

## Current Database Format

Midge v0.12.0 creates and opens database FORMAT 12 with SST V12. It does not
upgrade, convert or repair a database of any other format. Such a database
fails to open with `CompatibilityError`, and nothing in it changes. To verify
a FORMAT 9 or FORMAT 10 database, use an earlier binary that supports that
format, such as Midge v0.11.10.

### One selection

One small object, the root, names the exact state of the database:

- the database identity, writer epoch, writer identity and generation
- the digest of the root before it
- the immutable manifest and intent objects
- the newest page of the sealed WAL history, and the last retired segment
- the active WAL segment with its exact durable length and digest (local only)
- the highest sequence and segment ID that this writer may use

Each reference holds the identity, length and SHA-256 digest of the object, and
in the cloud also its object version. A change writes new objects first. Then it
replaces the root, which is the only commit point. Recovery restores exactly
what the root names, or it fails. A file name, a directory listing or an upload
is never evidence that an object belongs to the database.

The root, manifest, intents and history pages use one frame: an eight-byte
magic, a little-endian `u32` length, a MessagePack body and a CRC32C. Decoding
checks the length and checksum first and then requires the canonical encoding.

### Local files

| Name | Contents |
| --- | --- |
| `NAMESPACE` | Database identity and the role of this directory |
| `FORMAT` | Format marker, `midge-format-version=12` |
| `ROOT` | The current selection, replaced atomically |
| `MANIFEST-<id>` | Families, flush frontiers and tables |
| `INTENTS-<id>` | Prepared flushes and compactions |
| `HISTORY-<id>` | A page of sealed WAL segments |
| `WAL-<segment>` | WAL segment, 20 decimal digits |
| `<database>-<family>-<table>.sst` | SST V12 table |
| `.midge_leader*`, `.midge_writer_effect*` | Local writer lease and its locks |

A writer removes a manifest, intent or history file that it replaced once no
reader can use it. Files that an interrupted run left are kept.

### Cloud objects

| Key | Role | Contents |
| --- | --- | --- |
| `NAMESPACE` | every prefix | Database identity and the roles of this prefix |
| `midge_primary_lease.json` | control | Writer lease and the selected root, replaced conditionally. The body is binary. |
| `roots/<digest>` | control | Immutable selection roots |
| `MANIFEST-<id>`, `INTENTS-<id>` | control | As above |
| `HISTORY-<id>` | WAL | As above |
| `wal/<segment>-<digest>` | WAL | Sealed WAL segment |
| `sst/<database>-<family>-<table>.sst` | SST | SST V12 table |

The lease and the selection are in one object, so a writer that lost its lease
cannot publish. The local cache directory is a private FORMAT 12 store. Its root
also names the cloud root that it extends.

### WAL segments

A segment starts with a 104-byte header: the magic `MDGEWL12`, the database, the
writer, the epoch, the segment ID and the link of the segment before it. A link
is the segment ID, its last sequence and the SHA-256 digest of its bytes. One
transaction is stored completely or not at all. Its operations belong to one
family, and its frame carries the begin and commit sequences. A segment has no
footer. The history page records the length and link of each sealed segment.

Each family has a durable flush frontier in the manifest. Recovery replays a
transaction only if its commit sequence is above the frontier of its family. A
segment retires when the frontiers cover every transaction in it. Segments
retire in order.

### SST V12

The [SST V12 design](sst-v12-design.md#wire-contract) defines the frames, the
directories and the 96-byte footer. The manifest records the identity, length
and digest of every table, and in the cloud also the object version. A table
must match all of them.

## Required Rules For 1.0

- every persistent format must carry an explicit version identifier or versioned decoding path
- current builds must distinguish:
  - supported historical format
  - current format
  - unsupported future format
- unsupported future format must return `CompatibilityError`
- corruption and incompatibility must remain distinct error classes

## Compatibility Guarantees

### Before 1.0

- no blanket on-disk compatibility promise
- any format movement must be called out in the changelog and migration guide

### At 1.0 and Within 1.x

- patch upgrades must preserve supported on-disk compatibility
- minor upgrades must preserve supported on-disk compatibility unless a verified migration step is explicitly required and documented
- incompatible format changes require a major release

## Golden Fixture Requirements

Before 1.0, Midge should maintain fixtures for:

- opening current code on prior released data
- verifying prior released data in strict mode
- recovering from prior released WAL/manifests
- rejecting synthetic future-version data with `CompatibilityError`

## Upgrade and Rollback Rules

- upgrade support must be explicit per release
- rollback support must be explicit per release
- if rollback is unsupported, docs must say so and provide export/import or backup/restore guidance
- `midge verify` should be part of the documented pre-upgrade and post-upgrade workflow

FORMAT 12 has no in-place upgrade and no binary rollback. Export the logical
contents with the old binary and import them into a new, empty database, as
described in the [migration guide](../operations/migration-guide.md). Keep the
original database and its binary as the rollback copy.

## Fixture Coverage

The checked-in fixtures under `crates/midge/tests/fixtures/compatibility/`
contain databases of earlier formats. Tests open and verify each one, expect
`CompatibilityError`, and check that its files did not change. A format change
must update these fixtures and their assertions together.
