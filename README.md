[![CI](https://github.com/cntryl/midge/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/cntryl/midge/actions/workflows/ci.yml)

# Midge

Midge is an embedded key-value engine written in Rust. It uses a log-structured
merge tree (LSM tree) to store ordered keys and supports point lookups, range
scans, and prefix scans.

Midge runs in a single process alongside your application. Each transaction reads
from a snapshot of one column family. Writes become visible together when you
commit the transaction. You choose the durability policy for each commit.

## Quick start

Add Midge to your Rust project.

```sh
cargo add cntryl-midge
```

This example opens a local database in `./db`, writes a key-value pair, and
reads the value back in a new transaction. With `WriteOptions::strict()`, the
commit waits for Midge to sync the local write-ahead log to disk.

```rust
use std::time::Duration;

use cntryl_midge::{Bytes, Engine, OpenOptions, TransactionMode, WriteOptions};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut engine = Engine::open(OpenOptions::local("./db").build()?)?;
    let cf = engine
        .get_column_family("default")
        .expect("default column family");

    let mut write = engine.begin_tx(cf.id(), TransactionMode::ReadWrite)?;
    write.put(b"hello".to_vec(), b"world".to_vec(), None)?;
    write.commit(WriteOptions::strict())?;

    let read = engine.begin_tx(cf.id(), TransactionMode::ReadOnly)?;
    assert_eq!(read.get(b"hello")?, Some(Bytes::from_static(b"world")));
    drop(read);

    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}
```

From a checkout of this repository, you can run the
[in-memory example](crates/midge/examples/documented_quick_start.rs) to try a
prefix scan.

```sh
cargo run -p cntryl-midge --example documented_quick_start
```

## Storage options

- `OpenOptions::in_memory()` keeps data in memory for the lifetime of the engine.
- `OpenOptions::local(path)` stores data on disk so you can reopen the database.
- `OpenOptions::cloud(cache, location)` uses a local cache and a remote object
  store. See the [cloud setup guide](docs/operations/cloud-setup.md).
- `OpenOptions::cloud_simulated(cache, bucket, prefix)` simulates cloud storage
  on the local filesystem for tests.

## Documentation

- [Quick start](docs/user-guides/quick-start.md) and [API guide](docs/user-guides/api-guide.md)
- [Transaction and durability contract](docs/user-guides/transaction-durability-contract.md)
- [Backup and restore](docs/user-guides/backup-and-restore.md) and [operator runbook](docs/operations/operator-runbook.md)
- [Architecture](docs/development/architecture.md), [recovery](docs/development/recovery-internals.md), and [testing](docs/development/testing.md)
- [Documentation index](docs/README.md)

The [workspace manifest](Cargo.toml) lists the minimum Rust version. When
replacing a 0.11.x deployment, start 0.12.0 with fresh FORMAT 12 storage.
See the [changelog](CHANGELOG.md) and
[release compatibility guidance](docs/operations/migration-guide.md#0120-hard-break).
