# Durability

The [transaction durability contract](transaction-durability-contract.md) is
the single external source of truth for commit acknowledgement, local WAL
behavior, cloud upload modes, flush, restart recovery, and shutdown.

This page is intentionally only a pointer. If another guide disagrees with the
contract, treat the contract, Rust API documentation, and recovery tests as the
authorities.

`WriteOptions::strict()` returns when the write is safe: synced on local
storage, uploaded on cloud storage. `WriteOptions::buffered()` returns after the
WAL append, and the write becomes safe soon after. On cloud storage that is when
its WAL segment is sealed, within about half a second, and uploaded; a crash or
power loss before the seal can lose it.
`WriteOptions::best_effort()` skips the WAL, so the write becomes safe when it
is flushed. The durability contract also covers empty and read-only
transactions.

Manifest publication requires one
required filesystem sync for its durable journal/checkpoint boundary. Midge
does not provide an escape hatch to skip that sync.
