# Durability

The [transaction durability contract](transaction-durability-contract.md) is
the single external source of truth for commit acknowledgement, local WAL
behavior, cloud upload modes, flush, restart recovery, and shutdown.

This page is intentionally only a pointer. If another guide disagrees with the
contract, treat the contract, Rust API documentation, and recovery tests as the
authorities.

`WriteOptions::buffered()` returns after cloud WAL append and visibility.
`WriteOptions::buffered()` waits for local WAL sync and its durable recovery
boundary. `WriteOptions::strict()` waits for cloud publication. These
options apply to cloud-backed storage. Use `sync()` or `buffered()` on local
storage. The durability contract also covers empty and read-only transactions.

Manifest publication requires one
required filesystem sync for its durable journal/checkpoint boundary. Midge
does not provide an escape hatch to skip that sync.
