# CLAUDE.md

This file provides guidance and context to Claude Code when working with code in this repository.

## Overview

This is a Rust project that provides an indexing service for Ethereum [execution witness](https://docs.rs/alloy-rpc-types-debug/latest/alloy_rpc_types_debug/struct.ExecutionWitness.html), built as a [Reth](https://reth.rs) [ExEx](https://reth.rs/exex/overview).

The indexer updates its state from changes in the Reth node's state. Furthermore, it provides an RPC API to fetch the indexed witnesses by block number or block hash.

### Example

```rust
```


### Database

The [`Database`](src/db/mod.rs) module describes the minimal required CRUD behaviour for storing and fetching `ExecutionWitness` by a block number of block hash.

The database must also store the latest known block to recover the chain tip on startup from DB.

The project provides the following feature-gated implementations:
1. [In-memory DB](src/db/db_mem.rs):
```toml
reth-witness-indexer = { git = "...", default-features = false, feature = ["db-mem"] }
```
2. [RocksDB](src/db/db_rocksdb.rs): Enabled by default
```toml
reth-witness-indexer = { git = "..." }
```

### Error

The [`Error`](src/error.rs) module implements an error enum that is used by the fallible RPC API.

### ExEx

The [`exex`](src/exex.rs) module includes the `WitnessIndexer` type that encapsulates the `ExExContext`. It also includes an arc'd reference to the database, caches the chain tip and includes an optional `Pruner`.

The exex's behaviour is straightforward:
1. Upon startup, send a `FinishedHeight` event to the reth node, to inform the current chain tip known to the indexer
2. If a `Pruner` has been provided, run the pruner using reth node builder's [task executor](https://reth.rs/docs/reth/tasks/struct.TaskExecutor.html).
3. Stream the incoming chain update notifications indefinitely, and:
    - Handle `reverted` chain by deleting witnesses for the reverted blocks.
    - Handle `committed` chain by inserting witnesses for the committed blocks, and send a `FinishedHeight` event back to the reth node.

The following basic pruners are implemented as `PruningPolicy`:
- `EventDriven`: Receives the block number from a `tokio::mpsc::Receiver` and prunes witnesses for any blockup to (and including) the received block number. This pruning policy is useful for zk-rollups, where the sequencer is built with reth SDK. The rollup node can send the block number of the rollup state as and when it is finalised on L1.
- `Periodic`: Prunes the database every `interval` duration to keep the witnesses only for the `n_recent` most recent blocks.

### References

If a `references` directory is available, use the symbolic links contained in it for `reth`, `reth-exex` and `rollup-node` to get more context on dependencies (reth) or likely dependents (rollup-node) from local system.
