//! # reth-witness-indexer
//!
//! An indexing service for Ethereum [execution witnesses], built as a
//! [reth Execution Extension (ExEx)][exex].
//!
//! ## Overview
//!
//! This crate provides infrastructure to:
//! - Extract execution witnesses from each block as the chain advances
//! - Store witnesses in a database indexed by block number and hash
//! - Serve witnesses via a JSON-RPC API
//! - Optionally prune old witnesses to manage storage
//!
//! ## Modules
//!
//! - [`db`]: Database trait and implementations (RocksDB, in-memory)
//! - [`error`]: Error types for RPC operations
//! - [`exex`]: The core [`WitnessIndexer`](exex::WitnessIndexer) ExEx and pruning logic
//! - [`rpc`]: JSON-RPC API for retrieving indexed witnesses
//!
//! ## Features
//!
//! - `db-rocksdb` (default): Persistent storage using RocksDB
//! - `db-mem`: In-memory storage for testing
//! - `with-headers`: Include historical block headers in witnesses (for pre-EIP-2935 chains)
//!
//! [execution witnesses]: https://docs.rs/alloy-rpc-types-debug/latest/alloy_rpc_types_debug/struct.ExecutionWitness.html
//! [exex]: https://reth.rs/exex/overview

pub mod db;

pub mod error;

pub mod exex;

pub mod rpc;
