//! Database abstraction for storing and retrieving execution witnesses.
//!
//! This module provides the [`Database`] trait that defines the storage interface,
//! along with feature-gated implementations:
//!
//! - `db-mem`: In-memory storage using [`HashMap`](std::collections::HashMap) (for testing)
//! - `db-rocksdb`: Persistent storage using RocksDB (default, for production)
//!
//! These features are mutually exclusive.

use std::ops::RangeInclusive;

use alloy_eips::BlockNumHash;
use alloy_primitives::{BlockHash, BlockNumber};
use alloy_rpc_types_debug::ExecutionWitness;

#[cfg(all(feature = "db-mem", feature = "db-rocksdb"))]
compile_error!("Features 'db-mem' and 'db-rocksdb' are mutually exclusive");

#[cfg(feature = "db-mem")]
mod db_mem;
#[cfg(feature = "db-mem")]
pub use db_mem::Db;

#[cfg(feature = "db-rocksdb")]
mod db_rocksdb;
#[cfg(feature = "db-rocksdb")]
pub use db_rocksdb::Db;

/// Errors that can occur during database operations.
#[derive(Debug, thiserror::Error)]
pub enum DatabaseError {
    /// Error from the underlying RocksDB storage.
    #[cfg(feature = "db-rocksdb")]
    #[error(transparent)]
    RocksDb(#[from] rocksdb::Error),
    /// Error during serialization/deserialization of witness data.
    #[cfg(feature = "db-rocksdb")]
    #[error(transparent)]
    Postcard(#[from] postcard::Error),
}

/// Storage interface for execution witnesses.
///
/// Implementations must be thread-safe (`Sync + Send`) and support async operations.
/// Witnesses are indexed by both block number and block hash for efficient retrieval.
#[async_trait::async_trait]
pub trait Database: Sync + Send + 'static {
    /// Updates the latest known block in the database.
    async fn update_latest_block(&self, num_hash: BlockNumHash) -> Result<(), DatabaseError>;

    /// Returns the latest known block, or [`BlockNumHash::default()`] if empty.
    async fn get_latest_block(&self) -> Result<BlockNumHash, DatabaseError>;

    /// Updates the oldest block number still stored in the database.
    async fn update_oldest_block(&self, number: BlockNumber) -> Result<(), DatabaseError>;

    /// Returns the oldest block number stored, or `0` if unknown.
    async fn get_oldest_block(&self) -> Result<BlockNumber, DatabaseError>;

    /// Inserts an execution witness for the given block.
    async fn insert(
        &self,
        num_hash: BlockNumHash,
        witness: ExecutionWitness,
    ) -> Result<(), DatabaseError>;

    /// Retrieves an execution witness by block number.
    async fn get_by_number(
        &self,
        number: BlockNumber,
    ) -> Result<Option<ExecutionWitness>, DatabaseError>;

    /// Retrieves an execution witness by block hash.
    async fn get_by_hash(&self, hash: BlockHash)
    -> Result<Option<ExecutionWitness>, DatabaseError>;

    /// Deletes the witness for a single block.
    async fn delete(&self, number: BlockNumber) -> Result<(), DatabaseError>;

    /// Deletes witnesses for all blocks in the given range (inclusive).
    async fn delete_range(&self, range: RangeInclusive<BlockNumber>) -> Result<(), DatabaseError>;
}
