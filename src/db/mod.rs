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

#[cfg(test)]
pub(crate) mod test_utils {
    use std::sync::{Mutex, OnceLock};

    use alloy_primitives::Bytes;
    use alloy_rpc_types_debug::ExecutionWitness;
    use eyre::{eyre, Result};
    use rand::{rngs::StdRng, Rng, SeedableRng};

    /// Global RNG singleton, initialized once from SEED env var or random.
    static RNG: OnceLock<Mutex<StdRng>> = OnceLock::new();

    /// Returns a reference to the global RNG, initializing it on first call.
    fn get_rng() -> &'static Mutex<StdRng> {
        RNG.get_or_init(|| {
            let seed: u64 = std::env::var("SEED")
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or_else(rand::random);
            Mutex::new(StdRng::seed_from_u64(seed))
        })
    }

    /// Creates a test witness with randomized values.
    ///
    /// Uses a global RNG seeded from `SEED` environment variable for reproducibility.
    /// If `SEED` is not set, a random seed is used on first call.
    ///
    /// - State: 1-64 entries, each 1..=64 bytes
    /// - Keys: 1-8 entries, each 32 bytes
    /// - Codes: 1-8 entries, each 32..=128 bytes
    /// - Headers: empty vector
    pub fn create_test_witness() -> Result<ExecutionWitness> {
        let mut rng = get_rng()
            .lock()
            .map_err(|e| eyre!("failed to acquire RNG lock: {}", e))?;

        let state: Vec<Bytes> = (0..rng.random_range(1..=64))
            .map(|_| {
                let len = rng.random_range(1..=64);
                let bytes: Vec<u8> = (0..len).map(|_| rng.random()).collect();
                Bytes::from(bytes)
            })
            .collect();

        let keys: Vec<Bytes> = (0..rng.random_range(1..=8))
            .map(|_| {
                let bytes: Vec<u8> = (0..32).map(|_| rng.random()).collect();
                Bytes::from(bytes)
            })
            .collect();

        let codes: Vec<Bytes> = (0..rng.random_range(1..=8))
            .map(|_| {
                let len = rng.random_range(32..=128);
                let bytes: Vec<u8> = (0..len).map(|_| rng.random()).collect();
                Bytes::from(bytes)
            })
            .collect();

        Ok(ExecutionWitness {
            state,
            codes,
            keys,
            headers: vec![],
        })
    }
}
