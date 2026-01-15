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

    use alloy_eips::BlockNumHash;
    use alloy_primitives::{BlockHash, Bytes};
    use alloy_rpc_types_debug::ExecutionWitness;
    use eyre::{Result, eyre};
    use rand::{Rng, SeedableRng, rngs::StdRng};

    use super::Database;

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

    /// Creates a BlockNumHash from a block number with a random hash.
    pub fn create_num_hash(number: u64) -> BlockNumHash {
        BlockNumHash {
            number,
            hash: BlockHash::random(),
        }
    }

    // ==================== Basic Operations Tests ====================

    pub async fn test_insert_and_get_by_hash(db: &impl Database) -> Result<()> {
        let num_hash = create_num_hash(1);
        let witness = create_test_witness()?;

        db.insert(num_hash, witness.clone()).await?;

        let retrieved = db.get_by_hash(num_hash.hash).await?;
        assert!(retrieved.is_some());
        assert_eq!(retrieved.expect("witness should exist"), witness);

        Ok(())
    }

    pub async fn test_insert_and_get_by_number(db: &impl Database) -> Result<()> {
        let num_hash = create_num_hash(42);
        let witness = create_test_witness()?;

        db.insert(num_hash, witness.clone()).await?;

        let retrieved = db.get_by_number(num_hash.number).await?;
        assert!(retrieved.is_some());
        assert_eq!(retrieved.expect("witness should exist"), witness);

        Ok(())
    }

    pub async fn test_get_nonexistent_by_hash(db: &impl Database) -> Result<()> {
        let hash = BlockHash::from([99u8; 32]);

        let result = db.get_by_hash(hash).await?;
        assert!(result.is_none());

        Ok(())
    }

    pub async fn test_get_nonexistent_by_number(db: &impl Database) -> Result<()> {
        let result = db.get_by_number(999).await?;
        assert!(result.is_none());

        Ok(())
    }

    pub async fn test_update_and_get_latest_block(db: &impl Database) -> Result<()> {
        // Initially default
        let initial = db.get_latest_block().await?;
        assert_eq!(initial.number, 0);

        // Update and verify
        let num_hash = create_num_hash(100);
        db.update_latest_block(num_hash).await?;

        let latest = db.get_latest_block().await?;
        assert_eq!(latest.number, num_hash.number);
        assert_eq!(latest.hash, num_hash.hash);

        Ok(())
    }

    pub async fn test_overwrite_existing(db: &impl Database) -> Result<()> {
        let num_hash = create_num_hash(5);
        let witness1 = create_test_witness()?;

        // Insert first witness
        db.insert(num_hash, witness1).await?;

        // Create a different witness for the same block number but different hash
        let num_hash2 = BlockNumHash {
            number: 5,
            hash: BlockHash::random(),
        };
        let witness2 = create_test_witness()?;

        // Insert second witness with same number
        db.insert(num_hash2, witness2.clone()).await?;

        // Get by number should return the latest (witness2)
        let retrieved = db.get_by_number(5).await?;
        assert!(retrieved.is_some());
        assert_eq!(retrieved.expect("witness should exist"), witness2);

        // Old hash should still exist (both hashes stored)
        let old_retrieved = db.get_by_hash(num_hash.hash).await?;
        assert!(old_retrieved.is_some());

        Ok(())
    }

    // ==================== Deletion Tests ====================

    pub async fn test_delete_single(db: &impl Database) -> Result<()> {
        let num_hash = create_num_hash(10);
        let witness = create_test_witness()?;

        db.insert(num_hash, witness).await?;

        // Verify it exists
        assert!(db.get_by_number(num_hash.number).await?.is_some());
        assert!(db.get_by_hash(num_hash.hash).await?.is_some());

        // Delete
        db.delete(num_hash.number).await?;

        // Verify removal from both maps
        assert!(db.get_by_number(num_hash.number).await?.is_none());
        assert!(db.get_by_hash(num_hash.hash).await?.is_none());

        Ok(())
    }

    pub async fn test_delete_nonexistent(db: &impl Database) -> Result<()> {
        // Should succeed silently
        db.delete(999).await?;

        Ok(())
    }

    pub async fn test_delete_range(db: &impl Database) -> Result<()> {
        // Insert blocks 1-5
        for i in 1..=5 {
            let num_hash = create_num_hash(i);
            db.insert(num_hash, create_test_witness()?).await?;
        }

        // Delete range 2-4
        db.delete_range(2..=4).await?;

        // Verify 1 and 5 still exist
        assert!(db.get_by_number(1).await?.is_some());
        assert!(db.get_by_number(5).await?.is_some());

        // Verify 2, 3, 4 are deleted
        assert!(db.get_by_number(2).await?.is_none());
        assert!(db.get_by_number(3).await?.is_none());
        assert!(db.get_by_number(4).await?.is_none());

        Ok(())
    }

    pub async fn test_delete_range_partial(db: &impl Database) -> Result<()> {
        // Insert only blocks 1 and 3
        db.insert(create_num_hash(1), create_test_witness()?)
            .await?;
        db.insert(create_num_hash(3), create_test_witness()?)
            .await?;

        // Delete range 1-5 (includes non-existent 2, 4, 5)
        db.delete_range(1..=5).await?;

        // Verify all are gone or were never there
        assert!(db.get_by_number(1).await?.is_none());
        assert!(db.get_by_number(3).await?.is_none());

        Ok(())
    }
}
