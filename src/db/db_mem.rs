//! In-memory database implementation for testing and development.
//!
//! This implementation stores witnesses in [`HashMap`]s protected by async mutexes.
//! Data is not persisted and will be lost when the process exits.
//!
//! Enable with the `db-mem` feature flag.

use std::{collections::HashMap, ops::RangeInclusive};

use alloy_eips::BlockNumHash;
use alloy_primitives::{BlockHash, BlockNumber};
use alloy_rpc_types_debug::ExecutionWitness;
use tokio::sync::Mutex;

use super::{Database, DatabaseError};

/// In-memory witness storage.
///
/// Uses two maps for indexing:
/// - `primary`: `BlockHash -> ExecutionWitness`
/// - `reverse`: `BlockNumber -> BlockHash`
pub struct Db {
    latest_block: Mutex<BlockNumHash>,
    primary: Mutex<HashMap<BlockHash, ExecutionWitness>>,
    reverse: Mutex<HashMap<BlockNumber, BlockHash>>,
}

impl Db {
    /// Creates a new empty in-memory database.
    pub fn new() -> Self {
        let primary = Mutex::new(HashMap::new());
        let reverse = Mutex::new(HashMap::new());

        Self {
            latest_block: Default::default(),
            primary,
            reverse,
        }
    }
}

#[async_trait::async_trait]
impl Database for Db {
    async fn update_latest_block(&self, latest_block: BlockNumHash) -> Result<(), DatabaseError> {
        let mut guard = self.latest_block.lock().await;
        guard.number = latest_block.number;
        guard.hash = latest_block.hash;

        Ok(())
    }

    async fn get_latest_block(&self) -> Result<BlockNumHash, DatabaseError> {
        let guard = self.latest_block.lock().await;
        Ok(BlockNumHash {
            number: guard.number,
            hash: guard.hash,
        })
    }

    async fn update_oldest_block(&self, _number: BlockNumber) -> Result<(), DatabaseError> {
        Ok(())
    }

    async fn get_oldest_block(&self) -> Result<BlockNumber, DatabaseError> {
        Ok(BlockNumber::default())
    }

    async fn insert(
        &self,
        num_hash: BlockNumHash,
        witness: ExecutionWitness,
    ) -> Result<(), DatabaseError> {
        let mut primary = self.primary.lock().await;
        let mut reverse = self.reverse.lock().await;

        primary.insert(num_hash.hash, witness);
        reverse.insert(num_hash.number, num_hash.hash);

        Ok(())
    }

    async fn get_by_number(
        &self,
        number: BlockNumber,
    ) -> Result<Option<ExecutionWitness>, DatabaseError> {
        let primary_guard = self.primary.lock().await;
        let reverse_guard = self.reverse.lock().await;

        let witness = reverse_guard
            .get(&number)
            .and_then(|hash| primary_guard.get(hash).cloned());

        Ok(witness)
    }

    async fn get_by_hash(
        &self,
        hash: BlockHash,
    ) -> Result<Option<ExecutionWitness>, DatabaseError> {
        let witness = self.primary.lock().await.get(&hash).cloned();

        Ok(witness)
    }

    async fn delete(&self, number: BlockNumber) -> Result<(), DatabaseError> {
        let mut primary = self.primary.lock().await;
        let mut reverse = self.reverse.lock().await;

        if let Some(hash) = reverse.remove(&number) {
            primary.remove(&hash);
        }

        Ok(())
    }

    async fn delete_range(&self, range: RangeInclusive<BlockNumber>) -> Result<(), DatabaseError> {
        let mut primary_guard = self.primary.lock().await;
        let mut reverse_guard = self.reverse.lock().await;

        for number in range {
            if let Some(hash) = reverse_guard.remove(&number) {
                primary_guard.remove(&hash);
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::db::test_utils::create_test_witness;

    use super::*;

    /// Creates a BlockNumHash from a block number with a random hash.
    fn create_num_hash(number: u64) -> BlockNumHash {
        BlockNumHash {
            number,
            hash: BlockHash::random(),
        }
    }

    // ==================== Basic Operations Tests ====================

    #[tokio::test]
    async fn test_insert_and_get_by_hash() -> eyre::Result<()> {
        let db = Db::new();
        let num_hash = create_num_hash(1);
        let witness = create_test_witness()?;

        db.insert(num_hash, witness.clone()).await?;

        let retrieved = db.get_by_hash(num_hash.hash).await?;
        assert!(retrieved.is_some());
        assert_eq!(retrieved.expect("witness should exist"), witness);

        Ok(())
    }

    #[tokio::test]
    async fn test_insert_and_get_by_number() -> eyre::Result<()> {
        let db = Db::new();
        let num_hash = create_num_hash(42);
        let witness = create_test_witness()?;

        db.insert(num_hash, witness.clone()).await?;

        let retrieved = db.get_by_number(num_hash.number).await?;
        assert!(retrieved.is_some());
        assert_eq!(retrieved.expect("witness should exist"), witness);

        Ok(())
    }

    #[tokio::test]
    async fn test_get_nonexistent_by_hash() -> eyre::Result<()> {
        let db = Db::new();
        let hash = BlockHash::from([99u8; 32]);

        let result = db.get_by_hash(hash).await?;
        assert!(result.is_none());

        Ok(())
    }

    #[tokio::test]
    async fn test_get_nonexistent_by_number() -> eyre::Result<()> {
        let db = Db::new();

        let result = db.get_by_number(999).await?;
        assert!(result.is_none());

        Ok(())
    }

    #[tokio::test]
    async fn test_update_and_get_latest_block() -> eyre::Result<()> {
        let db = Db::new();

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

    #[tokio::test]
    async fn test_overwrite_existing() -> eyre::Result<()> {
        let db = Db::new();
        let num_hash = create_num_hash(5);
        let witness1 = create_test_witness()?;

        // Insert first witness
        db.insert(num_hash, witness1).await?;

        // Create a different witness for the same block number but different hash
        let mut hash_bytes = [1u8; 32];
        hash_bytes[..8].copy_from_slice(&5u64.to_le_bytes());
        let num_hash2 = BlockNumHash {
            number: 5,
            hash: BlockHash::from(hash_bytes),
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

    #[tokio::test]
    async fn test_delete_single() -> eyre::Result<()> {
        let db = Db::new();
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

    #[tokio::test]
    async fn test_delete_nonexistent() -> eyre::Result<()> {
        let db = Db::new();

        // Should succeed silently
        db.delete(999).await?;

        Ok(())
    }

    #[tokio::test]
    async fn test_delete_range() -> eyre::Result<()> {
        let db = Db::new();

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

    #[tokio::test]
    async fn test_delete_range_partial() -> eyre::Result<()> {
        let db = Db::new();

        // Insert only blocks 1 and 3
        db.insert(create_num_hash(1), create_test_witness()?).await?;
        db.insert(create_num_hash(3), create_test_witness()?).await?;

        // Delete range 1-5 (includes non-existent 2, 4, 5)
        db.delete_range(1..=5).await?;

        // Verify all are gone or were never there
        assert!(db.get_by_number(1).await?.is_none());
        assert!(db.get_by_number(3).await?.is_none());

        Ok(())
    }

    // ==================== Concurrency Tests ====================

    #[tokio::test]
    async fn test_concurrent_inserts() -> eyre::Result<()> {
        use std::sync::Arc;

        let db = Arc::new(Db::new());
        let mut handles = vec![];

        // Spawn 100 tasks to insert different blocks
        for i in 0..100 {
            let db_clone = Arc::clone(&db);
            let witness = create_test_witness()?;
            let handle = tokio::spawn(async move {
                let num_hash = create_num_hash(i);
                db_clone.insert(num_hash, witness).await
            });
            handles.push(handle);
        }

        // Wait for all to complete
        for handle in handles {
            handle.await??;
        }

        // Verify all 100 blocks were inserted
        for i in 0..100 {
            let result = db.get_by_number(i).await?;
            assert!(result.is_some(), "Block {} should exist", i);
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_concurrent_reads() -> eyre::Result<()> {
        use std::sync::Arc;

        let db = Arc::new(Db::new());
        let num_hash = create_num_hash(42);
        let witness = create_test_witness()?;

        db.insert(num_hash, witness.clone()).await?;

        let mut handles = vec![];

        // Spawn 50 tasks to read the same block
        for _ in 0..50 {
            let db_clone = Arc::clone(&db);
            let expected_witness = witness.clone();
            let handle = tokio::spawn(async move {
                let result = db_clone.get_by_number(42).await?;
                assert!(result.is_some());
                assert_eq!(result.expect("witness should exist"), expected_witness);
                Ok::<_, DatabaseError>(())
            });
            handles.push(handle);
        }

        for handle in handles {
            handle.await??;
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_concurrent_insert_and_delete() -> eyre::Result<()> {
        use std::sync::Arc;

        let db = Arc::new(Db::new());

        // Pre-insert blocks 0-49 for deletion
        for i in 0..50 {
            db.insert(create_num_hash(i), create_test_witness()?).await?;
        }

        let mut handles = vec![];

        // Spawn tasks to delete blocks 0-49
        for i in 0..50 {
            let db_clone = Arc::clone(&db);
            let handle = tokio::spawn(async move { db_clone.delete(i).await });
            handles.push(handle);
        }

        // Spawn tasks to insert blocks 50-99
        for i in 50..100 {
            let db_clone = Arc::clone(&db);
            let witness = create_test_witness()?;
            let handle = tokio::spawn(async move {
                db_clone.insert(create_num_hash(i), witness).await
            });
            handles.push(handle);
        }

        // Wait for all to complete
        for handle in handles {
            handle.await??;
        }

        // Verify blocks 0-49 are deleted
        for i in 0..50 {
            assert!(
                db.get_by_number(i).await?.is_none(),
                "Block {} should be deleted",
                i
            );
        }

        // Verify blocks 50-99 exist
        for i in 50..100 {
            assert!(
                db.get_by_number(i).await?.is_some(),
                "Block {} should exist",
                i
            );
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_concurrent_insert_delete_same_block() -> eyre::Result<()> {
        use std::sync::Arc;

        let db = Arc::new(Db::new());
        let num_hash = create_num_hash(42);

        // Run many iterations to stress test
        for _ in 0..100 {
            let db_clone1 = Arc::clone(&db);
            let db_clone2 = Arc::clone(&db);
            let witness = create_test_witness()?;

            let insert_handle =
                tokio::spawn(async move { db_clone1.insert(num_hash, witness).await });

            let delete_handle = tokio::spawn(async move { db_clone2.delete(42).await });

            // Wait for both
            let (insert_result, delete_result) = tokio::join!(insert_handle, delete_handle);
            insert_result??;
            delete_result??;

            // The final state should be consistent:
            // Either the block exists (in both maps) or it doesn't (in neither map)
            let by_number = db.get_by_number(42).await?;
            let by_hash = db.get_by_hash(num_hash.hash).await?;

            // Both should agree on existence
            assert_eq!(
                by_number.is_some(),
                by_hash.is_some(),
                "Inconsistent state: by_number={:?}, by_hash={:?}",
                by_number.is_some(),
                by_hash.is_some()
            );

            // Clean up for next iteration
            db.delete(42).await?;
        }

        Ok(())
    }
}
