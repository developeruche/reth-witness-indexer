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
use tokio::sync::RwLock;

use super::{Database, DatabaseError};

/// In-memory witness storage.
#[derive(Default)]
pub struct Db {
    inner: RwLock<DbInner>,
}

/// Inner storage.
///
/// Uses two maps for indexing:
/// - `primary`: `BlockHash -> ExecutionWitness`
/// - `reverse`: `BlockNumber -> BlockHash`
#[derive(Default)]
struct DbInner {
    latest_block: BlockNumHash,
    primary: HashMap<BlockHash, ExecutionWitness>,
    reverse: HashMap<BlockNumber, BlockHash>,
}

impl Db {
    /// Creates a new empty in-memory database.
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait::async_trait]
impl Database for Db {
    async fn update_latest_block(&self, latest_block: BlockNumHash) -> Result<(), DatabaseError> {
        let mut guard = self.inner.write().await;

        guard.latest_block.number = latest_block.number;
        guard.latest_block.hash = latest_block.hash;

        Ok(())
    }

    async fn get_latest_block(&self) -> Result<BlockNumHash, DatabaseError> {
        let guard = self.inner.read().await;

        Ok(BlockNumHash {
            number: guard.latest_block.number,
            hash: guard.latest_block.hash,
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
        let mut guard = self.inner.write().await;

        guard.primary.insert(num_hash.hash, witness);
        guard.reverse.insert(num_hash.number, num_hash.hash);

        Ok(())
    }

    async fn get_by_number(
        &self,
        number: BlockNumber,
    ) -> Result<Option<ExecutionWitness>, DatabaseError> {
        let guard = self.inner.read().await;

        let witness = guard
            .reverse
            .get(&number)
            .and_then(|hash| guard.primary.get(hash).cloned());

        Ok(witness)
    }

    async fn get_by_hash(
        &self,
        hash: BlockHash,
    ) -> Result<Option<ExecutionWitness>, DatabaseError> {
        let witness = self.inner.read().await.primary.get(&hash).cloned();

        Ok(witness)
    }

    async fn delete(&self, number: BlockNumber) -> Result<(), DatabaseError> {
        let mut guard = self.inner.write().await;

        if let Some(hash) = guard.reverse.remove(&number) {
            guard.primary.remove(&hash);
        }

        Ok(())
    }

    async fn delete_range(&self, range: RangeInclusive<BlockNumber>) -> Result<(), DatabaseError> {
        let mut guard = self.inner.write().await;

        for number in range {
            if let Some(hash) = guard.reverse.remove(&number) {
                guard.primary.remove(&hash);
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use crate::db::test_utils::{self, create_num_hash, create_test_witness};

    use super::*;

    // ==================== Basic Operations Tests ====================

    #[tokio::test]
    async fn test_insert_and_get_by_hash() -> eyre::Result<()> {
        test_utils::test_insert_and_get_by_hash(&Db::new()).await
    }

    #[tokio::test]
    async fn test_insert_and_get_by_number() -> eyre::Result<()> {
        test_utils::test_insert_and_get_by_number(&Db::new()).await
    }

    #[tokio::test]
    async fn test_get_nonexistent_by_hash() -> eyre::Result<()> {
        test_utils::test_get_nonexistent_by_hash(&Db::new()).await
    }

    #[tokio::test]
    async fn test_get_nonexistent_by_number() -> eyre::Result<()> {
        test_utils::test_get_nonexistent_by_number(&Db::new()).await
    }

    #[tokio::test]
    async fn test_update_and_get_latest_block() -> eyre::Result<()> {
        test_utils::test_update_and_get_latest_block(&Db::new()).await
    }

    #[tokio::test]
    async fn test_overwrite_existing() -> eyre::Result<()> {
        test_utils::test_overwrite_existing(&Db::new()).await
    }

    // ==================== Deletion Tests ====================

    #[tokio::test]
    async fn test_delete_single() -> eyre::Result<()> {
        test_utils::test_delete_single(&Db::new()).await
    }

    #[tokio::test]
    async fn test_delete_nonexistent() -> eyre::Result<()> {
        test_utils::test_delete_nonexistent(&Db::new()).await
    }

    #[tokio::test]
    async fn test_delete_range() -> eyre::Result<()> {
        test_utils::test_delete_range(&Db::new()).await
    }

    #[tokio::test]
    async fn test_delete_range_partial() -> eyre::Result<()> {
        test_utils::test_delete_range_partial(&Db::new()).await
    }

    // ==================== Concurrency Tests ====================

    #[tokio::test]
    async fn test_concurrent_inserts() -> eyre::Result<()> {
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
        let db = Arc::new(Db::new());

        // Pre-insert blocks 0-49 for deletion
        for i in 0..50 {
            db.insert(create_num_hash(i), create_test_witness()?)
                .await?;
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
            let handle =
                tokio::spawn(async move { db_clone.insert(create_num_hash(i), witness).await });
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
