//! In-memory mock implementation of the [`Database`] trait for testing.

use std::{collections::HashMap, ops::RangeInclusive, sync::RwLock};

use alloy_eips::BlockNumHash;
use alloy_primitives::BlockNumber;
use alloy_rpc_types_debug::ExecutionWitness;
use async_trait::async_trait;
use reth_witness_indexer::db::{Database, DatabaseError};

/// Thread-safe in-memory database for testing.
///
/// Uses `RwLock` for interior mutability, allowing shared references
/// while still permitting modifications through the async trait methods.
#[derive(Debug, Default)]
pub(crate) struct MockDb {
    witnesses: RwLock<HashMap<BlockNumber, ExecutionWitness>>,
    latest_block: RwLock<Option<BlockNumHash>>,
    oldest_block: RwLock<Option<BlockNumber>>,
}

impl MockDb {
    /// Creates a new empty mock database.
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Returns the count of stored witnesses.
    pub(crate) fn witness_count(&self) -> usize {
        self.witnesses.read().unwrap().len()
    }

    /// Checks if a witness exists for the given block number.
    pub(crate) fn has_witness(&self, number: BlockNumber) -> bool {
        self.witnesses.read().unwrap().contains_key(&number)
    }
}

#[async_trait]
impl Database for MockDb {
    async fn update_latest_block(&self, num_hash: BlockNumHash) -> Result<(), DatabaseError> {
        *self.latest_block.write().unwrap() = Some(num_hash);
        Ok(())
    }

    async fn get_latest_block(&self) -> Result<Option<BlockNumHash>, DatabaseError> {
        Ok(*self.latest_block.read().unwrap())
    }

    async fn update_oldest_block(&self, number: BlockNumber) -> Result<(), DatabaseError> {
        *self.oldest_block.write().unwrap() = Some(number);
        Ok(())
    }

    async fn get_oldest_block(&self) -> Result<Option<BlockNumber>, DatabaseError> {
        Ok(*self.oldest_block.read().unwrap())
    }

    async fn insert(
        &self,
        num_hash: BlockNumHash,
        witness: ExecutionWitness,
    ) -> Result<(), DatabaseError> {
        self.witnesses
            .write()
            .unwrap()
            .insert(num_hash.number, witness);
        Ok(())
    }

    async fn get_by_number(
        &self,
        number: BlockNumber,
    ) -> Result<Option<ExecutionWitness>, DatabaseError> {
        Ok(self.witnesses.read().unwrap().get(&number).cloned())
    }

    async fn get_raw_by_number(
        &self,
        number: BlockNumber,
    ) -> Result<Option<Vec<u8>>, DatabaseError> {
        let witness = self.witnesses.read().unwrap().get(&number).cloned();
        match witness {
            Some(w) => Ok(Some(postcard::to_allocvec(&w)?)),
            None => Ok(None),
        }
    }

    async fn delete(&self, number: BlockNumber) -> Result<(), DatabaseError> {
        self.witnesses.write().unwrap().remove(&number);
        Ok(())
    }

    async fn delete_range(&self, range: RangeInclusive<BlockNumber>) -> Result<(), DatabaseError> {
        let mut witnesses = self.witnesses.write().unwrap();
        for number in range {
            witnesses.remove(&number);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use reth_witness_indexer::db::test_utils::{create_num_hash, create_test_witness};

    use super::*;

    #[tokio::test]
    async fn test_mock_db_insert_and_get() {
        let db = MockDb::new();
        let num_hash = create_num_hash(42);
        let witness = create_test_witness().unwrap();

        db.insert(num_hash, witness.clone()).await.unwrap();

        let retrieved = db.get_by_number(42).await.unwrap();
        assert!(retrieved.is_some());
        assert_eq!(retrieved.unwrap(), witness);
    }

    #[tokio::test]
    async fn test_mock_db_delete_range() {
        let db = MockDb::new();

        // Insert witnesses for blocks 1-10
        for i in 1..=10 {
            let num_hash = create_num_hash(i);
            let witness = create_test_witness().unwrap();
            db.insert(num_hash, witness).await.unwrap();
        }

        assert_eq!(db.witness_count(), 10);

        // Delete blocks 3-7
        db.delete_range(3..=7).await.unwrap();

        assert_eq!(db.witness_count(), 5);
        assert!(db.has_witness(1));
        assert!(db.has_witness(2));
        assert!(!db.has_witness(3));
        assert!(!db.has_witness(7));
        assert!(db.has_witness(8));
        assert!(db.has_witness(10));
    }
}
