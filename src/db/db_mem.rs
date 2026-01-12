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
