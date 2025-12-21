use std::{collections::HashMap, ops::RangeInclusive, sync::Mutex};

use alloy_eips::BlockNumHash;
use alloy_primitives::{BlockHash, BlockNumber};
use alloy_rpc_types_debug::ExecutionWitness;

use super::{Database, DatabaseError};

pub struct Db {
    latest_block: Mutex<BlockNumHash>,
    primary: Mutex<HashMap<BlockHash, ExecutionWitness>>,
    reverse: Mutex<HashMap<BlockNumber, BlockHash>>,
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("lock poisoned")]
    LockPoisoned,
}

impl<T> From<std::sync::PoisonError<T>> for DatabaseError {
    fn from(_: std::sync::PoisonError<T>) -> Self {
        Self::InMemDb(Error::LockPoisoned)
    }
}

impl Db {
    pub fn new() -> Result<Self, DatabaseError> {
        let primary = Mutex::new(HashMap::new());
        let reverse = Mutex::new(HashMap::new());
        let db = Self {
            latest_block: Default::default(),
            primary,
            reverse,
        };

        Ok(db)
    }
}

#[async_trait::async_trait]
impl Database for Db {
    async fn update_latest_block(&self, latest_block: BlockNumHash) -> Result<(), DatabaseError> {
        let mut guard = self.latest_block.lock()?;
        guard.number = latest_block.number;
        guard.hash = latest_block.hash;

        Ok(())
    }

    async fn get_latest_block(&self) -> Result<BlockNumHash, DatabaseError> {
        let guard = self.latest_block.lock()?;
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
        self.primary.lock()?.insert(num_hash.hash, witness);
        self.reverse.lock()?.insert(num_hash.number, num_hash.hash);

        Ok(())
    }

    async fn get_by_number(
        &self,
        number: BlockNumber,
    ) -> Result<Option<ExecutionWitness>, DatabaseError> {
        let primary_guard = self.primary.lock()?;
        let reverse_guard = self.reverse.lock()?;

        let witness = reverse_guard
            .get(&number)
            .and_then(|hash| primary_guard.get(hash).cloned());

        Ok(witness)
    }

    async fn get_by_hash(
        &self,
        hash: BlockHash,
    ) -> Result<Option<ExecutionWitness>, DatabaseError> {
        let witness = self.primary.lock()?.get(&hash).cloned();

        Ok(witness)
    }

    async fn delete(&self, number: BlockNumber) -> Result<(), DatabaseError> {
        if let Some(hash) = self.reverse.lock()?.remove(&number) {
            self.primary.lock()?.remove(&hash);
        }

        Ok(())
    }

    async fn delete_range(&self, range: RangeInclusive<BlockNumber>) -> Result<(), DatabaseError> {
        let mut primary_guard = self.primary.lock()?;
        let mut reverse_guard = self.reverse.lock()?;

        for number in range {
            if let Some(hash) = reverse_guard.remove(&number) {
                primary_guard.remove(&hash);
            }
        }

        Ok(())
    }
}
