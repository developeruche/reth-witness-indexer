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

#[derive(Debug, thiserror::Error)]
pub enum DatabaseError {
    #[cfg(feature = "db-rocksdb")]
    #[error(transparent)]
    RocksDb(#[from] rocksdb::Error),
    #[cfg(feature = "db-rocksdb")]
    #[error(transparent)]
    Postcard(#[from] postcard::Error),
}

#[async_trait::async_trait]
pub trait Database: Sync + Send + 'static {
    async fn update_latest_block(&self, num_hash: BlockNumHash) -> Result<(), DatabaseError>;

    async fn get_latest_block(&self) -> Result<BlockNumHash, DatabaseError>;

    async fn update_oldest_block(&self, number: BlockNumber) -> Result<(), DatabaseError>;

    async fn get_oldest_block(&self) -> Result<BlockNumber, DatabaseError>;

    async fn insert(
        &self,
        num_hash: BlockNumHash,
        witness: ExecutionWitness,
    ) -> Result<(), DatabaseError>;

    async fn get_by_number(
        &self,
        number: BlockNumber,
    ) -> Result<Option<ExecutionWitness>, DatabaseError>;

    async fn get_by_hash(&self, hash: BlockHash)
    -> Result<Option<ExecutionWitness>, DatabaseError>;

    async fn delete(&self, number: BlockNumber) -> Result<(), DatabaseError>;

    async fn delete_range(&self, range: RangeInclusive<BlockNumber>) -> Result<(), DatabaseError>;
}
