use std::ops::RangeInclusive;

use alloy_eips::BlockNumHash;
use alloy_primitives::{BlockHash, BlockNumber};
use alloy_rpc_types_debug::ExecutionWitness;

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
    #[cfg(feature = "db-mem")]
    #[error(transparent)]
    InMemDb(#[from] db_mem::Error),
    #[cfg(not(feature = "db-mem"))]
    #[error("error encountered during bincode encoding/decoding: {0}")]
    Bincode(helpers::BincodeError),
}

#[async_trait::async_trait]
pub trait Database: Sync + Send + 'static {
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

#[cfg(not(feature = "db-mem"))]
mod helpers {
    #[derive(Debug, thiserror::Error)]
    pub enum BincodeError {
        #[error(transparent)]
        EncodeError(#[from] bincode::error::EncodeError),
        #[error(transparent)]
        DecodeError(#[from] bincode::error::DecodeError),
    }

    impl From<bincode::error::EncodeError> for super::DatabaseError {
        fn from(value: bincode::error::EncodeError) -> Self {
            Self::Bincode(BincodeError::EncodeError(value))
        }
    }

    impl From<bincode::error::DecodeError> for super::DatabaseError {
        fn from(value: bincode::error::DecodeError) -> Self {
            Self::Bincode(BincodeError::DecodeError(value))
        }
    }

    pub fn serialize<T: serde::Serialize>(
        value: T,
    ) -> Result<Vec<u8>, bincode::error::EncodeError> {
        bincode::serde::encode_to_vec(value, bincode::config::standard())
    }

    pub fn deserialize<T: serde::de::DeserializeOwned>(
        slice: impl AsRef<[u8]>,
    ) -> Result<T, bincode::error::DecodeError> {
        let (value, _) =
            bincode::serde::decode_from_slice(slice.as_ref(), bincode::config::standard())?;
        Ok(value)
    }
}
