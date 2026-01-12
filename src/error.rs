use alloy_primitives::{BlockHash, BlockNumber};
use jsonrpsee::types::{
    ErrorObject,
    error::{INTERNAL_ERROR_CODE, INVALID_PARAMS_CODE},
};

use crate::db::DatabaseError;

const WITNESS_NOT_FOUND_CODE: i32 = -32000;

#[derive(Debug)]
pub enum BlockNumberOrHash {
    Number(BlockNumber),
    Hash(BlockHash),
}

impl std::fmt::Display for BlockNumberOrHash {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Number(number) => write!(f, "BlockNumber={number}"),
            Self::Hash(hash) => write!(f, "BlockHash={hash}"),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Database(#[from] DatabaseError),
    #[error("witness not found for block: {0}")]
    WitnessNotFound(BlockNumberOrHash),
    #[error("BlockNumberOrTag::Tag variants are not supported, use a specific block number")]
    TagNotSupported,
}

impl From<Error> for ErrorObject<'static> {
    fn from(value: Error) -> Self {
        match value {
            Error::Database(_) => {
                ErrorObject::owned(INTERNAL_ERROR_CODE, value.to_string(), None::<u8>)
            }
            Error::WitnessNotFound(_) => {
                ErrorObject::owned(WITNESS_NOT_FOUND_CODE, value.to_string(), None::<u8>)
            }
            Error::TagNotSupported => {
                ErrorObject::owned(INVALID_PARAMS_CODE, value.to_string(), None::<u8>)
            }
        }
    }
}
