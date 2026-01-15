//! JSON-RPC API for fetching indexed execution witnesses.
//!
//! This module exposes RPC endpoints under the `indexed` namespace to retrieve
//! [`ExecutionWitness`] by block number or block hash.
//!
//! ## RPC Methods
//!
//! - `indexed_executionWitness` - Fetch witness by block number
//! - `indexed_executionWitnessByBlockHash` - Fetch witness by block hash

use std::sync::Arc;

use alloy_eips::BlockNumberOrTag;
use alloy_primitives::BlockHash;
use alloy_rpc_types_debug::ExecutionWitness;
use jsonrpsee::{core::RpcResult, proc_macros::rpc};

use crate::{
    db::Database,
    error::{BlockNumberOrHash, Error},
};

/// RPC trait defining the witness indexer API.
///
/// Generates `IndexedWitnessRpcApiServer` for server implementations.
#[rpc(server, namespace = "indexed")]
pub trait IndexedWitnessRpcApi {
    /// Returns the execution witness for the given block number.
    #[method(name = "witnessByNumber")]
    async fn indexed_witness_by_number(
        &self,
        block: BlockNumberOrTag,
    ) -> RpcResult<ExecutionWitness>;

    /// Returns the execution witness for the given block hash.
    #[method(name = "witnessByBlockHash")]
    async fn indexed_witness_by_block_hash(&self, hash: BlockHash) -> RpcResult<ExecutionWitness>;
}

/// RPC service implementation for serving indexed execution witnesses.
///
/// Wraps a [`Database`] implementation and exposes it via the [`IndexedWitnessRpcApi`] trait.
pub struct WitnessServiceRpc<Db: Database> {
    db: Arc<Db>,
}

impl<Db: Database> WitnessServiceRpc<Db> {
    /// Creates a new RPC service with the given database.
    pub const fn new(db: Arc<Db>) -> Self {
        Self { db }
    }
}

/// Implementation of [`IndexedWitnessRpcApiServer`] for [`WitnessServiceRpc`].
#[async_trait::async_trait]
impl<Db: Database> IndexedWitnessRpcApiServer for WitnessServiceRpc<Db> {
    async fn indexed_witness_by_number(
        &self,
        block: BlockNumberOrTag,
    ) -> RpcResult<ExecutionWitness> {
        let BlockNumberOrTag::Number(number) = block else {
            return Err(Error::TagNotSupported.into());
        };

        self.db
            .get_by_number(number)
            .await
            .map_err(Error::Database)?
            .ok_or(Error::WitnessNotFound(BlockNumberOrHash::Number(number)).into())
    }

    async fn indexed_witness_by_block_hash(&self, hash: BlockHash) -> RpcResult<ExecutionWitness> {
        self.db
            .get_by_hash(hash)
            .await
            .map_err(Error::Database)?
            .ok_or(Error::WitnessNotFound(BlockNumberOrHash::Hash(hash)).into())
    }
}
