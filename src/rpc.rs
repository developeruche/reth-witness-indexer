use std::sync::Arc;

use alloy_eips::BlockNumberOrTag;
use alloy_primitives::BlockHash;
use alloy_rpc_types_debug::ExecutionWitness;
use jsonrpsee::{core::RpcResult, proc_macros::rpc};

use crate::{
    db::Database,
    error::{BlockNumberOrHash, Error},
};

#[rpc(server, namespace = "indexed")]
pub trait IndexedWitnessRpcApi {
    #[method(name = "executionWitness")]
    async fn indexed_witness(&self, block: BlockNumberOrTag) -> RpcResult<ExecutionWitness>;

    #[method(name = "executionWitnessByBlockHash")]
    async fn indexed_witness_by_block_hash(&self, hash: BlockHash) -> RpcResult<ExecutionWitness>;
}

pub struct WitnessServiceRpc<Db: Database> {
    db: Arc<Db>,
}

impl<Db: Database> WitnessServiceRpc<Db> {
    pub const fn new(db: Arc<Db>) -> Self {
        Self { db }
    }
}

#[async_trait::async_trait]
impl<Db: Database> IndexedWitnessRpcApiServer for WitnessServiceRpc<Db> {
    async fn indexed_witness(&self, block: BlockNumberOrTag) -> RpcResult<ExecutionWitness> {
        let number = if let BlockNumberOrTag::Number(number) = block {
            number
        } else {
            panic!("BlockNumberOrTag::Tag not supported");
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
