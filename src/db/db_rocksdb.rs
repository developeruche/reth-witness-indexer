use std::{ops::RangeInclusive, path::PathBuf};

use alloy_eips::BlockNumHash;
use alloy_primitives::{BlockHash, BlockNumber};
use alloy_rpc_types_debug::ExecutionWitness;

use super::{
    Database, DatabaseError,
    helpers::{deserialize, serialize},
};

const DEFAULT_DB_PATH: &str = "./rocksdb";

pub struct Db {
    inner: rocksdb::DB,
}

pub struct DbOptions {
    inner: rocksdb::Options,
    path: PathBuf,
}

impl Default for DbOptions {
    fn default() -> Self {
        Self {
            inner: rocksdb::Options::default(),
            path: PathBuf::from(DEFAULT_DB_PATH),
        }
    }
}

impl Db {
    pub fn new() -> Result<Self, DatabaseError> {
        let opts = DbOptions::default();
        Self::new_with_opts(&opts)
    }

    pub fn new_with_opts(opts: &DbOptions) -> Result<Self, DatabaseError> {
        let inner = rocksdb::DB::open(&opts.inner, opts.path.as_path())?;
        let db = Self { inner };
        Ok(db)
    }
}

#[async_trait::async_trait]
impl Database for Db {
    async fn insert(
        &self,
        num_hash: BlockNumHash,
        witness: ExecutionWitness,
    ) -> Result<(), DatabaseError> {
        let primary_key = serialize(num_hash.hash)?;
        let reverse_key = serialize(num_hash.number)?;
        let value = serialize(witness)?;
        self.inner.put(reverse_key, primary_key.as_slice())?;
        self.inner.put(primary_key, value)?;

        Ok(())
    }

    async fn get_by_number(
        &self,
        number: BlockNumber,
    ) -> Result<Option<ExecutionWitness>, DatabaseError> {
        let reverse_key = serialize(number)?;

        let witness = self
            .inner
            .get(reverse_key)?
            .map(|primary_key| self.inner.get(primary_key))
            .transpose()?
            .flatten()
            .map(deserialize)
            .transpose()?;

        Ok(witness)
    }

    async fn get_by_hash(
        &self,
        hash: BlockHash,
    ) -> Result<Option<ExecutionWitness>, DatabaseError> {
        let primary_key = serialize(hash)?;
        let value = self.inner.get(primary_key)?;
        let witness = value.map(deserialize).transpose()?;

        Ok(witness)
    }

    async fn delete(&self, number: BlockNumber) -> Result<(), DatabaseError> {
        let reverse_key = serialize(number)?;
        if let Some(primary_key) = self.inner.get(reverse_key.as_slice())? {
            self.inner.delete(reverse_key)?;
            self.inner.delete(primary_key)?;
        }

        Ok(())
    }

    async fn delete_range(&self, range: RangeInclusive<BlockNumber>) -> Result<(), DatabaseError> {
        let mut batch = rocksdb::WriteBatch::default();

        for number in range {
            let reverse_key = serialize(number)?;
            batch.delete(reverse_key.as_slice());
            if let Some(primary_key) = self.inner.get(reverse_key)? {
                batch.delete(primary_key);
            }
        }

        Ok(self.inner.write(batch)?)
    }
}
