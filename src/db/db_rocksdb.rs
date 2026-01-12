//! RocksDB-backed persistent storage for execution witnesses.
//!
//! This is the default production database implementation. Witnesses are serialized
//! using [`postcard`] and stored in RocksDB with two key schemes:
//!
//! - Primary index: `BlockHash -> ExecutionWitness`
//! - Reverse index: `BlockNumber -> BlockHash`
//!
//! Enable with the `db-rocksdb` feature flag (enabled by default).

use std::{ops::RangeInclusive, path::PathBuf};

use alloy_eips::BlockNumHash;
use alloy_primitives::{BlockHash, BlockNumber, b256};
use alloy_rpc_types_debug::ExecutionWitness;

use super::{Database, DatabaseError};

/// Default filesystem path for the RocksDB database.
const DEFAULT_DB_PATH: &str = "./rocksdb";

/// SHA256("KEY_LATEST_BLOCK")
const KEY_LATEST_BLOCK: [u8; 32] =
    b256!("05cfde73475d42df95ab427dfa74d4ee41a3c1846d57cb7618f0bad5b7aae03f").0;

/// SHA256("KEY_OLDEST_BLOCK")
const KEY_OLDEST_BLOCK: [u8; 32] =
    b256!("0d480c8255b4fa8cfbe9cf874b8c8e0c5d47913c62f69c7b7226b71c746f42ff").0;

/// RocksDB-backed witness storage.
pub struct Db {
    inner: rocksdb::DB,
}

/// Configuration options for opening a [`Db`].
pub struct DbOptions {
    inner: rocksdb::Options,
    path: PathBuf,
}

impl DbOptions {
    /// Sets the filesystem path for the database.
    pub fn with_path(mut self, path: impl Into<PathBuf>) -> Self {
        self.path = path.into();
        self
    }
}

impl Default for DbOptions {
    fn default() -> Self {
        let mut inner = rocksdb::Options::default();
        inner.create_if_missing(true);

        Self {
            inner,
            path: PathBuf::from(DEFAULT_DB_PATH),
        }
    }
}

impl Db {
    /// Opens the database at the default path ([`DEFAULT_DB_PATH`]).
    pub fn new() -> Result<Self, DatabaseError> {
        let opts = DbOptions::default();
        Self::new_with_opts(&opts)
    }

    /// Opens the database with custom options.
    pub fn new_with_opts(opts: &DbOptions) -> Result<Self, DatabaseError> {
        let inner = rocksdb::DB::open(&opts.inner, opts.path.as_path())?;
        let db = Self { inner };
        Ok(db)
    }
}

#[async_trait::async_trait]
impl Database for Db {
    async fn update_latest_block(&self, latest_block: BlockNumHash) -> Result<(), DatabaseError> {
        let value = {
            let mut value = Vec::with_capacity(40);
            value.extend_from_slice(latest_block.number.to_be_bytes().as_ref());
            value.extend_from_slice(latest_block.hash.as_slice());
            value
        };
        self.inner.put(KEY_LATEST_BLOCK, value)?;

        Ok(())
    }

    async fn get_latest_block(&self) -> Result<BlockNumHash, DatabaseError> {
        Ok(self
            .inner
            .get(KEY_LATEST_BLOCK)?
            .map(|bytes| {
                let number = BlockNumber::from_be_bytes(
                    bytes[0..8]
                        .try_into()
                        .expect("BlockNumber is u64, i.e. 8 bytes"),
                );
                let hash = BlockHash::from_slice(bytes[8..].as_ref());
                BlockNumHash { number, hash }
            })
            .unwrap_or_default())
    }

    async fn update_oldest_block(&self, oldest_block: BlockNumber) -> Result<(), DatabaseError> {
        self.inner
            .put(KEY_OLDEST_BLOCK, oldest_block.to_be_bytes())?;

        Ok(())
    }

    async fn get_oldest_block(&self) -> Result<BlockNumber, DatabaseError> {
        Ok(self
            .inner
            .get(KEY_OLDEST_BLOCK)?
            .map(|bytes| {
                u64::from_be_bytes(bytes.try_into().expect("BlockNumber is u64, i.e. 8 bytes"))
            })
            .unwrap_or_default())
    }

    async fn insert(
        &self,
        num_hash: BlockNumHash,
        witness: ExecutionWitness,
    ) -> Result<(), DatabaseError> {
        let primary_key = num_hash.hash.as_slice();
        let reverse_key = num_hash.number.to_be_bytes();
        let value = postcard::to_allocvec(&witness)?;

        let mut batch = rocksdb::WriteBatch::default();
        batch.put(reverse_key, primary_key);
        batch.put(primary_key, value);
        self.inner.write(batch)?;

        Ok(())
    }

    async fn get_by_number(
        &self,
        number: BlockNumber,
    ) -> Result<Option<ExecutionWitness>, DatabaseError> {
        let reverse_key = number.to_be_bytes();

        let witness = self
            .inner
            .get(reverse_key)?
            .map(|primary_key| self.inner.get(primary_key))
            .transpose()?
            .flatten()
            .map(|bytes| postcard::from_bytes(bytes.as_ref()))
            .transpose()?;

        Ok(witness)
    }

    async fn get_by_hash(
        &self,
        hash: BlockHash,
    ) -> Result<Option<ExecutionWitness>, DatabaseError> {
        let primary_key = hash.as_slice();
        let value = self.inner.get(primary_key)?;
        let witness = value
            .map(|bytes| postcard::from_bytes(bytes.as_ref()))
            .transpose()?;

        Ok(witness)
    }

    async fn delete(&self, number: BlockNumber) -> Result<(), DatabaseError> {
        let reverse_key = number.to_be_bytes();

        if let Some(primary_key) = self.inner.get(reverse_key)? {
            let mut batch = rocksdb::WriteBatch::default();
            batch.delete(reverse_key);
            batch.delete(primary_key);
            self.inner.write(batch)?;
        }

        Ok(())
    }

    async fn delete_range(&self, range: RangeInclusive<BlockNumber>) -> Result<(), DatabaseError> {
        let mut batch = rocksdb::WriteBatch::default();

        for number in range {
            let reverse_key = number.to_be_bytes();
            batch.delete(reverse_key);
            if let Some(primary_key) = self.inner.get(reverse_key)? {
                batch.delete(primary_key);
            }
        }

        Ok(self.inner.write(batch)?)
    }
}

#[cfg(test)]
mod tests {
    use crate::db::test_utils::{self, create_test_witness, create_num_hash};

    use super::*;

    /// Creates a temporary database for testing.
    fn create_test_db() -> eyre::Result<(Db, tempfile::TempDir)> {
        let temp_dir = tempfile::tempdir()?;
        let opts = DbOptions::default().with_path(temp_dir.path());
        let db = Db::new_with_opts(&opts)?;
        Ok((db, temp_dir))
    }

    // ==================== Basic Operations Tests ====================

    #[tokio::test]
    async fn test_insert_and_get_by_hash() -> eyre::Result<()> {
        let (db, _temp_dir) = create_test_db()?;
        test_utils::test_insert_and_get_by_hash(&db).await
    }

    #[tokio::test]
    async fn test_insert_and_get_by_number() -> eyre::Result<()> {
        let (db, _temp_dir) = create_test_db()?;
        test_utils::test_insert_and_get_by_number(&db).await
    }

    #[tokio::test]
    async fn test_get_nonexistent_by_hash() -> eyre::Result<()> {
        let (db, _temp_dir) = create_test_db()?;
        test_utils::test_get_nonexistent_by_hash(&db).await
    }

    #[tokio::test]
    async fn test_get_nonexistent_by_number() -> eyre::Result<()> {
        let (db, _temp_dir) = create_test_db()?;
        test_utils::test_get_nonexistent_by_number(&db).await
    }

    #[tokio::test]
    async fn test_update_and_get_latest_block() -> eyre::Result<()> {
        let (db, _temp_dir) = create_test_db()?;
        test_utils::test_update_and_get_latest_block(&db).await
    }

    #[tokio::test]
    async fn test_update_and_get_oldest_block() -> eyre::Result<()> {
        let (db, _temp_dir) = create_test_db()?;

        // Initially default
        let initial = db.get_oldest_block().await?;
        assert_eq!(initial, 0);

        // Update and verify
        db.update_oldest_block(50).await?;

        let oldest = db.get_oldest_block().await?;
        assert_eq!(oldest, 50);

        Ok(())
    }

    #[tokio::test]
    async fn test_overwrite_existing() -> eyre::Result<()> {
        let (db, _temp_dir) = create_test_db()?;
        test_utils::test_overwrite_existing(&db).await
    }

    // ==================== Deletion Tests ====================

    #[tokio::test]
    async fn test_delete_single() -> eyre::Result<()> {
        let (db, _temp_dir) = create_test_db()?;
        test_utils::test_delete_single(&db).await
    }

    #[tokio::test]
    async fn test_delete_nonexistent() -> eyre::Result<()> {
        let (db, _temp_dir) = create_test_db()?;
        test_utils::test_delete_nonexistent(&db).await
    }

    #[tokio::test]
    async fn test_delete_range() -> eyre::Result<()> {
        let (db, _temp_dir) = create_test_db()?;
        test_utils::test_delete_range(&db).await
    }

    #[tokio::test]
    async fn test_delete_range_partial() -> eyre::Result<()> {
        let (db, _temp_dir) = create_test_db()?;
        test_utils::test_delete_range_partial(&db).await
    }

    // ==================== Persistence Tests ====================

    #[tokio::test]
    async fn test_persistence() -> eyre::Result<()> {
        let temp_dir = tempfile::tempdir()?;
        let num_hash = create_num_hash(42);
        let witness = create_test_witness()?;

        // Insert data and close
        {
            let opts = DbOptions::default().with_path(temp_dir.path());
            let db = Db::new_with_opts(&opts)?;
            db.insert(num_hash, witness.clone()).await?;
            db.update_latest_block(num_hash).await?;
            db.update_oldest_block(10).await?;
        }

        // Reopen and verify data persisted
        {
            let opts = DbOptions::default().with_path(temp_dir.path());
            let db = Db::new_with_opts(&opts)?;

            let retrieved = db.get_by_hash(num_hash.hash).await?;
            assert!(retrieved.is_some());
            assert_eq!(retrieved.expect("witness should exist"), witness);

            let latest = db.get_latest_block().await?;
            assert_eq!(latest.number, num_hash.number);
            assert_eq!(latest.hash, num_hash.hash);

            let oldest = db.get_oldest_block().await?;
            assert_eq!(oldest, 10);
        }

        Ok(())
    }
}
