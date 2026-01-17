//! Mock implementation of [`BlockNumReader`] for testing RPC endpoints.

use std::collections::HashMap;

use alloy_primitives::{BlockHash, BlockNumber};
use reth_provider::ProviderError;
use reth_storage_api::{BlockHashReader, BlockNumReader};

/// Mock provider that maps block hashes to block numbers.
///
/// Used for testing RPC endpoints that need hash-to-number conversion.
#[derive(Debug, Default)]
pub(crate) struct MockBlockNumReader {
    hash_to_number: HashMap<BlockHash, BlockNumber>,
    number_to_hash: HashMap<BlockNumber, BlockHash>,
}

impl MockBlockNumReader {
    /// Creates a new empty mock provider.
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Registers a block hash to number mapping.
    pub(crate) fn with_block(mut self, hash: BlockHash, number: BlockNumber) -> Self {
        self.hash_to_number.insert(hash, number);
        self.number_to_hash.insert(number, hash);
        self
    }
}

impl BlockHashReader for MockBlockNumReader {
    fn block_hash(&self, number: BlockNumber) -> Result<Option<BlockHash>, ProviderError> {
        Ok(self.number_to_hash.get(&number).copied())
    }

    fn canonical_hashes_range(
        &self,
        start: BlockNumber,
        end: BlockNumber,
    ) -> Result<Vec<BlockHash>, ProviderError> {
        let mut hashes = Vec::new();
        for num in start..end {
            if let Some(hash) = self.number_to_hash.get(&num) {
                hashes.push(*hash);
            }
        }
        Ok(hashes)
    }
}

impl BlockNumReader for MockBlockNumReader {
    fn chain_info(&self) -> Result<reth_chainspec::ChainInfo, ProviderError> {
        Ok(reth_chainspec::ChainInfo::default())
    }

    fn best_block_number(&self) -> Result<BlockNumber, ProviderError> {
        Ok(self.hash_to_number.values().copied().max().unwrap_or(0))
    }

    fn last_block_number(&self) -> Result<BlockNumber, ProviderError> {
        Ok(self.hash_to_number.values().copied().max().unwrap_or(0))
    }

    fn block_number(&self, hash: BlockHash) -> Result<Option<BlockNumber>, ProviderError> {
        Ok(self.hash_to_number.get(&hash).copied())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_basic() -> eyre::Result<()> {
        let number1 = 0x11;
        let hash1 = BlockHash::random();

        let number2 = 0x12;
        let hash2 = BlockHash::random();

        let store = MockBlockNumReader::new()
            .with_block(hash1, number1)
            .with_block(hash2, number2);

        assert_eq!(store.best_block_number()?, number2);
        assert_eq!(store.last_block_number()?, number2);
        assert_eq!(store.block_number(hash1)?, Some(number1));
        assert_eq!(store.block_number(hash2)?, Some(number2));

        assert_eq!(store.block_hash(number1)?, Some(hash1));
        assert_eq!(store.block_hash(number2)?, Some(hash2));

        Ok(())
    }
}
