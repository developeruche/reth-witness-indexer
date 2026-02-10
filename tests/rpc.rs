//! Integration tests for the RPC module.
//!
//! Tests the [`IndexedWitnessRpcApiServer`] implementation with mock provider and database.

use std::sync::Arc;

use alloy_eips::BlockNumberOrTag;
use alloy_primitives::BlockHash;
use reth_witness_indexer_lib::{
    db::{
        Database,
        test_utils::{create_num_hash, create_test_witness},
    },
    rpc::{IndexedWitnessRpcApiServer, WitnessServiceRpc},
};

mod common;
use common::{mock_db::MockDb, mock_provider::MockBlockNumReader};

/// Test: Returns witness when available by block number.
#[tokio::test]
async fn test_witness_by_number_found() -> eyre::Result<()> {
    let db = Arc::new(MockDb::new());

    // Insert a witness at block 42
    let num_hash = create_num_hash(42);
    let witness = create_test_witness()?;
    db.insert(num_hash, witness.clone()).await?;

    let provider = MockBlockNumReader::new();
    let rpc = WitnessServiceRpc::new(provider, db);

    // Query by number
    let result = rpc
        .indexed_witness_by_number(BlockNumberOrTag::Number(42))
        .await;

    assert!(result.is_ok(), "Expected success, got {:?}", result);
    assert_eq!(result.unwrap(), witness);

    Ok(())
}

/// Test: Returns error when witness not found by number.
#[tokio::test]
async fn test_witness_by_number_not_found() -> eyre::Result<()> {
    let db = Arc::new(MockDb::new());
    let provider = MockBlockNumReader::new();
    let rpc = WitnessServiceRpc::new(provider, db);

    // Query non-existent block
    let result = rpc
        .indexed_witness_by_number(BlockNumberOrTag::Number(999))
        .await;
    assert!(result.is_err());

    // Verify error code is WITNESS_NOT_FOUND (-32000)
    let err = result.unwrap_err();
    assert_eq!(
        err.code(),
        -32000,
        "Expected WITNESS_NOT_FOUND_CODE (-32000)"
    );

    Ok(())
}

/// Test: Returns error for block tags (latest, pending, etc.).
#[tokio::test]
async fn test_witness_by_tag_unsupported() -> eyre::Result<()> {
    let db = Arc::new(MockDb::new());
    let provider = MockBlockNumReader::new();
    let rpc = WitnessServiceRpc::new(provider, db);

    // Query with "latest"/"pending"/"earliest"/"finalized" tags
    for tag in [
        BlockNumberOrTag::Latest,
        BlockNumberOrTag::Pending,
        BlockNumberOrTag::Earliest,
        BlockNumberOrTag::Finalized,
        BlockNumberOrTag::Safe,
    ] {
        let result = rpc.indexed_witness_by_number(tag).await;
        assert!(result.is_err());

        // Verify error code is INVALID_PARAMS (-32602)
        let err = result.unwrap_err();
        assert_eq!(err.code(), -32602, "Expected INVALID_PARAMS_CODE (-32602)");
    }

    Ok(())
}

/// Test: Returns witness when available by block hash.
#[tokio::test]
async fn test_witness_by_hash() -> eyre::Result<()> {
    let db = Arc::new(MockDb::new());
    let witness = create_test_witness()?;

    // Insert a witness at block 42
    let num_hash = create_num_hash(42);
    db.insert(num_hash, witness.clone()).await?;

    // Provider maps hash -> number
    let provider = MockBlockNumReader::new().with_block(num_hash.hash, 42);
    let rpc = WitnessServiceRpc::new(provider, db);

    // Query by known hash
    let result = rpc.indexed_witness_by_block_hash(num_hash.hash).await;
    assert!(result.is_ok(), "Expected success, got {:?}", result);
    assert_eq!(result.unwrap(), witness);

    // Query by unknown hash
    let result = rpc.indexed_witness_by_block_hash(BlockHash::random()).await;
    assert!(result.is_err());
    assert_eq!(result.unwrap_err().code(), -32000);

    Ok(())
}

/// Test: Returns error when block exists in provider but witness not in DB.
#[tokio::test]
async fn test_witness_by_hash_witness_not_found() -> eyre::Result<()> {
    let db = Arc::new(MockDb::new());
    let num_hash = create_num_hash(42);

    // Provider knows about the block but DB doesn't have the witness
    let provider = MockBlockNumReader::new().with_block(num_hash.hash, 42);
    let rpc = WitnessServiceRpc::new(provider, db);

    let result = rpc.indexed_witness_by_block_hash(num_hash.hash).await;
    assert!(result.is_err());
    assert_eq!(result.unwrap_err().code(), -32000);

    Ok(())
}

/// Test: Returns correct witness when multiple blocks exist.
#[tokio::test]
async fn test_witness_multiple_blocks() -> eyre::Result<()> {
    let db = Arc::new(MockDb::new());

    let num_hash1 = create_num_hash(10);
    let num_hash2 = create_num_hash(20);
    let num_hash3 = create_num_hash(30);

    let witness1 = create_test_witness()?;
    let witness2 = create_test_witness()?;
    let witness3 = create_test_witness()?;

    // Insert witnesses
    db.insert(num_hash1, witness1.clone()).await?;
    db.insert(num_hash2, witness2.clone()).await?;
    db.insert(num_hash3, witness3.clone()).await?;

    // Provider knows about all blocks
    let provider = MockBlockNumReader::new()
        .with_block(num_hash1.hash, num_hash1.number)
        .with_block(num_hash2.hash, num_hash2.number)
        .with_block(num_hash3.hash, num_hash3.number);
    let rpc = WitnessServiceRpc::new(provider, db);

    // Query each number and verify correct witness is returned
    assert_eq!(
        rpc.indexed_witness_by_number(BlockNumberOrTag::Number(num_hash1.number))
            .await?,
        witness1
    );
    assert_eq!(
        rpc.indexed_witness_by_number(BlockNumberOrTag::Number(num_hash2.number))
            .await?,
        witness2
    );
    assert_eq!(
        rpc.indexed_witness_by_number(BlockNumberOrTag::Number(num_hash3.number))
            .await?,
        witness3
    );

    // Query each hash and verify correct witness is returned
    assert_eq!(
        rpc.indexed_witness_by_block_hash(num_hash1.hash).await?,
        witness1
    );
    assert_eq!(
        rpc.indexed_witness_by_block_hash(num_hash2.hash).await?,
        witness2
    );
    assert_eq!(
        rpc.indexed_witness_by_block_hash(num_hash3.hash).await?,
        witness3
    );

    Ok(())
}
