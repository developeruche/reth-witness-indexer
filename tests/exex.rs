//! Integration tests for the `ExEx` (`WitnessIndexer`) behavior.
//!
//! These tests verify the database operations that result from the indexer's
//! commit and revert handlers. Since full E2E testing with actual witness
//! extraction requires the complete reth node infrastructure, we focus on
//! testing the database state transitions that would occur.
//!
//! ## Test Categories
//!
//! 1. **Revert Logic**: Verify that reverting blocks deletes witnesses and updates chain tip
//! 2. **Commit Logic**: Verify that committing blocks stores witnesses and updates chain tip
//! 3. **`start_block` Behavior**: Verify that blocks before `start_block` are ignored

use std::sync::Arc;

use alloy_eips::BlockNumHash;
use alloy_primitives::B256;
use reth_witness_indexer_lib::db::{Database, test_utils::create_test_witness};

mod common;
use common::mock_db::MockDb;

// =============================================================================
// Revert Handler Logic Tests
// =============================================================================

/// Test: Reverting a range of blocks deletes their witnesses.
///
/// Simulates `handle_revert` behavior: when blocks are reverted, their witnesses
/// should be deleted from the database.
#[tokio::test]
async fn test_revert_deletes_block_range() -> eyre::Result<()> {
    let db = Arc::new(MockDb::new());

    // Pre-populate DB with witnesses for blocks 1-10
    for i in 1..=10 {
        let num_hash = BlockNumHash {
            number: i,
            hash: B256::random(),
        };
        db.insert(num_hash, create_test_witness()?).await?;
    }
    db.update_oldest_block(1).await?;
    db.update_latest_block(BlockNumHash {
        number: 10,
        hash: B256::random(),
    })
    .await?;

    assert_eq!(db.witness_count(), 10);

    // Simulate revert of blocks 6-10 (as handle_revert would do)
    db.delete_range(6..=10).await?;

    // Verify blocks 1-5 remain, 6-10 are deleted
    assert!(db.has_witness(1), "Block 1 should remain");
    assert!(db.has_witness(5), "Block 5 should remain");
    assert!(!db.has_witness(6), "Block 6 should be deleted");
    assert!(!db.has_witness(10), "Block 10 should be deleted");
    assert_eq!(db.witness_count(), 5);

    Ok(())
}

/// Test: Reverting blocks updates the chain tip to the parent of the first reverted block.
///
/// After revert, `latest_block` should point to the block before the reverted range.
#[tokio::test]
async fn test_revert_updates_chain_tip() -> eyre::Result<()> {
    let db = Arc::new(MockDb::new());

    // Simulate having indexed blocks 1-10
    let parent_hash = B256::random(); // Hash of block 5's parent (block 4)
    for i in 1..=10 {
        let num_hash = BlockNumHash {
            number: i,
            hash: B256::random(),
        };
        db.insert(num_hash, create_test_witness()?).await?;
    }
    db.update_latest_block(BlockNumHash {
        number: 10,
        hash: B256::random(),
    })
    .await?;

    // Simulate revert of blocks 6-10
    db.delete_range(6..=10).await?;

    // Update chain tip to block 5 (parent of first reverted block 6)
    let new_tip = BlockNumHash {
        number: 5,
        hash: parent_hash,
    };
    db.update_latest_block(new_tip).await?;

    // Verify chain tip is updated
    let latest = db.get_latest_block().await?.unwrap();
    assert_eq!(latest.number, 5);
    assert_eq!(latest.hash, parent_hash);

    Ok(())
}

/// Test: Reverting all blocks results in empty database.
#[tokio::test]
async fn test_revert_all_blocks() -> eyre::Result<()> {
    let db = Arc::new(MockDb::new());

    // Pre-populate DB with witnesses for blocks 1-5
    for i in 1..=5 {
        let num_hash = BlockNumHash {
            number: i,
            hash: B256::random(),
        };
        db.insert(num_hash, create_test_witness()?).await?;
    }

    // Revert all blocks
    db.delete_range(1..=5).await?;
    db.update_latest_block(BlockNumHash::default()).await?;

    assert_eq!(db.witness_count(), 0);
    assert_eq!(
        db.get_latest_block().await?.unwrap(),
        BlockNumHash::default()
    );

    Ok(())
}

/// Test: Reverting a single block.
#[tokio::test]
async fn test_revert_single_block() -> eyre::Result<()> {
    let db = Arc::new(MockDb::new());

    // Pre-populate DB with witnesses for blocks 1-5
    for i in 1..=5 {
        let num_hash = BlockNumHash {
            number: i,
            hash: B256::random(),
        };
        db.insert(num_hash, create_test_witness()?).await?;
    }

    // Revert only block 5
    db.delete(5).await?;

    assert_eq!(db.witness_count(), 4);
    assert!(db.has_witness(4));
    assert!(!db.has_witness(5));

    Ok(())
}

// =============================================================================
// Commit Handler Logic Tests
// =============================================================================

/// Test: Committing blocks stores witnesses in the database.
///
/// Simulates `handle_commit` behavior: for each committed block, a witness
/// is stored with the block's `num_hash`.
#[tokio::test]
async fn test_commit_stores_witnesses() -> eyre::Result<()> {
    let db = Arc::new(MockDb::new());

    // Simulate committing blocks 1-5
    for i in 1..=5 {
        let num_hash = BlockNumHash {
            number: i,
            hash: B256::random(),
        };
        let witness = create_test_witness()?;
        db.insert(num_hash, witness).await?;
    }

    // Verify all witnesses are stored
    assert_eq!(db.witness_count(), 5);
    for i in 1..=5 {
        assert!(db.has_witness(i), "Block {} should have witness", i);
    }

    Ok(())
}

/// Test: Committing blocks updates the chain tip to the last committed block.
#[tokio::test]
async fn test_commit_updates_chain_tip() -> eyre::Result<()> {
    let db = Arc::new(MockDb::new());
    let tip_hash = B256::random();

    // Simulate committing blocks 1-5
    for i in 1..=4 {
        let num_hash = BlockNumHash {
            number: i,
            hash: B256::random(),
        };
        db.insert(num_hash, create_test_witness()?).await?;
    }

    // Commit block 5 as the tip
    let tip = BlockNumHash {
        number: 5,
        hash: tip_hash,
    };
    db.insert(tip, create_test_witness()?).await?;
    db.update_latest_block(tip).await?;

    // Verify chain tip
    let latest = db
        .get_latest_block()
        .await?
        .expect("latest block should exist after update");
    assert_eq!(latest.number, 5);
    assert_eq!(latest.hash, tip_hash);

    Ok(())
}

/// Test: Committing blocks in sequence maintains correct chain tip.
#[tokio::test]
async fn test_commit_sequence_maintains_tip() -> eyre::Result<()> {
    let db = Arc::new(MockDb::new());

    // Simulate committing blocks one by one (like real chain progression)
    for i in 1..=10 {
        let hash = B256::random();
        let num_hash = BlockNumHash { number: i, hash };
        db.insert(num_hash, create_test_witness()?).await?;
        db.update_latest_block(num_hash).await?;

        // After each commit, chain tip should be the latest block
        let latest = db
            .get_latest_block()
            .await?
            .expect("latest block should exist");
        assert_eq!(latest.number, i);
        assert_eq!(latest.hash, hash);
    }

    Ok(())
}

// =============================================================================
// start_block Configuration Tests
// =============================================================================

/// Test: Blocks before `start_block` should be ignored during indexing.
///
/// This simulates the behavior where the indexer is configured with a `start_block`
/// and should not index blocks before that number.
#[tokio::test]
async fn test_start_block_skips_earlier_blocks() -> eyre::Result<()> {
    let db = Arc::new(MockDb::new());
    let start_block: u64 = 5;

    // Simulate receiving a chain notification with blocks 1-10
    // But only blocks >= start_block should be indexed
    for i in 1..=10 {
        // In real implementation, blocks before start_block would be skipped
        // Here we simulate the filtering logic
        if i >= start_block {
            let num_hash = BlockNumHash {
                number: i,
                hash: B256::random(),
            };
            db.insert(num_hash, create_test_witness()?).await?;
        }
    }

    // Verify only blocks 5-10 are indexed
    assert_eq!(db.witness_count(), 6);
    assert!(!db.has_witness(1));
    assert!(!db.has_witness(4));
    assert!(db.has_witness(5));
    assert!(db.has_witness(10));

    Ok(())
}

/// Test: `start_block` at genesis (0) indexes all blocks.
#[tokio::test]
async fn test_start_block_zero_indexes_all() -> eyre::Result<()> {
    let db = Arc::new(MockDb::new());
    let start_block: u64 = 0;

    // All blocks should be indexed when start_block is 0
    for i in 1..=5 {
        if i > start_block {
            let num_hash = BlockNumHash {
                number: i,
                hash: B256::random(),
            };
            db.insert(num_hash, create_test_witness()?).await?;
        }
    }

    assert_eq!(db.witness_count(), 5);

    Ok(())
}

/// Test: `start_block` equals first block in notification.
#[tokio::test]
async fn test_start_block_equals_first_block() -> eyre::Result<()> {
    let db = Arc::new(MockDb::new());
    let start_block: u64 = 5;

    // Notification starts exactly at start_block
    for i in 5..=10 {
        if i >= start_block {
            let num_hash = BlockNumHash {
                number: i,
                hash: B256::random(),
            };
            db.insert(num_hash, create_test_witness()?).await?;
        }
    }

    assert_eq!(db.witness_count(), 6);
    assert!(db.has_witness(5));

    Ok(())
}

/// Test: `start_block` higher than all blocks in notification (no indexing).
#[tokio::test]
async fn test_start_block_higher_than_chain() -> eyre::Result<()> {
    let db = Arc::new(MockDb::new());
    let start_block: u64 = 100;

    // Notification has blocks 1-10, but start_block is 100
    for i in 1..=10 {
        if i >= start_block {
            let num_hash = BlockNumHash {
                number: i,
                hash: B256::random(),
            };
            db.insert(num_hash, create_test_witness()?).await?;
        }
    }

    // Nothing should be indexed
    assert_eq!(db.witness_count(), 0);

    Ok(())
}

// =============================================================================
// Combined Scenarios
// =============================================================================

/// Test: Commit followed by partial revert.
///
/// Simulates a reorg scenario where some blocks are reverted after being committed.
#[tokio::test]
async fn test_commit_then_partial_revert() -> eyre::Result<()> {
    let db = Arc::new(MockDb::new());

    // Commit blocks 1-10
    for i in 1..=10 {
        let num_hash = BlockNumHash {
            number: i,
            hash: B256::random(),
        };
        db.insert(num_hash, create_test_witness()?).await?;
    }
    db.update_latest_block(BlockNumHash {
        number: 10,
        hash: B256::random(),
    })
    .await?;

    assert_eq!(db.witness_count(), 10);

    // Reorg: revert blocks 8-10
    db.delete_range(8..=10).await?;
    db.update_latest_block(BlockNumHash {
        number: 7,
        hash: B256::random(),
    })
    .await?;

    assert_eq!(db.witness_count(), 7);
    assert!(db.has_witness(7));
    assert!(!db.has_witness(8));

    // Commit new blocks 8-12 on the new fork
    for i in 8..=12 {
        let num_hash = BlockNumHash {
            number: i,
            hash: B256::random(),
        };
        db.insert(num_hash, create_test_witness()?).await?;
    }
    db.update_latest_block(BlockNumHash {
        number: 12,
        hash: B256::random(),
    })
    .await?;

    assert_eq!(db.witness_count(), 12);
    assert_eq!(
        db.get_latest_block()
            .await?
            .expect("latest block should exist")
            .number,
        12
    );

    Ok(())
}

/// Test: Deep reorg that reverts to earlier than current `start_block`.
#[tokio::test]
async fn test_deep_reorg() -> eyre::Result<()> {
    let db = Arc::new(MockDb::new());

    // Initial state: blocks 1-20 indexed
    for i in 1..=20 {
        let num_hash = BlockNumHash {
            number: i,
            hash: B256::random(),
        };
        db.insert(num_hash, create_test_witness()?).await?;
    }
    db.update_oldest_block(1).await?;
    db.update_latest_block(BlockNumHash {
        number: 20,
        hash: B256::random(),
    })
    .await?;

    // Deep reorg: revert all the way back to block 5
    db.delete_range(6..=20).await?;
    db.update_latest_block(BlockNumHash {
        number: 5,
        hash: B256::random(),
    })
    .await?;

    assert_eq!(db.witness_count(), 5);
    assert_eq!(
        db.get_latest_block()
            .await?
            .expect("latest block should exist")
            .number,
        5
    );

    Ok(())
}

/// Test: Interleaved commits and reverts (simulating real chain dynamics).
#[tokio::test]
async fn test_interleaved_commits_and_reverts() -> eyre::Result<()> {
    let db = Arc::new(MockDb::new());

    // Commit blocks 1-5
    for i in 1..=5 {
        let num_hash = BlockNumHash {
            number: i,
            hash: B256::random(),
        };
        db.insert(num_hash, create_test_witness()?).await?;
    }
    assert_eq!(db.witness_count(), 5);

    // Revert block 5
    db.delete(5).await?;
    assert_eq!(db.witness_count(), 4);

    // Commit blocks 5-7 (new fork)
    for i in 5..=7 {
        let num_hash = BlockNumHash {
            number: i,
            hash: B256::random(),
        };
        db.insert(num_hash, create_test_witness()?).await?;
    }
    assert_eq!(db.witness_count(), 7);

    // Revert blocks 6-7
    db.delete_range(6..=7).await?;
    assert_eq!(db.witness_count(), 5);

    // Final commit: blocks 6-10
    for i in 6..=10 {
        let num_hash = BlockNumHash {
            number: i,
            hash: B256::random(),
        };
        db.insert(num_hash, create_test_witness()?).await?;
    }
    db.update_latest_block(BlockNumHash {
        number: 10,
        hash: B256::random(),
    })
    .await?;

    assert_eq!(db.witness_count(), 10);
    assert_eq!(
        db.get_latest_block()
            .await?
            .expect("latest block should exist")
            .number,
        10
    );

    Ok(())
}
