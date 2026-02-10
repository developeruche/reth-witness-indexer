//! Integration tests for the [`Pruner`] module.
//!
//! Tests both event-driven and periodic pruning strategies.

use std::{sync::Arc, time::Duration};

use alloy_eips::BlockNumHash;
use reth_tasks::shutdown::signal;
use reth_witness_indexer::{
    db::{
        Database,
        test_utils::{create_num_hash, create_test_witness},
    },
    pruner::Pruner,
};
use tokio::sync::mpsc;

mod common;
use common::mock_db::MockDb;

/// Helper to populate the mock database with witnesses for a range of blocks.
async fn populate_db(
    db: &MockDb,
    range: std::ops::RangeInclusive<u64>,
) -> eyre::Result<BlockNumHash> {
    let mut last_num_hash = BlockNumHash::default();
    for i in range {
        let num_hash = create_num_hash(i);
        db.insert(num_hash, create_test_witness()?).await?;
        last_num_hash = num_hash;
    }
    Ok(last_num_hash)
}

// =============================================================================
// Event-Driven Pruning Tests
// =============================================================================

/// Test: Event-driven pruning deletes witnesses up to the received block number.
#[tokio::test]
async fn test_event_driven_pruning() -> eyre::Result<()> {
    let db = Arc::new(MockDb::new());

    // Insert witnesses for blocks 1-10
    let latest = populate_db(&db, 1..=10).await?;
    db.update_oldest_block(1).await?;
    db.update_latest_block(latest).await?;
    assert_eq!(db.witness_count(), 10);

    // Create event-driven pruner
    let (tx, rx) = mpsc::channel(1);
    let pruner = Pruner::event_driven(rx);

    // Spawn pruner
    let db_clone = Arc::clone(&db);
    let (shutdown_trigger, shutdown) = signal();
    let pruner_handle =
        tokio::spawn(async move { pruner.run_until_shutdown(db_clone, shutdown).await });

    // Send prune signal for block 5
    tx.send(5).await?;

    // Give pruner time to process
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Verify blocks 1-5 are deleted, 6-10 remain
    assert_eq!(db.witness_count(), 5);
    for num in 1..=5 {
        assert!(!db.has_witness(num), "Block {num} should be pruned");
    }
    for num in 6..=10 {
        assert!(db.has_witness(num), "Block {num} should be preserved");
    }

    // Send shutdown signal to stop pruner
    drop(shutdown_trigger);
    let _ = pruner_handle.await;

    Ok(())
}

/// Test: Event-driven pruning is a no-op when block number is below oldest.
#[tokio::test]
async fn test_event_driven_no_op() -> eyre::Result<()> {
    let db = Arc::new(MockDb::new());

    let latest = populate_db(&db, 5..=10).await?;
    db.update_oldest_block(5).await?;
    db.update_latest_block(latest).await?;
    assert_eq!(db.witness_count(), 6);

    let (tx, rx) = mpsc::channel(1);
    let pruner = Pruner::event_driven(rx);

    let db_clone = Arc::clone(&db);
    let (shutdown_trigger, shutdown) = signal();
    let pruner_handle =
        tokio::spawn(async move { pruner.run_until_shutdown(db_clone, shutdown).await });

    // Send prune signal for block 3 (below oldest=5)
    tx.send(3).await?;
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Verify nothing was pruned
    assert_eq!(db.witness_count(), 6);
    assert!(db.has_witness(5));
    assert_eq!(
        db.get_oldest_block()
            .await?
            .expect("oldest block should exist"),
        5
    );

    drop(shutdown_trigger);
    let _ = pruner_handle.await;

    Ok(())
}

/// Test: Event-driven pruning
///
/// - handles multiple sequential prune signals.
/// - `oldest_block` is updated.
#[tokio::test]
async fn test_event_driven_multiple_signals() -> eyre::Result<()> {
    let db = Arc::new(MockDb::new());

    let latest = populate_db(&db, 1..=20).await?;
    db.update_oldest_block(1).await?;
    db.update_latest_block(latest).await?;

    let (tx, rx) = mpsc::channel(5);
    let pruner = Pruner::event_driven(rx);

    let db_clone = Arc::clone(&db);
    let (shutdown_trigger, shutdown) = signal();
    let pruner_handle =
        tokio::spawn(async move { pruner.run_until_shutdown(db_clone, shutdown).await });

    // Send multiple prune signals
    //
    // Verify cumulative pruning: blocks 1-5 should be gone
    tx.send(5).await?;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!db.has_witness(5));
    assert!(db.has_witness(6));
    assert_eq!(db.witness_count(), 15);
    assert_eq!(
        db.get_oldest_block()
            .await?
            .expect("oldest block should exist"),
        6
    );

    // Verify cumulative pruning: blocks 1-10 should be gone
    tx.send(10).await?;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!db.has_witness(10));
    assert!(db.has_witness(11));
    assert_eq!(db.witness_count(), 10);
    assert_eq!(
        db.get_oldest_block()
            .await?
            .expect("oldest block should exist"),
        11
    );

    // Verify cumulative pruning: blocks 1-15 should be gone
    tx.send(15).await?;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!db.has_witness(15));
    assert!(db.has_witness(16));
    assert_eq!(db.witness_count(), 5);
    assert_eq!(
        db.get_oldest_block()
            .await?
            .expect("oldest block should exist"),
        16
    );

    drop(shutdown_trigger);
    let _ = pruner_handle.await;

    Ok(())
}

// =============================================================================
// Periodic Pruning Tests
// =============================================================================

/// Test: Periodic pruning keeps only `n_recent` blocks.
#[tokio::test]
async fn test_periodic_pruning_keeps_n_recent() -> eyre::Result<()> {
    let db = Arc::new(MockDb::new());

    // Insert witnesses for blocks 1-100
    let latest = populate_db(&db, 1..=100).await?;
    db.update_oldest_block(1).await?;
    db.update_latest_block(latest).await?;

    // Create periodic pruner: very short interval for testing, keep 10 recent blocks
    let pruner = Pruner::periodic(Duration::from_millis(10), 10);

    let db_clone = Arc::clone(&db);
    let (shutdown_trigger, shutdown) = signal();
    let pruner_handle =
        tokio::spawn(async move { pruner.run_until_shutdown(db_clone, shutdown).await });

    // Wait for the pruner to execute (slightly longer than the interval)
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Verify only blocks 91-100 remain (n_recent = 10, latest = 100)
    // prune_up_to = 100 - 10 = 90, so blocks 1-90 should be pruned
    assert!(!db.has_witness(90), "Block 90 should be pruned");
    assert!(db.has_witness(91), "Block 91 should remain");
    assert!(db.has_witness(100), "Block 100 should remain");
    assert_eq!(db.witness_count(), 10);

    // Send shutdown signal to stop pruner
    drop(shutdown_trigger);
    let _ = pruner_handle.await;

    Ok(())
}

/// Test: Periodic pruning is a no-op when fewer than `n_recent` blocks exist.
#[tokio::test]
async fn test_periodic_pruning_no_op() -> eyre::Result<()> {
    let db = Arc::new(MockDb::new());

    // Only 5 blocks, but we want to keep 10
    let latest = populate_db(&db, 1..=5).await?;
    db.update_oldest_block(1).await?;
    db.update_latest_block(latest).await?;

    let pruner = Pruner::periodic(Duration::from_millis(10), 10);

    let db_clone = Arc::clone(&db);
    let (shutdown_trigger, shutdown) = signal();
    let pruner_handle =
        tokio::spawn(async move { pruner.run_until_shutdown(db_clone, shutdown).await });

    // Wait for the pruner to execute
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Nothing should be pruned since latest (5) - n_recent (10) = -5 < oldest (1)
    assert_eq!(db.witness_count(), 5);
    assert_eq!(
        db.get_oldest_block()
            .await?
            .expect("oldest block should exist"),
        1
    );

    drop(shutdown_trigger);
    let _ = pruner_handle.await;

    Ok(())
}

/// Test: Periodic pruning:
///
/// - runs multiple times at each interval.
/// - updates `oldest_block`.
#[tokio::test]
async fn test_periodic_pruning_multiple_intervals() -> eyre::Result<()> {
    let db = Arc::new(MockDb::new());

    let latest = populate_db(&db, 1..=100).await?;
    db.update_oldest_block(1).await?;
    db.update_latest_block(latest).await?;

    // Keep 30 recent blocks, check every 20ms
    let pruner = Pruner::periodic(Duration::from_millis(20), 30);

    let db_clone = Arc::clone(&db);
    let (shutdown_trigger, shutdown) = signal();
    let pruner_handle =
        tokio::spawn(async move { pruner.run_until_shutdown(db_clone, shutdown).await });

    // Wait for the first prune
    tokio::time::sleep(Duration::from_millis(50)).await;

    // After first prune: blocks 1-70 deleted, 71-100 remain
    assert_eq!(db.witness_count(), 30);
    assert_eq!(
        db.get_oldest_block()
            .await?
            .expect("oldest block should exist"),
        71
    );

    // Simulate new blocks arriving
    let latest = populate_db(&db, 101..=110).await?;
    db.update_latest_block(latest).await?;

    // Wait for the second prune
    tokio::time::sleep(Duration::from_millis(50)).await;

    // After second prune: prune_up_to = 110 - 30 = 80
    // Blocks 71-80 should be pruned, 81-110 remain
    assert_eq!(db.witness_count(), 30);
    assert_eq!(
        db.get_oldest_block()
            .await?
            .expect("oldest block should exist"),
        81
    );

    drop(shutdown_trigger);
    let _ = pruner_handle.await;

    Ok(())
}
