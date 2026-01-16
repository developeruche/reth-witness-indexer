use std::{sync::Arc, time::Duration};

use alloy_primitives::BlockNumber;
use tokio::sync::mpsc;

use crate::db::Database;

/// Strategy for pruning old witnesses from the database.
pub enum PruningPolicy {
    /// Prunes witnesses up to the block number received on the channel.
    ///
    /// Useful for zk-rollups where pruning is triggered when state is finalized on L1.
    EventDriven {
        /// Channel receiving block numbers to prune up to.
        rx: mpsc::Receiver<BlockNumber>,
    },
    /// Periodically prunes witnesses to retain only the most recent blocks.
    Periodic {
        /// How often to run the pruning check.
        interval: Duration,
        /// Number of recent blocks to keep.
        n_recent: u64,
    },
}

/// Background task that removes old witnesses according to a [`PruningPolicy`].
pub struct Pruner {
    policy: PruningPolicy,
}

impl Pruner {
    pub fn event_driven(rx: mpsc::Receiver<BlockNumber>) -> Self {
        Self {
            policy: PruningPolicy::EventDriven { rx },
        }
    }

    pub fn periodic(interval: Duration, n_recent: u64) -> Self {
        Self {
            policy: PruningPolicy::Periodic { interval, n_recent },
        }
    }
}

impl Pruner {
    /// Runs the pruner until the policy terminates (e.g., channel closes for [`PruningPolicy::EventDriven`]).
    pub async fn run<Db: Database>(self, db: Arc<Db>) -> eyre::Result<()> {
        let mut oldest = db.get_oldest_block().await?;

        match self.policy {
            PruningPolicy::EventDriven { mut rx } => {
                while let Some(block_number) = rx.recv().await {
                    if oldest <= block_number {
                        db.delete_range(oldest..=block_number).await?;
                        oldest = block_number.saturating_add(1);
                        db.update_oldest_block(oldest).await?;
                    }
                }
            }
            PruningPolicy::Periodic { interval, n_recent } => loop {
                tokio::time::sleep(interval).await;
                let latest = db.get_latest_block().await?.number;
                let prune_up_to = latest.saturating_sub(n_recent);
                if oldest < prune_up_to {
                    db.delete_range(oldest..=prune_up_to).await?;
                    oldest = prune_up_to.saturating_add(1);
                    db.update_oldest_block(oldest).await?;
                }
            },
        }

        Ok(())
    }
}
