use std::{sync::Arc, time::Duration};

use alloy_primitives::BlockNumber;
use tokio::sync::mpsc;

use crate::db::Database;

/// The default interval to periodically prune witness database.
const DEFAULT_PRUNING_INTERVAL: u64 = 3600;

/// The default number of recent blocks to maintain witnesses for.
const DEFAULT_PRUNING_N_RECENT: u64 = 256;

/// CLI arguments to configure [`Pruner`].
#[derive(Debug, Clone, clap::Args)]
pub struct PrunerCliArgs {
    /// Boolean to indicate whether or not to use events via [`mpsc::Receiver`] receiving block
    /// numbers.
    ///
    /// Refer [`PruningPolicy::EventDriven`].
    #[arg(
        long = "reth-witness-indexer.pruner.use-events",
        default_value_t = false
    )]
    use_events: bool,
    /// The interval (in seconds) to periodically prune witness database.
    #[arg(long = "reth-witness-indexer.pruner.interval", default_value_t = DEFAULT_PRUNING_INTERVAL)]
    interval: u64,
    /// The number of recent blocks for which we preserve witnesses in case [`PruningPolicy::Periodic`]
    /// is used.
    #[arg(long = "reth-witness-indexer.pruner.n_recent", default_value_t = DEFAULT_PRUNING_N_RECENT)]
    n_recent: u64,
}

impl Default for PrunerCliArgs {
    fn default() -> Self {
        Self {
            use_events: false,
            interval: DEFAULT_PRUNING_INTERVAL,
            n_recent: DEFAULT_PRUNING_N_RECENT,
        }
    }
}

impl PrunerCliArgs {
    /// Consumes the CLI args and converts them into [`PrunerConfig`].
    pub const fn into_config(self, rx: Option<mpsc::Receiver<BlockNumber>>) -> PrunerConfig {
        PrunerConfig {
            rx,
            interval: self.interval,
            n_recent: self.n_recent,
        }
    }
}

/// Configuration for the [`Pruner`].
#[derive(Debug)]
pub struct PrunerConfig {
    /// An optional receiver for the block number.
    ///
    /// Refer [`PruningPolicy::EventDriven`].
    rx: Option<mpsc::Receiver<BlockNumber>>,
    /// The interval to periodically prune.
    ///
    /// Refer [`PruningPolicy::Periodic`].
    interval: u64,
    /// The number of recent blocks to preserve witnesses for in case of [`PruningPolicy::Periodic`].
    n_recent: u64,
}

impl Default for PrunerConfig {
    fn default() -> Self {
        Self {
            rx: None,
            interval: DEFAULT_PRUNING_INTERVAL,
            n_recent: DEFAULT_PRUNING_N_RECENT,
        }
    }
}

impl PrunerConfig {
    /// Returns a pruner configuration for a periodic pruner.
    pub const fn periodic(interval: Duration, n_recent: u64) -> Self {
        Self {
            rx: None,
            interval: interval.as_secs(),
            n_recent,
        }
    }

    /// Returns a pruner configuration for a event-driven pruner.
    pub fn event_driven(rx: mpsc::Receiver<BlockNumber>) -> Self {
        Self {
            rx: Some(rx),
            ..Default::default()
        }
    }

    /// Consumes the config and builds the [Pruner].
    pub fn build(self) -> eyre::Result<Pruner> {
        if self.rx.is_none() {
            return Ok(Pruner::periodic(
                Duration::from_secs(self.interval),
                self.n_recent,
            ));
        }

        let Some(rx) = self.rx else {
            return Err(eyre::eyre!(
                "reth-witness-indexer.pruner.use_events=true requires a receiver"
            ));
        };

        Ok(Pruner::event_driven(rx))
    }
}

/// Strategy for pruning old witnesses from the database.
#[derive(Debug)]
pub(super) enum PruningPolicy {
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
#[derive(Debug)]
pub struct Pruner {
    policy: PruningPolicy,
}

impl Pruner {
    /// Returns a pruner with [`PruningPolicy::EventDriven`].
    pub const fn event_driven(rx: mpsc::Receiver<BlockNumber>) -> Self {
        Self {
            policy: PruningPolicy::EventDriven { rx },
        }
    }

    /// Returns a pruner with [`PruningPolicy::Periodic`].
    pub const fn periodic(interval: Duration, n_recent: u64) -> Self {
        Self {
            policy: PruningPolicy::Periodic { interval, n_recent },
        }
    }
}

impl Pruner {
    /// Runs the pruner until the policy terminates (e.g., channel closes for [`PruningPolicy::EventDriven`]).
    pub async fn run(self, db: Arc<dyn Database>) -> eyre::Result<()> {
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
