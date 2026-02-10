//! Execution Extension (`ExEx`) for indexing execution witnesses.
//!
//! This module provides [`WitnessIndexer`], a reth `ExEx` that listens to chain state
//! notifications and extracts execution witnesses for each committed block.
//!
//! ## Behavior
//!
//! 1. On startup, sends a [`FinishedHeight`](reth_exex::ExExEvent::FinishedHeight) event
//!    to inform the node of the indexer's current chain tip
//! 2. Optionally spawns a [`Pruner`] task to remove old witnesses
//! 3. Processes chain notifications:
//!    - **Revert**: Deletes witnesses for reverted blocks
//!    - **Commit**: Extracts and stores witnesses for new blocks

use std::{sync::Arc, time::Duration};

use alloy_consensus::BlockHeader;
use alloy_eips::BlockNumHash;
use alloy_primitives::{BlockNumber, Sealable};
use alloy_rlp::Encodable;
use alloy_rpc_types_debug::ExecutionWitness;
use futures_util::TryStreamExt;
use reth_chainspec::EthChainSpec;
use reth_evm::execute::Executor;
use reth_execution_types::Chain;
use reth_exex::{ExExContext, ExExEvent};
use reth_node_api::{ConfigureEvm, FullNodeComponents, NodePrimitives, NodeTypes};
use reth_node_core::primitives::RecoveredBlock;
use reth_provider::{BlockIdReader, BlockReaderIdExt};
use reth_revm::{State, database::StateProviderDatabase, witness::ExecutionWitnessRecord};
use reth_storage_api::{HeaderProvider, StateProviderFactory};
use reth_tracing::tracing::{debug, info, trace, warn};
use tokio::sync::mpsc;

use crate::{
    db::Database,
    pruner::{Pruner, PrunerConfig},
};

/// Configuration for the [`WitnessIndexer`].
#[derive(Debug, Default, clap::Parser)]
pub struct WitnessIndexerConfig {
    /// An optional block number to start indexing from.
    ///
    /// If some, the latest block from database will be ignored and indexing will start from this
    /// configured start block.
    #[arg(long = "reth-witness-indexer.start-block")]
    start_block: Option<BlockNumber>,
    /// Boolean to indicate whether or not to include ancestor headers in the execution witness.
    ///
    /// For more information refer [these docs][ref].
    ///
    /// [ref]: https://docs.rs/alloy-rpc-types-debug/latest/alloy_rpc_types_debug/struct.ExecutionWitness.html#structfield.headers
    #[arg(long = "reth-witness-indexer.include-headers", default_value_t = false)]
    include_headers: bool,
    /// An optional pre-built database instance.
    ///
    /// If provided, this takes precedence over [`Self::db`] configuration.
    #[clap(skip)]
    db: Option<Arc<dyn Database>>,
    /// Optional configuration for the indexer's pruner.
    #[command(flatten)]
    pruner: Option<PrunerConfig>,
}

impl WitnessIndexerConfig {
    /// Set the block number to start indexing from.
    pub const fn with_start_block(mut self, start_block: BlockNumber) -> Self {
        self.start_block = Some(start_block);
        self
    }

    /// Set a boolean to indicate whether or not to include ancestor headers in the execution
    /// witnesses.
    pub const fn with_headers(mut self, include: bool) -> Self {
        self.include_headers = include;
        self
    }

    /// Configure the indexer's [`Pruner`] with the [periodic
    /// policy][crate::pruner::PruningPolicy::Periodic].
    pub fn with_pruner_periodic(mut self, interval: Duration, n_recent: u64) -> Self {
        self.pruner = Some(PrunerConfig::periodic(interval, n_recent));
        self
    }

    /// Configure the indexer's [`Pruner`] with the [event-driven
    /// policy][crate::pruner::PruningPolicy::EventDriven].
    pub fn with_pruner_event_driven(mut self, rx: mpsc::Receiver<BlockNumber>) -> Self {
        self.pruner = Some(PrunerConfig::event_driven(rx));
        self
    }

    /// Set a pre-built database instance.
    ///
    /// When provided, this takes precedence over the database configuration,
    /// allowing the database to be shared with other components like RPC extensions.
    pub fn with_db(mut self, db: Arc<dyn Database>) -> Self {
        self.db = Some(db);
        self
    }
}

/// Execution Extension that indexes execution witnesses for each block.
///
/// Listens to chain notifications from the reth node and:
/// - Removes witnesses when blocks are reverted
/// - Stores witnesses for newly committed blocks
///
/// Use the builder methods to configure optional pruning before calling [`run`](Self::run).
#[derive(Debug)]
pub struct WitnessIndexer<Node: FullNodeComponents> {
    ctx: ExExContext<Node>,
    db: Arc<dyn Database>,
    chain_tip: BlockNumHash,
    pruner: Option<Pruner>,
    include_headers: bool,
}

impl<Node: FullNodeComponents> WitnessIndexer<Node> {
    /// Returns a new [`WitnessIndexer`] configured with the provided configuration.
    pub async fn new_with_config(
        ctx: ExExContext<Node>,
        config: WitnessIndexerConfig,
    ) -> eyre::Result<Self> {
        let db = config
            .db
            .ok_or_else(|| eyre::eyre!("config.db not setup"))?;

        let chain_tip = if let Some(number) = config.start_block {
            let hash = ctx
                .components
                .provider()
                .header_by_number(number)?
                .map(|header| header.hash_slow())
                .ok_or_else(|| eyre::eyre!("--start-block={number} not found in chain"))?;
            BlockNumHash { number, hash }
        } else {
            // If we have a latest block in the database, start from there.
            if let Some(latest_block) = db.get_latest_block().await? {
                latest_block
            // If not, try to get the latest block from the provider.
            } else if let Some(latest_header) = ctx.provider().latest_header()? {
                latest_header.num_hash()
            // If that fails, try to get the safe block from the provider.
            } else if let Some(safe_block) = ctx.provider().safe_block_num_hash()? {
                safe_block
            // If all else fails, start from the genesis block.
            } else {
                warn!(
                    target: "reth-witness-indexer::exex",
                    "no blocks found in database or provider, starting from genesis"
                );
                BlockNumHash {
                    number: 0,
                    hash: ctx.config.chain.genesis_header().hash_slow(),
                }
            }
        };

        let pruner = config.pruner.map(|config| config.build());

        Ok(Self {
            ctx,
            db,
            chain_tip,
            pruner,
            include_headers: config.include_headers,
        })
    }
}

impl<Node: FullNodeComponents> WitnessIndexer<Node> {
    /// Runs the indexer, processing chain notifications indefinitely.
    ///
    /// This method:
    /// 1. Restores chain tip from database and notifies the node
    /// 2. Spawns the pruner task if configured
    /// 3. Enters the main loop processing commit/revert notifications
    pub async fn run(mut self) -> eyre::Result<()> {
        debug!(
            target: "reth-witness-indexer::exex",
            block_number = self.chain_tip.number,
            block_hash = %self.chain_tip.hash,
            "starting witness indexer"
        );

        if self.chain_tip.number > 0 {
            self.ctx
                .events
                .send(ExExEvent::FinishedHeight(self.chain_tip))?;
        }

        if let Some(pruner) = self.pruner.take() {
            let db = Arc::clone(&self.db);

            self.ctx
                .components
                .task_executor()
                .spawn_critical_with_shutdown_signal(
                    "witness-indexer-pruner",
                    |shutdown| async move {
                        pruner.run_until_shutdown(db, shutdown).await;
                    },
                );
        }

        while let Some(notification) = self.ctx.notifications.try_next().await? {
            // Here we have the `old` chain that was reverted.
            if let Some(reverted_chain) = notification.reverted_chain() {
                self.handle_revert(&reverted_chain).await?;
            }

            // Here we have the `new` chain that has been committed.
            if let Some(committed_chain) = notification.committed_chain() {
                self.handle_commit(&committed_chain).await?;

                self.ctx
                    .events
                    .send(ExExEvent::FinishedHeight(committed_chain.tip().num_hash()))?;
            }
        }

        Ok(())
    }

    /// Handles a chain revert by deleting witnesses for all reverted blocks.
    async fn handle_revert(
        &mut self,
        chain: &Arc<Chain<<Node::Types as NodeTypes>::Primitives>>,
    ) -> eyre::Result<()> {
        let range = chain.range();
        info!(
            target: "reth-witness-indexer::exex",
            start_block = range.start(),
            end_block = range.end(),
            "handling chain revert"
        );

        self.db.delete_range(range).await?;

        let first_reverted = chain
            .headers()
            .next()
            .expect("Chain should have at least one block");
        self.chain_tip = BlockNumHash {
            number: first_reverted.number().saturating_sub(1),
            hash: first_reverted.parent_hash(),
        };
        self.db.update_latest_block(self.chain_tip).await?;

        debug!(
            target: "reth-witness-indexer::exex",
            block_number = self.chain_tip.number,
            block_hash = %self.chain_tip.hash,
            "chain tip updated after revert"
        );

        Ok(())
    }

    /// Handles a chain commit by extracting and storing witnesses for all new blocks.
    async fn handle_commit(
        &mut self,
        chain: &Arc<Chain<<Node::Types as NodeTypes>::Primitives>>,
    ) -> eyre::Result<()> {
        let range = chain.range();
        info!(
            target: "reth-witness-indexer::exex",
            start_block = range.start(),
            end_block = range.end(),
            "handling chain commit"
        );

        for block in chain.blocks_iter() {
            debug!(
                target: "reth-witness-indexer::exex",
                block_number = block.number(),
                block_hash = %block.hash(),
                "extracting witness for block"
            );
            let witness = self.extract_witness(block).await?;
            self.db.insert(block.num_hash(), witness).await?;
        }
        self.chain_tip = chain.tip().num_hash();
        self.db.update_latest_block(self.chain_tip).await?;

        debug!(
            target: "reth-witness-indexer::exex",
            block_number = self.chain_tip.number,
            block_hash = %self.chain_tip.hash,
            "chain tip updated after commit"
        );

        Ok(())
    }

    /// Extracts the execution witness for a block by re-executing it.
    ///
    /// This re-executes the block against the parent state to capture all accessed
    /// state, bytecodes, and storage keys needed for stateless validation.
    async fn extract_witness(
        &self,
        block: &RecoveredBlock<<<Node::Types as NodeTypes>::Primitives as NodePrimitives>::Block>,
    ) -> eyre::Result<ExecutionWitness> {
        // Get the state at the block's parent.
        let state_provider = self
            .ctx
            .components
            .provider()
            .state_by_block_hash(block.parent_hash())?;
        let db = StateProviderDatabase::new(&state_provider);

        // Create an executor with the node's config at that state.
        let executor = self.ctx.components.evm_config().executor(db);

        // Execute the current block and record state changes.
        let mut witness_record = ExecutionWitnessRecord::default();
        executor.execute_with_state_closure(block, |state: &State<_>| {
            witness_record.record_executed_state(state);
        })?;
        let ExecutionWitnessRecord {
            hashed_state,
            codes,
            keys,
            lowest_block_number,
        } = witness_record;
        let state = state_provider.witness(Default::default(), hashed_state)?;

        // If EIP-2935 is enabled the historical block hashes are already served from state.
        //
        // If not enabled, we fetch only from the smallest block accessed during block execution.
        //
        // [EIP-2935]: https://eips.ethereum.org/EIPS/eip-2935.
        let headers = if self.include_headers {
            let parent = block.number().saturating_sub(1);
            let smallest = match lowest_block_number {
                Some(smallest) => smallest,
                None => parent,
            };
            let range = smallest..=parent;
            trace!(
                target: "reth-witness-indexer::exex",
                smallest_block = range.start(),
                largest_block = range.end(),
                "fetching ancestral headers for witness"
            );
            self.ctx
                .components
                .provider()
                .headers_range(range)?
                .into_iter()
                .map(|header| {
                    let mut serialized_header = Vec::new();
                    header.encode(&mut serialized_header);
                    serialized_header.into()
                })
                .collect()
        } else {
            Default::default()
        };

        Ok(ExecutionWitness {
            state,
            codes,
            keys,
            headers,
        })
    }
}
