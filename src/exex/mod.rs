//! Execution Extension (ExEx) for indexing execution witnesses.
//!
//! This module provides [`WitnessIndexer`], a reth ExEx that listens to chain state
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
use alloy_primitives::BlockNumber;
use alloy_rlp::Encodable;
use alloy_rpc_types_debug::ExecutionWitness;
use futures_util::TryStreamExt;
use reth_evm::execute::Executor;
use reth_execution_types::Chain;
use reth_exex::{ExExContext, ExExEvent};
use reth_node_api::{ConfigureEvm, FullNodeComponents, NodePrimitives, NodeTypes};
use reth_node_core::primitives::RecoveredBlock;
use reth_revm::{State, database::StateProviderDatabase, witness::ExecutionWitnessRecord};
use reth_storage_api::{HeaderProvider, StateProviderFactory};
use tokio::sync::mpsc;

use crate::db::Database;

mod pruner;
pub use pruner::Pruner;

/// Execution Extension that indexes execution witnesses for each block.
///
/// Listens to chain notifications from the reth node and:
/// - Removes witnesses when blocks are reverted
/// - Stores witnesses for newly committed blocks
///
/// Use the builder methods to configure optional pruning before calling [`run`](Self::run).
pub struct WitnessIndexer<Node: FullNodeComponents, Db> {
    ctx: ExExContext<Node>,
    db: Arc<Db>,
    chain_tip: BlockNumHash,
    pruner: Option<Pruner>,
}

impl<Node: FullNodeComponents, Db> WitnessIndexer<Node, Db> {
    /// Creates a new witness indexer with the given ExEx context and database.
    pub async fn new(ctx: ExExContext<Node>, db: Arc<Db>) -> eyre::Result<Self> {
        Ok(Self {
            ctx,
            db,
            chain_tip: BlockNumHash::default(),
            pruner: None,
        })
    }

    /// Configures the tip to start indexing from.
    ///
    /// The default `chain_tip` is `BlockNumHash::default()`. If set to a different value, this
    /// value will be used irrespective of the `latest_block` recovered from database.
    ///
    /// - Set `chain_tip` to forcefully start indexing from configured `chain_tip`
    /// - Do not set `chain_tip` to:
    ///     - Start indexing from database recovered tip
    ///     - Indexing from genesis
    pub fn with_chain_tip(mut self, chain_tip: BlockNumHash) -> Self {
        self.chain_tip = chain_tip;
        self
    }

    /// Configures event-driven pruning via the given channel.
    ///
    /// See [`PruningPolicy::EventDriven`] for details.
    pub fn with_pruner_event_driven(mut self, rx: mpsc::Receiver<BlockNumber>) -> Self {
        self.pruner = Some(Pruner::event_driven(rx));
        self
    }

    /// Configures periodic pruning to retain only the `n_recent` most recent blocks.
    ///
    /// See [`PruningPolicy::Periodic`] for details.
    pub fn with_pruner_periodic(mut self, interval: Duration, n_recent: u64) -> Self {
        self.pruner = Some(Pruner::periodic(interval, n_recent));
        self
    }
}

impl<Node: FullNodeComponents, Db: Database> WitnessIndexer<Node, Db> {
    /// Runs the indexer, processing chain notifications indefinitely.
    ///
    /// This method:
    /// 1. Restores chain tip from database and notifies the node
    /// 2. Spawns the pruner task if configured
    /// 3. Enters the main loop processing commit/revert notifications
    pub async fn run(mut self) -> eyre::Result<()> {
        // Start indexing (in the following order) from:
        // - `chain_tip` if configured
        // - DB recovered chain tip
        if self.chain_tip == BlockNumHash::default() {
            self.chain_tip = self.db.get_latest_block().await?;
        }
        if self.chain_tip.number > 0 {
            self.ctx
                .events
                .send(ExExEvent::FinishedHeight(self.chain_tip))?;
        }

        if let Some(pruner) = self.pruner.take() {
            let db = Arc::clone(&self.db);

            self.ctx.components.task_executor().spawn(async move {
                if let Err(e) = pruner.run(db).await {
                    println!("pruner err={e}");
                }
            });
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
        self.db.delete_range(chain.range()).await?;

        let first_reverted = chain
            .headers()
            .next()
            .expect("Chain should have at least one block");
        self.chain_tip = BlockNumHash {
            number: first_reverted.number().saturating_sub(1),
            hash: first_reverted.parent_hash(),
        };
        self.db.update_latest_block(self.chain_tip).await?;

        Ok(())
    }

    /// Handles a chain commit by extracting and storing witnesses for all new blocks.
    async fn handle_commit(
        &mut self,
        chain: &Arc<Chain<<Node::Types as NodeTypes>::Primitives>>,
    ) -> eyre::Result<()> {
        for block in chain.blocks_iter() {
            let witness = self.extract_witness(block).await?;
            self.db.insert(block.num_hash(), witness).await?;
        }
        self.chain_tip = chain.tip().num_hash();
        self.db.update_latest_block(self.chain_tip).await?;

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
        let headers = if cfg!(feature = "with-headers") {
            let smallest = match lowest_block_number {
                Some(smallest) => smallest,
                None => block.number().saturating_sub(1),
            };
            let range = smallest..block.number();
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
