use std::{path::Path, sync::Arc};

use alloy_consensus::BlockHeader;
use alloy_eips::{BlockNumHash, BlockNumberOrTag};
use alloy_primitives::BlockNumber;
use alloy_provider::{IpcConnect, Network, Provider, ProviderBuilder, RootProvider};
use futures_util::TryStreamExt;
use reth_execution_types::Chain;
use reth_exex::{ExExContext, ExExEvent};
use reth_node_api::{FullNodeComponents, NodeTypes};
use tokio::{sync::mpsc, task::JoinHandle};

use crate::db::Database;

pub enum PruningPolicy {
    Channel(mpsc::Receiver<BlockNumber>),
}

pub struct Pruner {
    block_number: BlockNumber,
    policy: PruningPolicy,
}

impl Pruner {
    pub fn spawn(self, _db: Arc<dyn Database>) -> JoinHandle<eyre::Result<()>> {
        let PruningPolicy::Channel(mut rx) = self.policy;

        tokio::spawn(async move {
            while let Some(block_number) = rx.recv().await {
                println!("received block={block_number}");
            }

            Ok(())
        })
    }
}

pub struct WitnessIndexer<Node: FullNodeComponents, N: Network> {
    ctx: ExExContext<Node>,
    db: Arc<dyn Database>,
    ipc_provider: RootProvider<N>,
    chain_tip: BlockNumHash,
    pruner: Option<Pruner>,
}

impl<Node: FullNodeComponents, N: Network> WitnessIndexer<Node, N> {
    pub async fn new<P: AsRef<Path>>(
        ctx: ExExContext<Node>,
        db: Arc<dyn Database>,
        ipc_path: P,
    ) -> eyre::Result<Self> {
        let ipc_connect = IpcConnect::new(ipc_path.as_ref().to_path_buf());
        let ipc_provider = ProviderBuilder::<_, _, N>::default()
            .connect_ipc(ipc_connect)
            .await?;

        Ok(Self {
            ctx,
            db,
            ipc_provider,
            chain_tip: BlockNumHash::default(),
            pruner: None,
        })
    }

    pub fn with_pruner(mut self, rx: mpsc::Receiver<BlockNumber>) -> Self {
        self.pruner = Some(Pruner {
            block_number: BlockNumber::default(),
            policy: PruningPolicy::Channel(rx),
        });
        self
    }
}

impl<Node: FullNodeComponents, N: Network> WitnessIndexer<Node, N> {
    pub async fn run(mut self) -> eyre::Result<()> {
        let db = self.db.clone();
        let pruner_handle = self.pruner.take().map(|pruner| pruner.spawn(db));

        let notifications_handle: JoinHandle<eyre::Result<()>> = tokio::spawn(async move {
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
        });

        let _ = tokio::try_join!(
            async {
                if let Some(handle) = pruner_handle {
                    handle.await
                } else {
                    Ok(Ok(()))
                }
            },
            notifications_handle
        )?;

        Ok(())
    }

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

        Ok(())
    }

    async fn handle_commit(
        &mut self,
        chain: &Arc<Chain<<Node::Types as NodeTypes>::Primitives>>,
    ) -> eyre::Result<()> {
        for block in chain.blocks_iter() {
            let witness = self
                .ipc_provider
                .raw_request(
                    "debug_executionWitness".into(),
                    (BlockNumberOrTag::Number(block.number()),),
                )
                .await?;

            self.db.insert(block.num_hash(), witness).await?;
        }
        self.chain_tip = chain.tip().num_hash();

        Ok(())
    }
}
