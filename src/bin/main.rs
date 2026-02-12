//! Binary that runs a reth node with the [`reth_witness_indexer::WitnessIndexer`] [exex][exex]
//! installed.
//!
//! [exex]: https://reth.rs/exex/overview

fn main() -> eyre::Result<()> {
    use reth_ethereum_cli::Cli;
    use reth_node_ethereum::EthereumNode;
    use reth_witness_indexer::{
        db::RethDb as WitnessIndexerDb,
        exex::{WitnessIndexer, WitnessIndexerConfig},
        rpc::{IndexedWitnessRpcApiServer, WitnessServiceRpc},
    };
    use std::{sync::Arc, time::Duration};

    /// Prune every 1h (3600 seconds).
    const PRUNE_EVERY: Duration = Duration::from_secs(3600);

    /// Prune all witnesses except those for the most recent 256 blocks.
    const PRUNE_EXCEPT_RECENT: u64 = 256;

    Cli::parse_args().run(async move |builder, _| {
        // Use a separate database directory for witness indexer to avoid conflicts
        // with the main reth database at <datadir>/db
        let db_path = builder
            .config()
            .datadir()
            .data_dir()
            .join("witness-indexer");
        let db_args = builder.config().db.database_args();
        let db_for_exex = Arc::new(WitnessIndexerDb::new_with_opts(db_path, db_args)?);
        let db_for_rpc = Arc::clone(&db_for_exex);

        let handle = builder
            .node(EthereumNode::default())
            .install_stateful_exex("reth-witness-indexer", |ctx| async move {
                let config = WitnessIndexerConfig::default()
                    .with_headers(true)
                    .with_pruner_periodic(PRUNE_EVERY, PRUNE_EXCEPT_RECENT)
                    .with_db(db_for_exex);
                let indexer = WitnessIndexer::new_with_config(ctx, config).await?;
                Ok(indexer.run())
            })
            .extend_rpc_modules(move |ctx| {
                let rpc = WitnessServiceRpc::new(ctx.provider().clone(), db_for_rpc);
                ctx.modules.merge_configured(rpc.into_rpc())?;
                Ok(())
            })
            .launch_with_debug_capabilities()
            .await?;

        handle.wait_for_node_exit().await
    })
}
