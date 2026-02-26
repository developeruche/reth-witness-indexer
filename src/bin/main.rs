//! Binary that runs a reth node with the [`reth_witness_indexer::WitnessIndexer`] [exex][exex]
//! installed.
//!
//! [exex]: https://reth.rs/exex/overview

fn main() {
    use clap::Parser;
    use reth_ethereum_cli::Cli;
    use reth_ethereum_cli::chainspec::EthereumChainSpecParser;
    use reth_node_ethereum::EthereumNode;
    use reth_witness_indexer::{
        db::RethDb as WitnessIndexerDb,
        exex::{WitnessIndexer, WitnessIndexerConfig},
        rpc::{IndexedWitnessRpcApiServer, WitnessServiceRpc},
    };
    use std::sync::Arc;
    use reth_tracing::tracing::info;

    if let Err(e) = Cli::<EthereumChainSpecParser, WitnessIndexerConfig>::parse().run(
        async move |builder, indexer_config| {
            // Use a separate database directory for witness indexer to avoid conflicts
            // with the main reth database at <datadir>/db
            let db_path = builder
                .config()
                .datadir()
                .data_dir()
                .join("witness-indexer");
            let db_args = reth_db::mdbx::DatabaseArguments::default();
            let db_for_exex = Arc::new(WitnessIndexerDb::new_with_opts(db_path, db_args)?);
            let db_for_rpc = Arc::clone(&db_for_exex);
            let db_for_tcp = Arc::clone(&db_for_exex);
            let tcp_addr = indexer_config.tcp_addr.clone();

            let handle = builder
                .node(EthereumNode::default())
                .install_exex("reth-witness-indexer", |ctx| async move {
                    let indexer =
                        WitnessIndexer::new(ctx, indexer_config.with_db(db_for_exex)).await?;
                    Ok(indexer.run())
                })
                .extend_rpc_modules(move |ctx| {
                    let rpc = WitnessServiceRpc::new(ctx.provider().clone(), db_for_rpc);
                    ctx.modules.merge_configured(rpc.into_rpc())?;
                    
                    if let Some(addr) = tcp_addr {
                        let tcp_server = Arc::new(reth_witness_indexer::tcp::WitnessServiceTcp::new(
                            ctx.provider().clone(),
                            db_for_tcp,
                        ));
                        tokio::spawn(async move {
                            info!("Starting TCP server on {}", addr);
                            if let Err(e) = tcp_server.run_server(&addr).await {
                                reth_tracing::tracing::error!("TCP server failed: {}", e);
                            }
                        });
                    }

                    Ok(())
                })
                .launch_with_debug_capabilities()
                .await?;

            handle.wait_for_node_exit().await
        },
    ) {
        eprintln!("Error running node: {e}");
        std::process::exit(1);
    }
}
