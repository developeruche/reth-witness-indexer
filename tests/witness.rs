//! Integration tests for the witness extraction logic implemented in
//! [`reth_witness_indexer::WitnessIndexer::extract_witness`].

use std::sync::Arc;

use alloy_consensus::BlockHeader;
use alloy_eips::BlockNumberOrTag;
use alloy_genesis::Genesis;
use alloy_primitives::{Address, BlockHash, U256};
use alloy_provider::{Provider, ProviderBuilder, network::EthereumWallet};
use alloy_rpc_types_debug::ExecutionWitness;
use alloy_rpc_types_eth::TransactionRequest;
use reth_chainspec::{ChainSpecBuilder, EthChainSpec, MAINNET};
use reth_e2e_test_utils::{node::NodeTestContext, wallet::Wallet};
use reth_node_api::NodePrimitives;
use reth_node_builder::{Block, NodeBuilder, NodeHandle};
use reth_node_core::args::DatadirArgs;
use reth_node_core::{args::RpcServerArgs, node_config::NodeConfig};
use reth_node_ethereum::{EthereumAddOns, EthereumNode};
use reth_primitives::EthPrimitives;
use reth_provider::providers::BlockchainProvider;
use reth_rpc_server_types::RpcModuleSelection;
use reth_tasks::TaskExecutor;
use reth_witness_indexer::{
    db::RethDb,
    exex::{WitnessIndexer, WitnessIndexerConfig},
    rpc::{IndexedWitnessRpcApiServer, WitnessServiceRpc},
};

mod utils {
    use alloy_primitives::{Address, B256};
    use alloy_rpc_types_engine::PayloadAttributes;
    use reth_ethereum_primitives::TransactionSigned;
    use reth_payload_builder::EthPayloadBuilderAttributes;
    use stateless::UncompressedPublicKey;

    /// Helper function to create payload attributes from a timestamp.
    pub(crate) fn eth_payload_attributes(timestamp: u64) -> EthPayloadBuilderAttributes {
        let attributes = PayloadAttributes {
            timestamp,
            prev_randao: B256::ZERO,
            suggested_fee_recipient: Address::ZERO,
            withdrawals: Some(vec![]),
            parent_beacon_block_root: Some(B256::ZERO),
        };
        EthPayloadBuilderAttributes::new(B256::ZERO, attributes)
    }

    /// Recover public keys from transaction signatures.
    pub(crate) fn recover_signers<'a, I>(txs: I) -> eyre::Result<Vec<UncompressedPublicKey>>
    where
        I: IntoIterator<Item = &'a TransactionSigned>,
    {
        txs.into_iter()
            .enumerate()
            .map(|(i, tx)| {
                tx.signature()
                    .recover_from_prehash(&tx.signature_hash())
                    .map(|keys| {
                        UncompressedPublicKey(
                            keys.to_encoded_point(false).as_bytes().try_into().unwrap(),
                        )
                    })
                    .map_err(|e| eyre::eyre!("failed to recover signature for tx #{i}: {e}"))
            })
            .collect::<Result<Vec<UncompressedPublicKey>, _>>()
    }
}

/// Number of blocks to build for the E2E test.
const BLOCK_COUNT: usize = 4;

/// Test: Extracted witness when re-executed against parent state computes the expected state root.
#[allow(clippy::extra_unused_type_parameters)]
async fn test_extract_witness<N: NodePrimitives>() -> eyre::Result<()> {
    let genesis: Genesis = serde_json::from_str(include_str!("assets/genesis.json"))?;
    let chain_spec = Arc::new(
        ChainSpecBuilder::default()
            .chain(MAINNET.chain())
            .genesis(genesis)
            .osaka_activated()
            .build(),
    );

    let exec = TaskExecutor::default();
    let temp_dir = tempfile::tempdir()?;
    let data_dir_args = DatadirArgs {
        datadir: temp_dir.path().to_path_buf().into(),
        ..Default::default()
    };
    let node_config = NodeConfig::test()
        .with_chain(chain_spec.clone())
        .with_unused_ports()
        .with_datadir_args(data_dir_args)
        .with_rpc(
            RpcServerArgs::default()
                .with_unused_ports()
                .with_http()
                .with_http_api(RpcModuleSelection::All),
        );

    // Build the database to share between ExEx and RPC extension.
    let db_path = node_config.datadir().data_dir().join("witness-indexer");
    let db_args = node_config.db.database_args();
    let db_for_exex = Arc::new(RethDb::new_with_opts(db_path, db_args)?);

    // Clone db for RPC extension closure.
    let db_for_rpc = Arc::clone(&db_for_exex);

    // Build node with ExEx installed
    let NodeHandle {
        node,
        node_exit_future: _,
    } = NodeBuilder::new(node_config)
        .testing_node(exec.clone())
        .with_types_and_provider::<EthereumNode, BlockchainProvider<_>>()
        .with_components(EthereumNode::components())
        .with_add_ons(EthereumAddOns::default())
        .install_exex("my-exex", |ctx| async move {
            let config = WitnessIndexerConfig::default()
                .with_headers(true)
                .with_db(db_for_exex);
            let witness_indexer = WitnessIndexer::new(ctx, config).await?;
            Ok(witness_indexer.run())
        })
        .extend_rpc_modules(move |ctx| {
            let rpc = WitnessServiceRpc::new(ctx.provider().clone(), db_for_rpc);
            ctx.modules.merge_configured(rpc.into_rpc())?;
            Ok(())
        })
        .launch()
        .await?;

    let mut node = NodeTestContext::new(node, utils::eth_payload_attributes).await?;

    let wallet = Wallet::default().with_chain_id(chain_spec.chain().into());
    let signer = wallet.wallet_gen().swap_remove(0);

    let provider = ProviderBuilder::new()
        .wallet(EthereumWallet::new(signer))
        .connect_http(node.rpc_url());

    let mut blocks: Vec<reth_ethereum_primitives::Block> = Vec::with_capacity(BLOCK_COUNT);

    for i in 1..=BLOCK_COUNT {
        for j in 1..=i {
            let tx_request = TransactionRequest::default()
                .to(Address::random())
                .value(U256::from(j * 100));
            let _pending_tx = provider.send_transaction(tx_request).await?;
        }

        let payload = node.advance_block().await?;

        let block = payload.block().clone().unseal();

        assert_eq!(block.number(), i as u64);

        blocks.push(block);
    }

    for block in blocks {
        let witness_by_block_number = provider
            .raw_request::<(BlockNumberOrTag,), ExecutionWitness>(
                "indexed_witnessByNumber".into(),
                (BlockNumberOrTag::Number(block.number()),),
            )
            .await?;

        let witness_by_block_hash = provider
            .raw_request::<(BlockHash,), ExecutionWitness>(
                "indexed_witnessByBlockHash".into(),
                (block.header().hash_slow(),),
            )
            .await?;

        assert_eq!(witness_by_block_number, witness_by_block_hash);
        println!(
            "witness for block {block_number} = {witness_by_block_number:#?}",
            block_number = block.number()
        );

        let public_keys = utils::recover_signers(block.body().transactions())?;

        stateless::validation::stateless_validation(
            block,
            public_keys,
            witness_by_block_number,
            chain_spec.clone(),
            node.inner.evm_config.clone(),
        )?;
    }

    Ok(())
}

#[tokio::test]
async fn test_extract_witness_eth() -> eyre::Result<()> {
    reth_tracing::init_test_tracing();

    test_extract_witness::<EthPrimitives>().await
}

#[allow(clippy::extra_unused_type_parameters)]
async fn test_extract_witness_tcp<N: NodePrimitives>() -> eyre::Result<()> {
    use witnet::{Client, Request, Body};
    use futures_util::StreamExt;

    let genesis: Genesis = serde_json::from_str(include_str!("assets/genesis.json"))?;
    let chain_spec = Arc::new(
        ChainSpecBuilder::default()
            .chain(MAINNET.chain())
            .genesis(genesis)
            .osaka_activated()
            .build(),
    );

    let exec = TaskExecutor::default();
    let temp_dir = tempfile::tempdir()?;
    let data_dir_args = DatadirArgs {
        datadir: temp_dir.path().to_path_buf().into(),
        ..Default::default()
    };
    let node_config = NodeConfig::test()
        .with_chain(chain_spec.clone())
        .with_unused_ports()
        .with_datadir_args(data_dir_args)
        .with_rpc(
            RpcServerArgs::default()
                .with_unused_ports()
                .with_http()
                .with_http_api(RpcModuleSelection::All),
        );

    let db_path = node_config.datadir().data_dir().join("witness-indexer-tcp");
    let db_args = node_config.db.database_args();
    let db_for_exex = Arc::new(RethDb::new_with_opts(db_path, db_args)?);

    let db_for_tcp = Arc::clone(&db_for_exex);

    let tcp_port = 8006;
    let tcp_addr = format!("127.0.0.1:{}", tcp_port);
    let tcp_addr_clone = tcp_addr.clone();

    let NodeHandle {
        node,
        node_exit_future: _,
    } = NodeBuilder::new(node_config)
        .testing_node(exec.clone())
        .with_types_and_provider::<EthereumNode, BlockchainProvider<_>>()
        .with_components(EthereumNode::components())
        .with_add_ons(EthereumAddOns::default())
        .install_exex("my-exex-tcp", |ctx| async move {
            let config = WitnessIndexerConfig::default()
                .with_headers(true)
                .with_db(db_for_exex);
            let witness_indexer = WitnessIndexer::new(ctx, config).await?;
            Ok(witness_indexer.run())
        })
        .extend_rpc_modules(move |ctx| {
            let tcp_server = Arc::new(reth_witness_indexer::tcp::WitnessServiceTcp::new(
                ctx.provider().clone(),
                db_for_tcp,
            ));
            tokio::spawn(async move {
                if let Err(e) = tcp_server.run_server(&tcp_addr_clone).await {
                    eprintln!("TCP server failed: {}", e);
                }
            });
            Ok(())
        })
        .launch()
        .await?;

    let mut node = NodeTestContext::new(node, utils::eth_payload_attributes).await?;

    let wallet = Wallet::default().with_chain_id(chain_spec.chain().into());
    let signer = wallet.wallet_gen().swap_remove(0);
    let provider = ProviderBuilder::new()
        .wallet(EthereumWallet::new(signer))
        .connect_http(node.rpc_url());

    let mut blocks: Vec<reth_ethereum_primitives::Block> = Vec::with_capacity(BLOCK_COUNT);

    for i in 1..=BLOCK_COUNT {
        for j in 1..=i {
            let tx_request = TransactionRequest::default()
                .to(Address::random())
                .value(U256::from(j * 100));
            let _pending_tx = provider.send_transaction(tx_request).await?;
        }
        let payload = node.advance_block().await?;
        let block = payload.block().clone().unseal();
        assert_eq!(block.number(), i as u64);
        blocks.push(block);
    }
    
    // Give ExEx and TCP Server a moment to index and boot
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;

    for block in blocks {
        let block_number = block.number();

        // 1. Fetch via TCP By Number
        let client = Client::connect(&tcp_addr).await?;
        let payload = block_number.to_be_bytes().to_vec();
        let body_bytes_struct = bytes::Bytes::from(payload);
        let req = Request::builder(0x01, Body::Bytes(body_bytes_struct));
        let resp = client.send(req).await?;
        
        let body_bytes = match resp.body {
            Body::Bytes(b) => b.to_vec(),
            Body::Stream(_, mut s) => {
                let mut v = Vec::new();
                while let Some(Ok(c)) = s.next().await {
                    v.extend_from_slice(&c);
                }
                v
            }
            Body::Empty => vec![],
        };

        let witness_by_block_number: ExecutionWitness = postcard::from_bytes(&body_bytes)?;

        // 2. Fetch via TCP By Hash
        let client_hash = Client::connect(&tcp_addr).await?;
        let hash_payload = block.header().hash_slow();
        let hash_body_bytes = bytes::Bytes::from(hash_payload.to_vec());
        let req_hash = Request::builder(0x02, Body::Bytes(hash_body_bytes));
        let resp_hash = client_hash.send(req_hash).await?;
        
        let body_bytes_hash = match resp_hash.body {
            Body::Bytes(b) => b.to_vec(),
            Body::Stream(_, mut s) => {
                let mut v = Vec::new();
                while let Some(Ok(c)) = s.next().await {
                    v.extend_from_slice(&c);
                }
                v
            }
            Body::Empty => vec![],
        };

        let witness_by_block_hash: ExecutionWitness = postcard::from_bytes(&body_bytes_hash)?;

        assert_eq!(witness_by_block_number, witness_by_block_hash);

        let public_keys = utils::recover_signers(block.body().transactions())?;

        stateless::validation::stateless_validation(
            block,
            public_keys,
            witness_by_block_number,
            chain_spec.clone(),
            node.inner.evm_config.clone(),
        )?;
    }

    Ok(())
}

#[tokio::test]
async fn test_extract_witness_tcp_eth() -> eyre::Result<()> {
    reth_tracing::init_test_tracing();

    test_extract_witness_tcp::<EthPrimitives>().await
}

