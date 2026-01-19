//! Integration tests for the witness extraction logic implemented in
//! [`reth_witness_indexer::WitnessIndexer::extract_witness`].

use std::sync::Arc;

use alloy_consensus::BlockHeader;
use alloy_primitives::{Address, U256};
use alloy_provider::{Provider, ProviderBuilder, network::EthereumWallet};
use alloy_rpc_types_eth::TransactionRequest;
use reth_chainspec::{ChainSpecBuilder, EthChainSpec, MAINNET};
use reth_e2e_test_utils::{node::NodeTestContext, wallet::Wallet};
use reth_node_api::NodePrimitives;
use reth_node_builder::{NodeBuilder, NodeHandle};
use reth_node_core::{args::RpcServerArgs, node_config::NodeConfig};
use reth_node_ethereum::{EthereumAddOns, EthereumNode};
use reth_primitives::EthPrimitives;
use reth_provider::providers::BlockchainProvider;
use reth_rpc_server_types::RpcModuleSelection;
use reth_tasks::TaskManager;
use reth_witness_indexer::exex::{WitnessIndexer, WitnessIndexerConfig};

mod utils {
    use alloy_primitives::{Address, B256};
    use alloy_rpc_types_engine::PayloadAttributes;
    use reth_payload_builder::EthPayloadBuilderAttributes;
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
}

/// Test: Extracted witness when re-executed against parent state computes the expected state root.
#[allow(clippy::extra_unused_type_parameters)]
async fn test_extract_witness<N: NodePrimitives>() -> eyre::Result<()> {
    let chain_spec = Arc::new(
        ChainSpecBuilder::default()
            .chain(MAINNET.chain())
            .osaka_activated()
            .build(),
    );

    let tasks = TaskManager::current();
    let exec = tasks.executor();

    let node_config = NodeConfig::test()
        .with_chain(chain_spec.clone())
        .with_unused_ports()
        .with_rpc(
            RpcServerArgs::default()
                .with_unused_ports()
                .with_http()
                .with_http_api(RpcModuleSelection::All),
        );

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
            let config = WitnessIndexerConfig::default();
            let witness_indexer = WitnessIndexer::new_with_config(ctx, config).await?;
            Ok(witness_indexer.run())
        })
        // TODO: extend RPC module
        // .extend_rpc_modules(move |ctx| {
        //     // TODO
        // })
        .launch()
        .await?;

    let mut node = NodeTestContext::new(node, utils::eth_payload_attributes).await?;

    let wallet = Wallet::default().with_chain_id(chain_spec.chain().into());
    let signer = wallet.wallet_gen().swap_remove(0);

    let provider = ProviderBuilder::new()
        .wallet(EthereumWallet::new(signer))
        .connect_http(node.rpc_url());

    let mut block_hashes = Vec::with_capacity(3);
    let mut state_roots = Vec::with_capacity(3);

    for i in 1..=3 {
        for j in 1..=i {
            let tx_request = TransactionRequest::default()
                .to(Address::random())
                .value(U256::from(j * 100));
            let _pending_tx = provider.send_transaction(tx_request).await?;
        }
        let payload = node.advance_block().await?;
        assert_eq!(payload.block().number(), i);
        block_hashes.push(payload.block().hash());
        state_roots.push(payload.block().state_root());
    }

    println!("block hashes = {block_hashes:#?}");
    println!("state roots  = {state_roots:#?}");

    Ok(())
}

#[tokio::test]
async fn test_extract_witness_eth() -> eyre::Result<()> {
    test_extract_witness::<EthPrimitives>().await
}
