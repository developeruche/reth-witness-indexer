//! Integration tests for the witness extraction logic implemented in
//! [`reth_witness_indexer::WitnessIndexer::extract_witness`].

use std::sync::Arc;

use alloy_consensus::constants::ETH_TO_WEI;
use alloy_genesis::{Genesis, GenesisAccount};
use alloy_primitives::U256;
use alloy_signer_local::PrivateKeySigner;
use eyre::ensure;
use reth_chain_state::test_utils::TestBlockBuilder;
use reth_chainspec::{ChainSpec, ChainSpecBuilder, EthChainSpec, MAINNET};
use reth_db_common::init::init_genesis;
use reth_ethereum_primitives::Block;
use reth_evm::{ConfigureEvm, execute::Executor};
use reth_evm_ethereum::EthEvmConfig;
use reth_node_api::NodePrimitives;
use reth_node_core::primitives::RecoveredBlock;
use reth_primitives::EthPrimitives;
use reth_provider::{
    BlockWriter, LatestStateProviderRef, test_utils::create_test_provider_factory_with_chain_spec,
};
use reth_revm::database::StateProviderDatabase;

/// Generates `count` number of valid blocks, with valid consensus headers. We utilise the
/// [`TestBlockBuilder`] to generate random blocks.
///
/// Assumption is that `signer_pk`'s account has sufficient balance so that the transactions
/// included in the blocks do not revert.
fn generate_valid_blocks<N: NodePrimitives>(
    chain_spec: ChainSpec,
    signer_pk: PrivateKeySigner,
    count: u64,
) -> eyre::Result<Vec<RecoveredBlock<Block>>> {
    ensure!(
        count >= 1,
        "generate_valid_blocks MUST be called with count>=1"
    );

    let mut block_builder = TestBlockBuilder::<N>::default()
        .with_signer_pk(signer_pk)
        .with_chain_spec(chain_spec);

    let mut parent_hash = block_builder.chain_spec.genesis_hash();

    let mut blocks = Vec::with_capacity(count as usize);
    for i in 1..=count {
        let block = block_builder.generate_random_block(i, parent_hash);
        parent_hash = block.hash();
        blocks.push(block);
    }

    Ok(blocks)
}

/// Test: Extracted witness when re-executed against parent state computes the expected state root.
async fn test_extract_witness<N: NodePrimitives>() -> eyre::Result<()> {
    let signer_pk = PrivateKeySigner::random();
    let address = signer_pk.address();

    let chain_spec = ChainSpecBuilder::default()
        .chain(MAINNET.chain())
        .genesis(Genesis {
            alloc: [(
                address,
                GenesisAccount {
                    balance: U256::from(10 * ETH_TO_WEI),
                    ..Default::default()
                },
            )]
            .into(),
            ..MAINNET.genesis.clone()
        })
        .osaka_activated()
        .build();
    let blocks = generate_valid_blocks::<N>(chain_spec.clone(), signer_pk, 10)?;

    let chain_spec = Arc::new(chain_spec);
    let evm_config = EthEvmConfig::new(chain_spec.clone());

    let provider_factory = create_test_provider_factory_with_chain_spec(chain_spec);
    init_genesis(&provider_factory)?;

    let provider = provider_factory.provider()?;
    let provider_rw = provider_factory.provider_rw()?;

    let executor = evm_config.batch_executor(StateProviderDatabase::new(
        LatestStateProviderRef::new(&provider),
    ));
    let execution_outcome = executor.execute_batch(&blocks)?;

    provider_rw.append_blocks_with_state(blocks, &execution_outcome, Default::default())?;
    provider_rw.commit()?;

    // TODO: build a new [`WitnessIndexer`] and call `extract_witness` for every `block` in `blocks`.
    //
    // The extracted witness when re-executed against `executor` must arrive at the same post-state
    // as the state-root of `block`.

    Ok(())
}

#[tokio::test]
async fn test_extract_witness_eth() -> eyre::Result<()> {
    test_extract_witness::<EthPrimitives>().await
}
