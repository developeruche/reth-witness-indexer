//! Contains the TCP server implementation for streaming execution witnesses.
use crate::db::Database;
use alloy_primitives::BlockHash;
use bytes::Bytes;
use futures_util::StreamExt;
use reth_storage_api::BlockNumReader;
use reth_tracing::tracing::{debug, error, info};
use std::sync::Arc;
use witnet::{Body, Request, Response, Router, Server, State};

const WITNESS_BY_NUMBER: u8 = 0x01;
const WITNESS_BY_HASH: u8 = 0x02;
const CHUNK_SIZE: usize = 1024 * 1024;

/// TCP service for serving indexed execution witnesses.
#[derive(Debug)]
pub struct WitnessServiceTcp<P> {
    provider: P,
    db: Arc<dyn Database>,
}

impl<P> WitnessServiceTcp<P>
where
    P: BlockNumReader + Send + Sync + 'static,
{
    /// Creates a new `WitnessServiceTcp`.
    pub const fn new(provider: P, db: Arc<dyn Database>) -> Self {
        Self { provider, db }
    }

    /// Runs the TCP server, accepting connections and serving witness payloads.
    pub async fn run_server(self: Arc<Self>, bind_addr: &str) -> eyre::Result<()> {
        let app = Router::new()
            .route(WITNESS_BY_NUMBER, handle_by_number)
            .route(WITNESS_BY_HASH, handle_by_hash)
            .with_state(Arc::clone(&self));

        info!("TCP Wire Protocol Server listening on {}", bind_addr);
        Server::bind(bind_addr).serve(app).await?;

        Ok(())
    }

    /// Runs the TCP server until the provided shutdown signal is received.
    pub async fn run_until_shutdown(
        self: Arc<Self>,
        bind_addr: &str,
        shutdown: reth_tasks::shutdown::Shutdown,
    ) {
        info!(
            target: "reth-witness-indexer::exex",
            "TCP server listening on {}", bind_addr
        );

        tokio::select! {
            res = self.run_server(bind_addr) => {
                if let Err(e) = res {
                    error!(
                        target: "reth-witness-indexer::exex",
                        "TCP server failed: {}", e
                    );
                }
            }
            _ = shutdown => {
                info!(
                    target: "reth-witness-indexer::exex",
                    "TCP server shutting down"
                );
            }
        }
    }
}

async fn extract_body_bytes(body: Body) -> Vec<u8> {
    match body {
        Body::Bytes(b) => b.to_vec(),
        Body::Stream(_, mut s) => {
            let mut v = Vec::new();
            while let Some(Ok(c)) = s.next().await {
                v.extend_from_slice(&c);
            }
            v
        }
        Body::Empty => vec![],
    }
}

async fn build_witness_response(
    db: &Arc<dyn Database>,
    block_number: u64,
    msg_type: u8,
) -> Response {
    let payload = match db.get_raw_by_number(block_number).await {
        Ok(Some(w)) => w,
        Ok(None) => {
            debug!("Witness not found for block number: {}", block_number);
            return Response::new(msg_type, Body::Empty);
        }
        Err(e) => {
            error!("Database error fetching witness {}: {}", block_number, e);
            return Response::new(msg_type, Body::Empty);
        }
    };

    let payload = Bytes::from(payload);
    let bytes_to_send = payload.len() as u64;

    let stream = futures_util::stream::unfold(
        (0_usize, payload),
        move |(sent, payload): (usize, Bytes)| async move {
            (sent < payload.len()).then(|| {
                let to_send = std::cmp::min(CHUNK_SIZE, payload.len() - sent);
                let next_sent = sent + to_send;
                let bytes_chunk = payload.slice(sent..next_sent);
                (Ok::<_, std::io::Error>(bytes_chunk), (next_sent, payload))
            })
        },
    );

    Response::stream(msg_type, bytes_to_send, stream)
}

async fn handle_by_number<P>(
    req: Request,
    State(state): State<Arc<WitnessServiceTcp<P>>>,
) -> Response
where
    P: BlockNumReader + Send + Sync + 'static,
{
    let msg_type = req.msg_type;
    let body_bytes = extract_body_bytes(req.into_body_stream()).await;

    if body_bytes.len() != 8 {
        error!(
            "Invalid payload length for block number request: {}",
            body_bytes.len()
        );
        return Response::new(msg_type, Body::Empty);
    }

    let block_number = u64::from_be_bytes(body_bytes[..8].try_into().unwrap());
    debug!(
        "Received request for witness by block number: {}",
        block_number
    );

    build_witness_response(&state.db, block_number, msg_type).await
}

async fn handle_by_hash<P>(req: Request, State(state): State<Arc<WitnessServiceTcp<P>>>) -> Response
where
    P: BlockNumReader + Send + Sync + 'static,
{
    let msg_type = req.msg_type;
    let body_bytes = extract_body_bytes(req.into_body_stream()).await;

    if body_bytes.len() != 32 {
        error!(
            "Invalid payload length for block hash request: {}",
            body_bytes.len()
        );
        return Response::new(msg_type, Body::Empty);
    }

    let hash = BlockHash::from_slice(&body_bytes);
    debug!("Received request for witness by block hash: {}", hash);

    let block_number = match state.provider.block_number(hash) {
        Ok(Some(n)) => n,
        Ok(None) => {
            debug!("Block number not found for hash: {}", hash);
            return Response::new(msg_type, Body::Empty);
        }
        Err(e) => {
            error!("Provider error resolving hash {}: {}", hash, e);
            return Response::new(msg_type, Body::Empty);
        }
    };

    build_witness_response(&state.db, block_number, msg_type).await
}
