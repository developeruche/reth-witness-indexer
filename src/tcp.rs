use crate::db::Database;
use std::sync::Arc;
use futures_util::StreamExt;
use reth_storage_api::BlockNumReader;
use witnet::{Body, Request, Response, Router, Server, State};
use reth_tracing::tracing::{info, error, debug};
use alloy_primitives::BlockHash;
use bytes::Bytes;

const WITNESS_BY_NUMBER: u8 = 0x01;
const WITNESS_BY_HASH: u8 = 0x02;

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
}

async fn handle_by_number<P>(req: Request, State(state): State<Arc<WitnessServiceTcp<P>>>) -> Response
where
    P: BlockNumReader + Send + Sync + 'static,
{
    let msg_type = req.msg_type;
    let body_stream = req.into_body_stream();
    let body_bytes = match body_stream {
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

    if body_bytes.len() != 8 {
        error!("Invalid payload length for block number request: {}", body_bytes.len());
        return Response::new(msg_type, Body::Empty);
    }

    let block_number = u64::from_be_bytes(body_bytes[..8].try_into().unwrap());
    debug!("Received request for witness by block number: {}", block_number);

    let payload = match state.db.get_raw_by_number(block_number).await {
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

    let payload = bytes::Bytes::from(payload);
    let bytes_to_send = payload.len() as u64;
    let chunk_size: usize = 1024 * 1024; // 1MB chunks

    let stream = futures_util::stream::unfold((0_usize, payload), move |(sent, payload)| async move {
        if sent < payload.len() {
            let to_send = std::cmp::min(chunk_size, payload.len() - sent);
            let next_sent = sent + to_send;
            let bytes_chunk = payload.slice(sent..next_sent);
            Some((Ok::<_, std::io::Error>(bytes_chunk), (next_sent, payload)))
        } else {
            None
        }
    });

    Response::stream(msg_type, bytes_to_send, stream)
}

async fn handle_by_hash<P>(req: Request, State(state): State<Arc<WitnessServiceTcp<P>>>) -> Response
where
    P: BlockNumReader + Send + Sync + 'static,
{
    let msg_type = req.msg_type;
    let body_stream = req.into_body_stream();
    let body_bytes = match body_stream {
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

    if body_bytes.len() != 32 {
        error!("Invalid payload length for block hash request: {}", body_bytes.len());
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

    let payload = match state.db.get_raw_by_number(block_number).await {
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

    let payload = bytes::Bytes::from(payload);
    let bytes_to_send = payload.len() as u64;
    let chunk_size: usize = 1024 * 1024; // 1MB chunks

    let stream = futures_util::stream::unfold((0_usize, payload), move |(sent, payload): (usize, Bytes)| async move {
        if sent < payload.len() {
            let to_send = std::cmp::min(chunk_size, payload.len() - sent);
            let next_sent = sent + to_send;
            let bytes_chunk = payload.slice(sent..next_sent);
            Some((Ok::<_, std::io::Error>(bytes_chunk), (next_sent, payload)))
        } else {
            None
        }
    });

    Response::stream(msg_type, bytes_to_send, stream)
}
