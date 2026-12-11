// Copyright(C) Facebook, Inc. and its affiliates.
use crate::worker::SerializedBatchDigestMessage;
use bytes::Bytes;
use network::{CancelHandler, ReliableSender};
use std::collections::VecDeque;
use std::net::SocketAddr;
use tokio::sync::mpsc::Receiver;
use tokio::sync::oneshot::error::TryRecvError;

const MAX_RETAINED_HANDLERS: usize = 4_096;

// Send batches' digests to the primary.
pub struct PrimaryConnector {
    /// The primary network address.
    primary_address: SocketAddr,
    /// Input channel to receive the digests to send to the primary.
    rx_digest: Receiver<SerializedBatchDigestMessage>,
    /// A reliable network sender so batch notifications to the local primary are never silently dropped.
    network: ReliableSender,
    /// Pending ACK handlers kept alive until acknowledged by the primary.
    handlers: VecDeque<CancelHandler>,
}

impl PrimaryConnector {
    pub fn spawn(primary_address: SocketAddr, rx_digest: Receiver<SerializedBatchDigestMessage>) {
        tokio::spawn(async move {
            Self {
                primary_address,
                rx_digest,
                network: ReliableSender::new(),
                handlers: VecDeque::new(),
            }
            .run()
            .await;
        });
    }

    fn reap_completed(&mut self) {
        while let Some(front) = self.handlers.front_mut() {
            match front.try_recv() {
                Err(TryRecvError::Empty) => break,
                Ok(_) | Err(TryRecvError::Closed) => {
                    self.handlers.pop_front();
                }
            }
        }
        if self.handlers.len() >= MAX_RETAINED_HANDLERS {
            self.handlers
                .retain_mut(|handler| matches!(handler.try_recv(), Err(TryRecvError::Empty)));
            while self.handlers.len() >= MAX_RETAINED_HANDLERS {
                self.handlers.pop_front();
            }
        }
    }

    async fn run(&mut self) {
        while let Some(digest) = self.rx_digest.recv().await {
            self.reap_completed();
            // Send the digest reliably through the network.
            let handler = self
                .network
                .send(self.primary_address, Bytes::from(digest))
                .await;
            self.handlers.push_back(handler);
        }
    }
}
