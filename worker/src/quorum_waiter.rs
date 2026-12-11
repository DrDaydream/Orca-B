// Copyright(C) Facebook, Inc. and its affiliates.
use crate::processor::SerializedBatchMessage;
use config::{Committee, Stake};
use crypto::PublicKey;
use futures::stream::futures_unordered::FuturesUnordered;
use futures::stream::StreamExt as _;
use network::CancelHandler;
use tokio::sync::mpsc::{Receiver, Sender};

#[cfg(test)]
#[path = "tests/quorum_waiter_tests.rs"]
pub mod quorum_waiter_tests;

/// Maximum number of batches concurrently waiting for 2f worker ACKs.
const MAX_IN_FLIGHT_BATCHES: usize = 128;

#[derive(Debug)]
pub struct QuorumWaiterMessage {
    /// A serialized `WorkerMessage::Batch` message.
    pub batch: SerializedBatchMessage,
    /// The cancel handlers to receive the acknowledgements of our broadcast.
    pub handlers: Vec<(PublicKey, CancelHandler)>,
}

/// The QuorumWaiter waits for 2f authorities to acknowledge reception of a batch.
pub struct QuorumWaiter {
    /// The committee information.
    committee: Committee,
    /// The stake of this authority.
    stake: Stake,
    /// Input Channel to receive commands.
    rx_message: Receiver<QuorumWaiterMessage>,
    /// Channel to deliver batches for which we have enough acknowledgements.
    tx_batch: Sender<SerializedBatchMessage>,
}

impl QuorumWaiter {
    /// Spawn a new QuorumWaiter.
    pub fn spawn(
        committee: Committee,
        stake: Stake,
        rx_message: Receiver<QuorumWaiterMessage>,
        tx_batch: Sender<SerializedBatchMessage>,
    ) {
        tokio::spawn(async move {
            Self {
                committee,
                stake,
                rx_message,
                tx_batch,
            }
            .run()
            .await;
        });
    }

    /// Helper function. It waits for a future to complete and then delivers a value.
    async fn waiter(wait_for: CancelHandler, deliver: Stake) -> Stake {
        let _ = wait_for.await;
        deliver
    }

    /// Wait for the first 2f stake to ACK this batch, then drop remaining tail handlers.
    async fn wait_for_batch(
        committee: Committee,
        initial_stake: Stake,
        batch: SerializedBatchMessage,
        handlers: Vec<(PublicKey, CancelHandler)>,
    ) -> Option<SerializedBatchMessage> {
        let quorum = committee.quorum_threshold();
        if initial_stake >= quorum {
            return Some(batch);
        }
        let mut wait_for_quorum: FuturesUnordered<_> = handlers
            .into_iter()
            .map(|(name, handler)| {
                let stake = committee.stake(&name);
                Self::waiter(handler, stake)
            })
            .collect();

        let mut total_stake = initial_stake;
        while let Some(stake) = wait_for_quorum.next().await {
            total_stake += stake;
            if total_stake >= quorum {
                return Some(batch);
            }
        }
        None
    }

    /// Main loop: pipeline multiple batches concurrently to eliminate head-of-line blocking
    /// while preserving original 2f tail-cancellation semantics.
    async fn run(&mut self) {
        let mut in_flight = FuturesUnordered::new();
        let mut input_closed = false;

        loop {
            if input_closed && in_flight.is_empty() {
                break;
            }
            tokio::select! {
                maybe_msg = self.rx_message.recv(), if !input_closed && in_flight.len() < MAX_IN_FLIGHT_BATCHES => {
                    match maybe_msg {
                        Some(QuorumWaiterMessage { batch, handlers }) => {
                            in_flight.push(Self::wait_for_batch(
                                self.committee.clone(),
                                self.stake,
                                batch,
                                handlers,
                            ));
                        }
                        None => input_closed = true,
                    }
                }
                Some(result) = in_flight.next(), if !in_flight.is_empty() => {
                    if let Some(batch) = result {
                        self.tx_batch
                            .send(batch)
                            .await
                            .expect("Failed to deliver batch");
                    }
                }
            }
        }
    }
}
