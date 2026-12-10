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

#[derive(Debug)]
pub struct QuorumWaiterMessage {
    /// A serialized `WorkerMessage::Batch` message.
    pub batch: SerializedBatchMessage,
    /// The cancel handlers to receive the acknowledgements of our broadcast.
    pub handlers: Vec<(PublicKey, CancelHandler)>,
}

/// Maximum number of batches concurrently awaiting quorum acknowledgements.
const MAX_IN_FLIGHT_QUORUMS: usize = 64;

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

    async fn wait_for_batch(
        committee: Committee,
        mut total_stake: Stake,
        QuorumWaiterMessage { batch, handlers }: QuorumWaiterMessage,
    ) -> Option<SerializedBatchMessage> {
        let quorum = committee.quorum_threshold();
        if total_stake >= quorum {
            return Some(batch);
        }
        let mut wait_for_quorum: FuturesUnordered<_> = handlers
            .into_iter()
            .map(|(name, handler)| {
                let stake = committee.stake(&name);
                Self::waiter(handler, stake)
            })
            .collect();

        // Wait for the first 2f nodes to send back an Ack. Then we consider the batch
        // delivered and we send its digest to the primary (that will include it into
        // the dag). This should reduce the amount of synching.
        while let Some(stake) = wait_for_quorum.next().await {
            total_stake += stake;
            if total_stake >= quorum {
                return Some(batch);
            }
        }
        None
    }

    /// Main loop.
    async fn run(&mut self) {
        let mut in_flight = FuturesUnordered::new();
        let mut open = true;
        loop {
            tokio::select! {
                biased;
                Some(ready) = in_flight.next(), if !in_flight.is_empty() => {
                    if let Some(batch) = ready {
                        self.tx_batch
                            .send(batch)
                            .await
                            .expect("Failed to deliver batch");
                    }
                }
                message = self.rx_message.recv(), if open && in_flight.len() < MAX_IN_FLIGHT_QUORUMS => {
                    match message {
                        Some(message) => {
                            in_flight.push(Self::wait_for_batch(
                                self.committee.clone(),
                                self.stake,
                                message,
                            ));
                        }
                        None => open = false,
                    }
                }
                else => break,
            }
        }
    }
}
