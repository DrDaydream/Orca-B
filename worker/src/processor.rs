// Copyright(C) Facebook, Inc. and its affiliates.
use crate::worker::SerializedBatchDigestMessage;
use bytes::Bytes;
use config::WorkerId;
use crypto::Digest;
use ed25519_dalek::Digest as _;
use ed25519_dalek::Sha512;
use futures::stream::futures_unordered::FuturesUnordered;
use futures::stream::StreamExt as _;
use primary::WorkerPrimaryMessage;
use std::convert::TryInto;
use store::Store;
use tokio::sync::mpsc::{Receiver, Sender};

#[cfg(test)]
#[path = "tests/processor_tests.rs"]
pub mod processor_tests;

/// Indicates a serialized `WorkerMessage::Batch` message.
pub type SerializedBatchMessage = Bytes;

/// Maximum number of 500 KB batches hashed concurrently off the async runtime.
const MAX_CONCURRENT_HASHES: usize = 8;

/// Hashes and stores batches, it then outputs the batch's digest.
pub struct Processor;

impl Processor {
    pub fn spawn(
        // Our worker's id.
        id: WorkerId,
        // The persistent storage.
        mut store: Store,
        // Input channel to receive batches.
        mut rx_batch: Receiver<SerializedBatchMessage>,
        // Output channel to send out batches' digests.
        tx_digest: Sender<SerializedBatchDigestMessage>,
        // Whether we are processing our own batches or the batches of other nodes.
        own_digest: bool,
    ) {
        tokio::spawn(async move {
            let mut hashing: FuturesUnordered<
                tokio::task::JoinHandle<(Digest, SerializedBatchMessage)>,
            > = FuturesUnordered::new();
            let mut open = true;
            loop {
                tokio::select! {
                    biased;
                    Some(hashed) = hashing.next(), if !hashing.is_empty() => {
                        let (digest, batch) = hashed.expect("Batch hashing task panicked");

                        // Store the batch before announcing its digest to the primary.
                        store.write_bytes(digest.to_vec(), batch).await;

                        // Deliver the batch's digest.
                        let message = match own_digest {
                            true => WorkerPrimaryMessage::OurBatch(digest, id),
                            false => WorkerPrimaryMessage::OthersBatch(digest, id),
                        };
                        let message = bincode::serialize(&message)
                            .expect("Failed to serialize our own worker-primary message");
                        tx_digest
                            .send(message)
                            .await
                            .expect("Failed to send digest");
                    }
                    batch = rx_batch.recv(), if open && hashing.len() < MAX_CONCURRENT_HASHES => {
                        match batch {
                            Some(batch) => {
                                hashing.push(tokio::task::spawn_blocking(move || {
                                    let digest = Digest(
                                        Sha512::digest(&batch).as_slice()[..32].try_into().unwrap(),
                                    );
                                    (digest, batch)
                                }));
                            }
                            None => open = false,
                        }
                    }
                    else => break,
                }
            }
        });
    }
}
