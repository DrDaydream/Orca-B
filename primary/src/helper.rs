// Copyright(C) Facebook, Inc. and its affiliates.
use crate::messages::{local_votes_key, GrbcVote};
use crate::primary::PrimaryMessage;
use crate::proposal_store::load_proposal;
use crate::vote_sender::VoteDispatch;
use bytes::Bytes;
use config::Committee;
use crypto::{Digest, PublicKey};
use log::{error, warn};
use network::SimpleSender;
use std::collections::HashSet;
use store::Store;
use tokio::sync::mpsc::{Receiver, Sender};

pub(crate) enum RepairRequest {
    Proposals(Vec<Digest>, PublicKey),
    Votes(Vec<Digest>, PublicKey),
}

/// A task dedicated to help other authorities by replying to their certificates requests.
pub struct Helper {
    /// The committee information.
    committee: Committee,
    /// The persistent storage.
    store: Store,
    /// Input channel to receive certificates requests.
    rx_primaries: Receiver<RepairRequest>,
    /// A network sender to reply to the sync requests.
    network: SimpleSender,
    tx_votes: Sender<VoteDispatch>,
}

impl Helper {
    pub fn spawn(
        committee: Committee,
        store: Store,
        rx_primaries: Receiver<RepairRequest>,
        tx_votes: Sender<VoteDispatch>,
    ) {
        tokio::spawn(async move {
            Self {
                committee,
                store,
                rx_primaries,
                network: crate::adversary::simple_sender(),
                tx_votes,
            }
            .run()
            .await;
        });
    }

    async fn run(&mut self) {
        while let Some(request) = self.rx_primaries.recv().await {
            let (digests, origin, include_header) = match request {
                RepairRequest::Proposals(digests, origin) => (digests, origin, true),
                RepairRequest::Votes(digests, origin) => (digests, origin, false),
            };
            // TODO [issue #195]: Do some accounting to prevent bad nodes from monopolizing our resources.

            // get the requestors address.
            let address = match self.committee.primary(&origin) {
                Ok(x) => x.primary_to_primary,
                Err(e) => {
                    warn!("Unexpected certificate request: {}", e);
                    continue;
                }
            };

            // Reply to the request (the best we can), deduplicating repeated digests.
            let mut seen = HashSet::with_capacity(digests.len());
            for digest in digests {
                if !seen.insert(digest.clone()) {
                    continue;
                }
                // Queue saved votes before reading or serializing the signed header.
                if let Some(data) = self
                    .store
                    .read(local_votes_key(&digest))
                    .await
                    .ok()
                    .flatten()
                {
                    let votes: Vec<GrbcVote> =
                        bincode::deserialize(&data).expect("Failed to deserialize local votes");
                    self.tx_votes
                        .send(VoteDispatch {
                            requestor: Some(origin),
                            votes,
                        })
                        .await
                        .expect("Failed to enqueue repair votes");
                }
                if !include_header {
                    continue;
                }
                match load_proposal(&mut self.store, &digest).await {
                    Ok(Some(header)) => {
                        let bytes = bincode::serialize(&PrimaryMessage::Header(header))
                            .expect("Failed to serialize proposal response");
                        self.network.send(address, Bytes::from(bytes)).await;
                    }
                    Ok(None) => (),
                    Err(e) => error!("{}", e),
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::{committee, keys, proposal};
    use crate::proposal_store::store_verified_proposal;
    use crypto::Hash as _;
    use futures::StreamExt;
    use tokio::net::TcpListener;
    use tokio::sync::mpsc::channel;
    use tokio::time::{timeout, Duration};
    use tokio_util::codec::{Framed, LengthDelimitedCodec};

    #[tokio::test]
    async fn helper_deduplicates_digests_within_single_request() {
        let requestor = keys()[1].0;
        let mut c = committee();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        c.authorities
            .get_mut(&requestor)
            .unwrap()
            .primary
            .primary_to_primary = listener.local_addr().unwrap();

        let path = format!(".db_test_helper_dedup_{}", std::process::id());
        let mut store = Store::new(&path).unwrap();
        let p = proposal();
        let digest = p.block().digest();
        store_verified_proposal(&mut store, p.header.clone())
            .await
            .unwrap();

        let (tx_req, rx_req) = channel(10);
        let (tx_votes, _rx_votes) = channel(10);
        Helper::spawn(c, store, rx_req, tx_votes);

        tx_req
            .send(RepairRequest::Proposals(
                vec![digest.clone(), digest.clone(), digest],
                requestor,
            ))
            .await
            .unwrap();

        let (socket, _) = timeout(Duration::from_secs(2), listener.accept())
            .await
            .unwrap()
            .unwrap();
        let mut stream = Framed::new(socket, LengthDelimitedCodec::new());
        let bytes = timeout(Duration::from_secs(2), stream.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        match bincode::deserialize::<PrimaryMessage>(&bytes).unwrap() {
            PrimaryMessage::Header(header) => assert_eq!(header.id, p.header.id),
            other => panic!("Expected PrimaryMessage::Header, got {:?}", other),
        }
        assert!(
            timeout(Duration::from_millis(200), stream.next())
                .await
                .is_err(),
            "Duplicate digests in a single request must only be sent once"
        );
    }
}
