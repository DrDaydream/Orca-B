// Copyright(C) Facebook, Inc. and its affiliates.
use crate::core::Core;
use crate::error::DagError;
use crate::garbage_collector::GarbageCollector;
use crate::grade_ingress::{ConsensusSender, GradeEnvelope};
use crate::header_waiter::HeaderWaiter;
use crate::helper::{Helper, LocalVoteCache, RepairRequest};
use crate::messages::{
    Certificate, ConsensusCommand, ConsensusMessage, ConsensusNetworkMessage, GrbcVote,
    GrbcVoteBatch as VoteBatch, Header,
};
use crate::payload_receiver::{PayloadReceiver, ReceiptCache};
use crate::proposal_processor::{
    spawn_proposal_processors_with_cache, spawn_repaired_headers_with_cache, CoreHeaderSender,
    ProposalTracker, QueuedProposal,
};
use crate::proposal_store::StoredHeaderCache;
use crate::proposer::{LeaderWaitHint, Proposer};
use crate::synchronizer::Synchronizer;
use crate::verified_vote::{VerifiedGrbcVote, VotePruneFilter};
use crate::vote_sender::spawn_vote_sender;
use crypto::SignatureVerifier;
use async_trait::async_trait;
use bincode::Options;
use bytes::Bytes;
use config::{Committee, KeyPair, Parameters, WorkerId};
use crypto::{Digest, PublicKey, SignatureService};
use futures::sink::SinkExt as _;
use futures::stream::{FuturesUnordered, StreamExt as _};
use log::info;
use network::{MessageHandler, Receiver as NetworkReceiver, Writer};
use serde::{Deserialize, Serialize};
use std::error::Error;
use std::sync::atomic::AtomicU64;
#[cfg(feature = "benchmark")]
use std::sync::atomic::Ordering;
use std::sync::Arc;
#[cfg(feature = "benchmark")]
use std::time::{Instant, SystemTime, UNIX_EPOCH};
use store::Store;
use tokio::sync::mpsc::{channel, Receiver, Sender};
#[cfg(feature = "benchmark")]
use tokio::time::sleep;
#[cfg(any(feature = "benchmark", test))]
use tokio::time::Duration;

/// The default channel capacity for each channel of the primary.
pub const CHANNEL_CAPACITY: usize = 1_000;

#[cfg(test)]
#[path = "tests/vote_transport_tests.rs"]
mod vote_transport_tests;

/// The round number.
pub type Round = u64;

#[derive(Debug, Serialize, Deserialize)]
pub enum PrimaryMessage {
    Header(Header),
    GrbcVote(GrbcVote),
    GrbcVoteBatch(VoteBatch),
    Consensus(ConsensusNetworkMessage),
    LeaderRequest(Round, PublicKey, /* requestor */ PublicKey),
    CertificatesRequest(Vec<Digest>, /* requestor */ PublicKey),
    /// Request saved ECHO/READY votes for a locally available header.
    VotesRequest(Vec<Digest>, /* requestor */ PublicKey),
    /// Ask peers for their highest quorum-certified tip round for fast catch-up.
    SyncTipRequest(Round, /* requestor */ PublicKey),
    /// Reply with highest quorum round, its block digests, and local READY votes.
    SyncTipResponse(Round, Vec<Digest>, Vec<GrbcVote>),
}

/// The messages sent by the primary to its workers.
#[derive(Debug, Serialize, Deserialize)]
pub enum PrimaryWorkerMessage {
    /// The primary indicates that the worker need to sync the target missing batches.
    Synchronize(Vec<Digest>, /* target */ PublicKey),
    /// The primary indicates a round update.
    Cleanup(Round),
    /// Pause or resume local batch production for a proposer round.
    BatchSilent(Round, bool),
}

/// The messages sent by the workers to their primary.
#[derive(Debug, Serialize, Deserialize)]
pub enum WorkerPrimaryMessage {
    /// A locally authored batch is stored and has reached the worker quorum.
    OurBatch(Digest, WorkerId),
    /// The worker indicates it received a batch's digest from another authority.
    OthersBatch(Digest, WorkerId),
}

/// Per-primary counters for the dedicated ABA transport, shared only by its
/// sender, ingress handler, and observer. Local ABA self-delivery uses no socket.
#[cfg(feature = "benchmark")]
#[derive(Clone, Default)]
struct AbaByteCounters {
    sent: Arc<AtomicU64>,
    received: Arc<AtomicU64>,
}

#[cfg(feature = "benchmark")]
impl AbaByteCounters {
    fn spawn() -> Self {
        let counters = Self::default();
        let started = Instant::now();
        info!("Benchmark ABA instrumentation version 1");
        // Establish a zero baseline before starting either ABA socket task.
        counters.log_sample(started);
        let observer = counters.clone();
        tokio::spawn(async move {
            loop {
                sleep(Duration::from_secs(1)).await;
                // Keep sampling during idle periods as well. Rate denominators
                // use the monotonic elapsed delta, never ABA active duration.
                observer.log_sample(started);
            }
        });
        counters
    }

    fn log_sample(&self, started: Instant) {
        // Wall time aligns observations with other logs; only Instant provides
        // the denominator, so a wall-clock correction cannot change the rate.
        match SystemTime::now().duration_since(UNIX_EPOCH) {
            Ok(at) => info!(
                "Benchmark ABA bytes at_us {} elapsed_us {} sent {} received {}",
                at.as_micros(),
                started.elapsed().as_micros(),
                self.sent.load(std::sync::atomic::Ordering::Relaxed),
                self.received.load(std::sync::atomic::Ordering::Relaxed),
            ),
            Err(error) => log::warn!("Benchmark ABA timestamp unavailable: {}", error),
        }
    }
}

fn spawn_aba_broadcaster(
    name: PublicKey,
    committee: Committee,
    mut signature_service: SignatureService,
    mut rx_messages: Receiver<Vec<Vec<u8>>>,
    #[cfg(feature = "benchmark")] aba_bytes: AbaByteCounters,
) {
    tokio::spawn(async move {
        let addresses: Vec<_> = committee
            .others_primaries(&name)
            .iter()
            .map(|(_, address)| address.aba_to_aba)
            .collect();
        #[cfg(not(feature = "benchmark"))]
        let mut network = crate::adversary::reliable_sender();
        #[cfg(feature = "benchmark")]
        let mut network = crate::adversary::reliable_sender_with_counter(aba_bytes.sent);
        let mut pending = FuturesUnordered::new();

        loop {
            tokio::select! {
                Some(mut messages) = rx_messages.recv() => {
                    // Coalesce only ABA batches already queued; never stall a broadcast
                    // on a sleep timer when no additional ABA traffic is waiting.
                    for _ in 1..32 {
                        match rx_messages.try_recv() {
                            Ok(mut more) => messages.append(&mut more),
                            Err(_) => break,
                        }
                    }
                    let groups = if crate::adversary::schedule_aba() {
                        crate::adversary::group_aba_messages(messages)
                    } else { vec![messages] };
                    for messages in groups {
                        let payload = bincode::serialize(&messages)
                            .expect("Failed to serialize ABA batch");
                        let message = ConsensusNetworkMessage::new(
                            payload,
                            name,
                            &mut signature_service,
                        ).await;
                        let bytes = bincode::serialize(&message)
                            .expect("Failed to serialize ABA network message");
                        pending.extend(network.broadcast(addresses.clone(), Bytes::from(bytes)).await);
                    }
                }
                Some(_) = pending.next(), if !pending.is_empty() => {}
                else => break,
            }
        }
    });
}

fn spawn_consensus_router(
    mut rx_consensus: Receiver<ConsensusCommand>,
    tx_consensus_commands: Sender<ConsensusCommand>,
    tx_aba_broadcast: Sender<Vec<Vec<u8>>>,
) {
    tokio::spawn(async move {
        let mut spool = crate::aba_spool::AbaSpool::default();
        let mut input_closed = false;
        while !input_closed || !spool.is_empty() {
            tokio::select! {
                permit = tx_aba_broadcast.reserve(), if !spool.is_empty() => {
                    permit.expect("ABA broadcaster stopped").send(spool.pop().await);
                }
                command = rx_consensus.recv(), if !input_closed => match command {
                    Some(ConsensusCommand::AbaBroadcast(batch)) => {
                        if spool.is_empty() {
                            match tx_aba_broadcast.try_send(batch) {
                                Ok(()) => continue,
                                Err(tokio::sync::mpsc::error::TrySendError::Full(batch)) => spool.push(batch).await,
                                Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => panic!("ABA broadcaster stopped"),
                            }
                        } else {
                            spool.push(batch).await;
                        }
                    }
                    Some(command) => tx_consensus_commands.send(command).await.expect("Core stopped"),
                    None => input_closed = true,
                }
            }
        }
    });
}

pub struct Primary;

impl Primary {
    pub fn spawn(
        keypair: KeyPair,
        committee: Committee,
        parameters: Parameters,
        store: Store,
        tx_consensus: Sender<ConsensusMessage>,
        rx_consensus: Receiver<ConsensusCommand>,
    ) {
        Self::spawn_inner(
            keypair,
            committee,
            parameters,
            store,
            ConsensusSender::Ordinary(tx_consensus),
            rx_consensus,
            None,
        );
    }

    pub fn spawn_with_leader_ingress(
        keypair: KeyPair,
        committee: Committee,
        parameters: Parameters,
        store: Store,
        tx_consensus: Sender<ConsensusMessage>,
        rx_consensus: Receiver<ConsensusCommand>,
        leaders: Sender<Header>,
    ) {
        Self::spawn_inner(
            keypair,
            committee,
            parameters,
            store,
            ConsensusSender::Ordinary(tx_consensus),
            rx_consensus,
            Some(leaders),
        );
    }

    pub fn spawn_with_grade_ingress(
        keypair: KeyPair,
        committee: Committee,
        parameters: Parameters,
        store: Store,
        tx_consensus: Sender<GradeEnvelope<ConsensusMessage>>,
        rx_consensus: Receiver<ConsensusCommand>,
        leaders: Sender<Header>,
        grade_one: Sender<GradeEnvelope<Certificate>>,
        grade_two: Sender<GradeEnvelope<Certificate>>,
    ) {
        Self::spawn_inner(
            keypair,
            committee,
            parameters,
            store,
            ConsensusSender::pipeline(tx_consensus, grade_one, grade_two),
            rx_consensus,
            Some(leaders),
        );
    }

    fn spawn_inner(
        keypair: KeyPair,
        committee: Committee,
        parameters: Parameters,
        store: Store,
        tx_consensus: ConsensusSender,
        rx_consensus: Receiver<ConsensusCommand>,
        leaders: Option<Sender<Header>>,
    ) {
        crate::adversary::initialize(keypair.name, &committee)
            .expect("Invalid BENCH_ADVERSARY_CONFIG");
        let (tx_others_digests, rx_others_digests) = channel(CHANNEL_CAPACITY);
        let (tx_our_digests, rx_our_digests) = channel(CHANNEL_CAPACITY);
        let (tx_parents, rx_parents) = channel(CHANNEL_CAPACITY);
        let (tx_headers, rx_headers) = channel(CHANNEL_CAPACITY);
        let (tx_sync_headers, rx_sync_headers) = channel(CHANNEL_CAPACITY);
        let (tx_headers_loopback, rx_headers_loopback) = channel(CHANNEL_CAPACITY);
        let (tx_primary_messages, rx_primary_messages) = channel(CHANNEL_CAPACITY);
        let (tx_verified_votes, rx_verified_votes) = channel(CHANNEL_CAPACITY);
        let vote_prune = Arc::new(VotePruneFilter::default());
        let vote_verifier = Arc::new(SignatureVerifier::new(
            committee.authorities.keys().copied(),
        ));
        let aba_verifier = Arc::clone(&vote_verifier);
        // Keep incoming proposal processing separate from signed control votes.
        let (tx_remote_proposals, rx_remote_proposals) = channel(CHANNEL_CAPACITY);
        let (tx_stored_proposals, rx_stored_proposals) = channel(CHANNEL_CAPACITY);
        let tx_stored_proposals = CoreHeaderSender::new(
            tx_stored_proposals,
            leaders.map(|side| (committee.clone(), side)),
        );
        let (tx_votes, rx_votes) = channel(CHANNEL_CAPACITY);
        let (tx_cert_requests, rx_cert_requests) = channel(CHANNEL_CAPACITY);
        let (tx_consensus_commands, rx_consensus_commands) = channel(CHANNEL_CAPACITY);
        let (tx_aba_broadcast, rx_aba_broadcast) = channel(CHANNEL_CAPACITY);
        let (tx_cleanup, rx_cleanup) = tokio::sync::watch::channel(0);

        spawn_consensus_router(rx_consensus, tx_consensus_commands, tx_aba_broadcast);

        // Write the parameters to the logs.
        parameters.log();

        // Parse the public and secret key of this authority.
        let name = keypair.name;
        let secret = keypair.secret;

        // Atomic variable use to synchronizer all tasks with the latest consensus round. This is only
        // used for cleanup. Core publishes this watermark after applying each committed batch.
        let consensus_round = Arc::new(AtomicU64::new(0));
        let in_flight = ProposalTracker::default();
        #[cfg(feature = "benchmark")]
        let aba_bytes = AbaByteCounters::spawn();

        // Spawn the network receiver listening to messages from the other primaries.
        let mut address = committee
            .primary(&name)
            .expect("Our public key or worker id is not in the committee")
            .primary_to_primary;
        address.set_ip("0.0.0.0".parse().unwrap());
        NetworkReceiver::spawn(
            address,
            /* handler */
            PrimaryReceiverHandler {
                tx_primary_messages,
                tx_remote_proposals,
                in_flight: in_flight.clone(),
                tx_cert_requests: tx_cert_requests.clone(),
                vote_ingress: Some(VoteIngressVerifier {
                    committee: committee.clone(),
                    verifier: vote_verifier,
                    prune: vote_prune.clone(),
                    consensus_round: consensus_round.clone(),
                    gc_depth: parameters.gc_depth,
                    tx_verified_votes,
                }),
            },
        );
        info!(
            "Primary {} listening to primary messages on {}",
            name, address
        );

        // ABA has a dedicated socket and bypasses the GRBC Core input queue.
        let mut address = committee
            .primary(&name)
            .expect("Our public key or worker id is not in the committee")
            .aba_to_aba;
        address.set_ip("0.0.0.0".parse().unwrap());
        NetworkReceiver::spawn(
            address,
            AbaReceiverHandler {
                committee: committee.clone(),
                verifier: aba_verifier,
                tx_consensus: tx_consensus.clone(),
                #[cfg(feature = "benchmark")]
                aba_bytes: aba_bytes.clone(),
            },
        );
        info!("Primary {} listening to ABA messages on {}", name, address);

        // Decouple `OurBatch` from `OthersBatch` on the shared worker->primary TCP
        // connection so Proposer backpressure can never head-of-line block remote
        // batch receipts (`OthersBatch`) needed by PayloadReceiver/HeaderWaiter.
        let (tx_our_digests_ingress, mut rx_our_digests_ingress) =
            tokio::sync::mpsc::unbounded_channel::<(Digest, WorkerId)>();
        let tx_our_digests_proposer = tx_our_digests;
        tokio::spawn(async move {
            while let Some(item) = rx_our_digests_ingress.recv().await {
                if tx_our_digests_proposer.send(item).await.is_err() {
                    break;
                }
            }
        });

        // Spawn the network receiver listening to messages from our workers.
        let mut address = committee
            .primary(&name)
            .expect("Our public key or worker id is not in the committee")
            .worker_to_primary;
        address.set_ip("0.0.0.0".parse().unwrap());
        NetworkReceiver::spawn(
            address,
            /* handler */
            WorkerReceiverHandler {
                tx_our_digests: tx_our_digests_ingress,
                tx_others_digests,
            },
        );
        info!(
            "Primary {} listening to workers messages on {}",
            name, address
        );

        let receipts = ReceiptCache::default();
        let synchronizer = Synchronizer::with_receipts(
            name,
            store.clone(),
            tx_sync_headers,
            receipts.clone(),
        );

        // The `SignatureService` is used to require signatures on specific digests.
        let signature_service = SignatureService::new(secret);
        spawn_aba_broadcaster(
            name,
            committee.clone(),
            signature_service.clone(),
            rx_aba_broadcast,
            #[cfg(feature = "benchmark")]
            aba_bytes,
        );

        spawn_vote_sender(
            name,
            committee.clone(),
            consensus_round.clone(),
            parameters.gc_depth,
            rx_votes,
        );
        let stored_headers = StoredHeaderCache::default();
        spawn_repaired_headers_with_cache(
            store.clone(),
            rx_headers_loopback,
            tx_stored_proposals.clone(),
            stored_headers.clone(),
        );
        spawn_proposal_processors_with_cache(
            name,
            committee.clone(),
            store.clone(),
            consensus_round.clone(),
            parameters.gc_depth,
            rx_remote_proposals,
            synchronizer.clone(),
            rx_headers,
            tx_stored_proposals,
            in_flight.clone(),
            stored_headers,
        );

        // Core handles compact validated headers and GRBC votes.
        let leader_wait = LeaderWaitHint::default();
        let shared_local_votes = LocalVoteCache::default();
        Core::spawn(
            name,
            committee.clone(),
            store.clone(),
            synchronizer,
            signature_service.clone(),
            consensus_round.clone(),
            parameters.gc_depth,
            /* rx_primaries */ rx_primary_messages,
            /* rx_verified_votes */ Some(rx_verified_votes),
            /* vote_prune */ Some(vote_prune),
            rx_stored_proposals,
            in_flight,
            tx_votes.clone(),
            tx_cert_requests,
            tx_consensus,
            /* tx_proposer */ tx_parents,
            leader_wait.clone(),
            shared_local_votes.clone(),
            rx_consensus_commands,
            tx_cleanup,
        );

        // Keeps track of the latest consensus round and allows other tasks to clean up their their internal state
        GarbageCollector::spawn(&name, &committee, rx_cleanup);

        // Only other authors' digests feed the worker availability store.
        PayloadReceiver::spawn_with_cache(store.clone(), rx_others_digests, receipts.clone());

        // Resume a header when all its local worker receipts arrive.
        HeaderWaiter::spawn_with_receipts(
            name,
            committee.clone(),
            store.clone(),
            consensus_round,
            parameters.gc_depth,
            parameters.sync_retry_delay,
            parameters.sync_retry_nodes,
            /* rx_synchronizer */ rx_sync_headers,
            /* tx_core */ tx_headers_loopback,
            Some(receipts),
        );

        // When the `Core` collects enough parent certificates, the `Proposer` generates a new header with new batch
        // digests from our workers and it back to the `Core`.
        Proposer::spawn_with_leader_wait(
            name,
            &committee,
            signature_service,
            parameters.header_size,
            parameters.max_header_delay,
            /* rx_core */ rx_parents,
            /* rx_workers */ rx_our_digests,
            /* tx_core */ tx_headers,
            leader_wait,
        );

        // The `Helper` is dedicated to reply to certificates requests from other primaries.
        Helper::spawn_with_local_votes(
            committee.clone(),
            store,
            rx_cert_requests,
            tx_votes,
            shared_local_votes,
        );

        // NOTE: This log entry is used to compute performance.
        info!(
            "Primary {} successfully booted on {}",
            name,
            committee
                .primary(&name)
                .expect("Our public key or worker id is not in the committee")
                .primary_to_primary
                .ip()
        );
    }
}

#[derive(Clone)]
struct VoteIngressVerifier {
    committee: Committee,
    verifier: Arc<SignatureVerifier>,
    prune: Arc<VotePruneFilter>,
    consensus_round: Arc<AtomicU64>,
    gc_depth: Round,
    tx_verified_votes: Sender<Vec<VerifiedGrbcVote>>,
}

/// Defines how the network receiver handles incoming primary messages.
#[derive(Clone)]
struct PrimaryReceiverHandler {
    tx_primary_messages: Sender<PrimaryMessage>,
    tx_remote_proposals: Sender<QueuedProposal>,
    in_flight: ProposalTracker,
    tx_cert_requests: Sender<RepairRequest>,
    vote_ingress: Option<VoteIngressVerifier>,
}

/// Dedicated ABA ingress. Authentication and decoding happen outside Core;
/// consensus remains the single ordered state mutator.
#[derive(Clone)]
struct AbaReceiverHandler {
    committee: Committee,
    verifier: Arc<SignatureVerifier>,
    tx_consensus: ConsensusSender,
    #[cfg(feature = "benchmark")]
    aba_bytes: AbaByteCounters,
}

#[async_trait]
impl MessageHandler for AbaReceiverHandler {
    async fn dispatch(&self, writer: &mut Writer, serialized: Bytes) -> Result<(), Box<dyn Error>> {
        // The receiver has decoded one complete frame and removed its default
        // four-byte length prefix. Count the signed envelope before validation,
        // including complete invalid frames and duplicate/retried deliveries.
        #[cfg(feature = "benchmark")]
        self.aba_bytes
            .received
            .fetch_add(serialized.len() as u64 + 4, Ordering::Relaxed);
        let message: ConsensusNetworkMessage =
            bincode::deserialize(&serialized).map_err(DagError::SerializationError)?;
        message.verify_with_verifier(&self.committee, &self.verifier)?;
        let batch = bincode::deserialize::<Vec<Vec<u8>>>(&message.payload)
            .map_err(DagError::SerializationError)?;

        let _ = writer.send(Bytes::from("Ack")).await;
        self.tx_consensus
            .send(ConsensusMessage::AbaBatch(message.author, batch))
            .await
            .expect("Failed to deliver ABA batch");
        Ok(())
    }
}

#[async_trait]
impl MessageHandler for PrimaryReceiverHandler {
    async fn dispatch(&self, writer: &mut Writer, serialized: Bytes) -> Result<(), Box<dyn Error>> {
        // Reply with an ACK.
        let _ = writer.send(Bytes::from("Ack")).await;

        // Large frames decode away from runtime threads. Independent TCP
        // connections and queues let votes bypass a full bulk proposal queue.
        let message: PrimaryMessage = if serialized.len() > 64 * 1024 {
            tokio::task::spawn_blocking(move || decode_frame::<PrimaryMessage>(&serialized))
                .await??
        } else {
            decode_frame(&serialized)?
        };
        match message {
            PrimaryMessage::Header(header) => {
                // Register before waiting for space in the bounded bulk queue.
                let guard = self.in_flight.track(&header);
                self.tx_remote_proposals
                    .send((header, guard))
                    .await
                    .expect("Failed to enqueue remote proposal");
            }
            PrimaryMessage::CertificatesRequest(missing, requestor) => self
                .tx_cert_requests
                .send(RepairRequest::Proposals(missing, requestor))
                .await
                .expect("Failed to send primary message"),
            PrimaryMessage::VotesRequest(missing, requestor) => self
                .tx_cert_requests
                .send(RepairRequest::Votes(missing, requestor))
                .await
                .expect("Failed to send vote repair request"),
            PrimaryMessage::GrbcVote(vote) if self.vote_ingress.is_some() => {
                self.dispatch_votes(vec![vote]).await;
            }
            PrimaryMessage::GrbcVoteBatch(batch) if self.vote_ingress.is_some() => {
                self.dispatch_votes(batch.into_votes()).await;
            }
            request => self
                .tx_primary_messages
                .send(request)
                .await
                .expect("Failed to send certificate"),
        }
        Ok(())
    }
}

impl PrimaryReceiverHandler {
    async fn dispatch_votes(&self, votes: Vec<GrbcVote>) {
        let ingress = self
            .vote_ingress
            .as_ref()
            .expect("Checked vote_ingress presence");
        let oldest = ingress
            .consensus_round
            .load(std::sync::atomic::Ordering::Relaxed)
            .saturating_sub(ingress.gc_depth);
        let mut active = Vec::with_capacity(votes.len());
        for vote in votes {
            if vote.round < oldest {
                self.tx_primary_messages
                    .send(PrimaryMessage::GrbcVote(vote))
                    .await
                    .expect("Failed to forward historical GRBC vote");
                continue;
            }
            if ingress.prune.is_redundant(&vote) {
                continue;
            }
            active.push(vote);
        }
        if active.is_empty() {
            return;
        }
        let mut verified = Vec::with_capacity(active.len());
        for result in VerifiedGrbcVote::verify_batch(active, &ingress.committee, &ingress.verifier)
        {
            match result {
                Ok(vote) => verified.push(vote),
                Err(error) => log::warn!("Ignoring primary message: {}", error),
            }
        }
        if !verified.is_empty() {
            ingress
                .tx_verified_votes
                .send(verified)
                .await
                .expect("Failed to send verified GRBC votes");
        }
    }
}

// Both digest-only interfaces must consume the complete frame. A legacy
// inline-batch message must not be accepted as a prefix-compatible header.
pub(crate) fn decode_frame<T: serde::de::DeserializeOwned>(frame: &[u8]) -> bincode::Result<T> {
    bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .with_limit(frame.len() as u64)
        .reject_trailing_bytes()
        .deserialize(frame)
}

/// Defines how the network receiver handles incoming workers messages.
#[derive(Clone)]
struct WorkerReceiverHandler {
    tx_our_digests: tokio::sync::mpsc::UnboundedSender<(Digest, WorkerId)>,
    tx_others_digests: Sender<(Digest, WorkerId)>,
}

#[async_trait]
impl MessageHandler for WorkerReceiverHandler {
    async fn dispatch(
        &self,
        writer: &mut Writer,
        serialized: Bytes,
    ) -> Result<(), Box<dyn Error>> {
        // Acknowledge so worker's ReliableSender can complete delivery.
        let _ = writer.send(Bytes::from("Ack")).await;

        // Deserialize and parse the message.
        match decode_frame(&serialized)? {
            WorkerPrimaryMessage::OurBatch(digest, worker_id) => self
                .tx_our_digests
                .send((digest, worker_id))
                .expect("Failed to send workers' digests"),
            WorkerPrimaryMessage::OthersBatch(digest, worker_id) => self
                .tx_others_digests
                .send((digest, worker_id))
                .await
                .expect("Failed to send workers' digests"),
        }
        Ok(())
    }
}

#[cfg(test)]
mod worker_ingress_tests {
    use super::*;
    use tokio::net::TcpListener;
    use tokio::time::{timeout, Duration};
    use tokio_util::codec::{Framed, LengthDelimitedCodec};

    #[tokio::test]
    async fn our_batch_backpressure_never_blocks_others_batch_on_shared_socket() {
        let (tx_our_bounded, _rx_our_unconsumed) = channel::<(Digest, WorkerId)>(1);
        let (tx_our_ingress, mut rx_our_ingress) =
            tokio::sync::mpsc::unbounded_channel::<(Digest, WorkerId)>();
        let forwarder = tokio::spawn(async move {
            while let Some(item) = rx_our_ingress.recv().await {
                if tx_our_bounded.send(item).await.is_err() {
                    break;
                }
            }
        });
        let (tx_others, mut rx_others) = channel::<(Digest, WorkerId)>(4);

        let handler = WorkerReceiverHandler {
            tx_our_digests: tx_our_ingress,
            tx_others_digests: tx_others,
        };

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let client_fut = tokio::net::TcpStream::connect(addr);
        let (server_res, client_res) = tokio::join!(listener.accept(), client_fut);
        let (server_sock, _) = server_res.unwrap();
        let _client_sock = client_res.unwrap();
        let (mut writer, _) = Framed::new(server_sock, LengthDelimitedCodec::new()).split();

        // Flood OurBatch frames well beyond the bounded Proposer channel capacity (1).
        for i in 0u8..8 {
            let msg = WorkerPrimaryMessage::OurBatch(Digest([i; 32]), 0);
            let bytes = Bytes::from(bincode::serialize(&msg).unwrap());
            timeout(Duration::from_secs(1), handler.dispatch(&mut writer, bytes))
                .await
                .expect("OurBatch must not block WorkerReceiverHandler")
                .unwrap();
        }

        // An OthersBatch arriving immediately after must still reach PayloadReceiver.
        let remote_digest = Digest([99; 32]);
        let msg = WorkerPrimaryMessage::OthersBatch(remote_digest.clone(), 0);
        let bytes = Bytes::from(bincode::serialize(&msg).unwrap());
        timeout(Duration::from_secs(1), handler.dispatch(&mut writer, bytes))
            .await
            .expect("OthersBatch was head-of-line blocked by OurBatch")
            .unwrap();

        let received = timeout(Duration::from_secs(1), rx_others.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(received, (remote_digest, 0));
        forwarder.abort();
    }
}
