use crate::{Certificate, ConsensusMessage};
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc::Sender;

/// Counts of events published on this primary's three local consensus channels.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct GradeWatermark {
    pub ordinary: u64,
    pub one: u64,
    pub two: u64,
}

#[derive(Debug)]
pub struct GradeEnvelope<T> {
    /// Counts immediately before this event's publication.
    pub before: GradeWatermark,
    /// For a grade-two record, the one-based grade-one sequence for its exact block.
    pub required_one: u64,
    pub value: T,
}

pub(crate) struct GradeChannels {
    ordinary: Sender<GradeEnvelope<ConsensusMessage>>,
    one: Sender<GradeEnvelope<Certificate>>,
    two: Sender<GradeEnvelope<Certificate>>,
    published: Mutex<GradeWatermark>,
}

#[derive(Clone)]
pub(crate) enum ConsensusSender {
    Ordinary(Sender<ConsensusMessage>),
    Pipeline(Arc<GradeChannels>),
}

impl GradeChannels {
    async fn publish<T>(
        &self,
        channel: &Sender<GradeEnvelope<T>>,
        value: T,
        required_one: u64,
        count: fn(&mut GradeWatermark) -> &mut u64,
    ) -> Result<u64, ()> {
        let permit = channel.reserve().await.map_err(|_| ())?;
        // All producers share this publication point, including network ABA. Waits
        // for capacity happen outside the lock and can be cancelled without a gap.
        let mut published = self.published.lock().unwrap();
        let before = *published;
        let counter = count(&mut published);
        *counter += 1;
        let sequence = *counter;
        permit.send(GradeEnvelope {
            before,
            required_one,
            value,
        });
        Ok(sequence)
    }
}

impl ConsensusSender {
    pub(crate) fn pipeline(
        ordinary: Sender<GradeEnvelope<ConsensusMessage>>,
        one: Sender<GradeEnvelope<Certificate>>,
        two: Sender<GradeEnvelope<Certificate>>,
    ) -> Self {
        Self::Pipeline(Arc::new(GradeChannels {
            ordinary,
            one,
            two,
            published: Mutex::default(),
        }))
    }

    pub(crate) async fn send(&self, message: ConsensusMessage) -> Result<(), ()> {
        match self {
            Self::Ordinary(tx) => tx.send(message).await.map_err(|_| ()),
            Self::Pipeline(ch) => ch
                .publish(&ch.ordinary, message, 0, |w| &mut w.ordinary)
                .await
                .map(|_| ()),
        }
    }

    pub(crate) async fn grade_one(&self, block: Certificate) -> Result<u64, ()> {
        match self {
            Self::Ordinary(tx) => tx
                .send(ConsensusMessage::GradeOne(block))
                .await
                .map(|_| 0)
                .map_err(|_| ()),
            Self::Pipeline(ch) => ch.publish(&ch.one, block, 0, |w| &mut w.one).await,
        }
    }

    pub(crate) async fn grade_two(&self, block: Certificate, required_one: u64) -> Result<(), ()> {
        match self {
            Self::Ordinary(tx) => tx
                .send(ConsensusMessage::GradeTwo(block))
                .await
                .map_err(|_| ()),
            Self::Pipeline(ch) => {
                assert!(
                    required_one > 0,
                    "Grade two must follow its own published grade one"
                );
                ch.publish(&ch.two, block, required_one, |w| &mut w.two)
                    .await
                    .map(|_| ())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::FutureExt;
    use tokio::sync::mpsc::channel;

    fn blocks() -> Vec<Certificate> {
        crate::common::headers()
            .into_iter()
            .map(|header| Certificate {
                header,
                votes: Vec::new(),
            })
            .collect()
    }

    #[tokio::test]
    async fn grade_pipeline_routes_exact_body_and_fences_all_published_grades() {
        let (ordinary, mut normal) = channel(12);
        let (one, mut grades_one) = channel(4);
        let (two, mut grades_two) = channel(4);
        let sender = ConsensusSender::pipeline(ordinary, one, two);
        let network = sender.clone();
        let blocks = blocks();
        let first = sender.grade_one(blocks[0].clone()).await.unwrap();
        sender.grade_one(blocks[1].clone()).await.unwrap();
        sender.grade_two(blocks[0].clone(), first).await.unwrap();
        network
            .send(ConsensusMessage::RoundAdvanced(3))
            .await
            .unwrap();
        sender.grade_one(blocks[2].clone()).await.unwrap();
        let g1 = grades_one
            .try_recv()
            .expect("grade one needs its own queue");
        let g2 = grades_two
            .try_recv()
            .expect("grade two needs its own queue");
        assert_eq!(
            bincode::serialize(&g1.value).unwrap(),
            bincode::serialize(&blocks[0]).unwrap()
        );
        assert_eq!(
            bincode::serialize(&g2.value).unwrap(),
            bincode::serialize(&blocks[0]).unwrap()
        );
        assert_eq!((g1.required_one, g1.before), (0, GradeWatermark::default()));
        assert_eq!(first, 1);
        assert_eq!(g2.required_one, first);
        assert_eq!(
            g2.before,
            GradeWatermark {
                ordinary: 0,
                one: 2,
                two: 0
            }
        );
        let boundary = normal.try_recv().unwrap();
        assert!(matches!(boundary.value, ConsensusMessage::RoundAdvanced(3)));
        assert_eq!(
            boundary.before,
            GradeWatermark {
                ordinary: 0,
                one: 2,
                two: 1
            }
        );
        assert_eq!(grades_one.try_recv().unwrap().before.one, 1);
        assert_eq!(
            grades_one.try_recv().unwrap().before,
            GradeWatermark {
                ordinary: 1,
                one: 2,
                two: 1
            }
        );
        assert!(normal.try_recv().is_err());
    }

    #[tokio::test]
    async fn grade_pipeline_full_and_closed_lane_never_counts_an_unpublished_grade() {
        let (ordinary, mut normal) = channel(16);
        let (one, mut grades_one) = channel(1);
        let (two, mut grades_two) = channel(1);
        let sender = ConsensusSender::pipeline(ordinary, one, two);
        let blocks = blocks();
        let first = sender.grade_one(blocks[0].clone()).await.unwrap();
        {
            let blocked = sender.grade_one(blocks[1].clone());
            tokio::pin!(blocked);
            assert!(
                futures::poll!(&mut blocked).is_pending(),
                "the full G1 queue must apply backpressure"
            );
            sender
                .grade_two(blocks[0].clone(), first)
                .now_or_never()
                .expect("G2 has its own capacity")
                .unwrap();
            sender
                .send(ConsensusMessage::RoundAdvanced(4))
                .now_or_never()
                .expect("control has its own capacity")
                .unwrap();
        }
        assert_eq!(grades_two.try_recv().unwrap().required_one, 1);
        assert_eq!(
            normal.try_recv().unwrap().before,
            GradeWatermark {
                ordinary: 0,
                one: 1,
                two: 1
            }
        );
        grades_one.close();
        assert!(sender.grade_one(blocks[2].clone()).await.is_err());
        sender
            .send(ConsensusMessage::RoundAdvanced(5))
            .await
            .unwrap();
        assert_eq!(
            normal.try_recv().unwrap().before,
            GradeWatermark {
                ordinary: 1,
                one: 1,
                two: 1
            }
        );
    }
}
