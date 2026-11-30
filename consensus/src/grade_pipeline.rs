use super::*;
use primary::{GradeEnvelope, GradeWatermark};

pub(super) struct GradeInputs {
    ordinary: Receiver<GradeEnvelope<ConsensusMessage>>,
    one: Receiver<GradeEnvelope<Certificate>>,
    two: Receiver<GradeEnvelope<Certificate>>,
    next_ordinary: Option<GradeEnvelope<ConsensusMessage>>,
    next_one: Option<GradeEnvelope<Certificate>>,
    next_two: Option<GradeEnvelope<Certificate>>,
    ordinary_closed: bool,
    one_closed: bool,
    two_closed: bool,
    applied: GradeWatermark,
    prefer_one: bool,
}

impl GradeInputs {
    pub(super) fn new(
        ordinary: Receiver<GradeEnvelope<ConsensusMessage>>,
        one: Receiver<GradeEnvelope<Certificate>>,
        two: Receiver<GradeEnvelope<Certificate>>,
    ) -> Self {
        Self {
            ordinary,
            one,
            two,
            next_ordinary: None,
            next_one: None,
            next_two: None,
            ordinary_closed: false,
            one_closed: false,
            two_closed: false,
            applied: GradeWatermark::default(),
            prefer_one: true,
        }
    }

    // A closed sender can still have buffered records. Mark the lane exhausted
    // only after the consumer has actually seen Disconnected or None.
    fn poll_head<T>(rx: &mut Receiver<T>, head: &mut Option<T>, closed: &mut bool) {
        if head.is_some() || *closed {
            return;
        }
        match rx.try_recv() {
            Ok(item) => *head = Some(item),
            Err(mpsc::error::TryRecvError::Disconnected) => *closed = true,
            Err(mpsc::error::TryRecvError::Empty) => {}
        }
    }

    pub(super) async fn recv(
        &mut self,
    ) -> Option<(ConsensusMessage, Option<(GradeWatermark, u64)>)> {
        loop {
            Self::poll_head(
                &mut self.ordinary,
                &mut self.next_ordinary,
                &mut self.ordinary_closed,
            );
            Self::poll_head(&mut self.one, &mut self.next_one, &mut self.one_closed);
            Self::poll_head(&mut self.two, &mut self.next_two, &mut self.two_closed);
            if self.next_ordinary.as_ref().map_or(false, |e| {
                e.before.one <= self.applied.one && e.before.two <= self.applied.two
            }) {
                self.applied.ordinary += 1;
                return Some((self.next_ordinary.take().unwrap().value, None));
            }
            let one_ready = self
                .next_one
                .as_ref()
                .map_or(false, |e| e.before.ordinary <= self.applied.ordinary);
            let two_ready = self.next_two.as_ref().map_or(false, |e| {
                e.before.ordinary <= self.applied.ordinary && e.required_one <= self.applied.one
            });
            if one_ready && (!two_ready || self.prefer_one) {
                let item = self.next_one.take().unwrap();
                self.prefer_one = !two_ready;
                self.applied.one += 1;
                return Some((
                    ConsensusMessage::GradeOne(item.value),
                    Some((item.before, item.required_one)),
                ));
            }
            if two_ready {
                let item = self.next_two.take().unwrap();
                self.prefer_one = true;
                self.applied.two += 1;
                return Some((
                    ConsensusMessage::GradeTwo(item.value),
                    Some((item.before, item.required_one)),
                ));
            }
            // Keep at most one waiting head per lane. A canceled recv (another
            // ingress or a repair timer won) leaves these three heads in place.
            tokio::select! {
                item = self.ordinary.recv(), if self.next_ordinary.is_none() && !self.ordinary_closed => {
                    self.ordinary_closed = item.is_none();
                    self.next_ordinary = item;
                }
                item = self.one.recv(), if self.next_one.is_none() && !self.one_closed => {
                    self.one_closed = item.is_none();
                    self.next_one = item;
                }
                item = self.two.recv(), if self.next_two.is_none() && !self.two_closed => {
                    self.two_closed = item.is_none();
                    self.next_two = item;
                }
                else => {
                    assert!(self.next_ordinary.is_none() && self.next_one.is_none() && self.next_two.is_none(), "Closed grade input with an unpublished prerequisite");
                    return None;
                }
            }
        }
    }
}
