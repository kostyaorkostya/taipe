//! Pure sans-IO request queue, coalescing, `connection_ttl` margin, and retry
//! state machine for the Web UI query transport.

use std::collections::{BTreeMap, VecDeque};
use std::time::Duration;

use taipe_core::log::TopicId;
use taipe_core::registry::TopicPage;
use taipe_core::search::{Page, Shown};
use taipe_wire::query::{Failure, Limits, ListArgs, Reason, SearchArgs, ShowArgs};
use taipe_wire::{Backoff, Random};

/// Monotonic identifier assigned to each enqueued request.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct QueueRequestId(pub u64);

/// Logical slot used to coalesce superseded requests without blocking
/// unrelated concurrent views (for example a deep-linked Search + Show).
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub enum RequestSlot {
    Topics,
    Search,
    Sessions,
    Session,
    Show,
    /// Distinct slot for auxiliary requests such as `Show` continuations,
    /// earlier/later context loads, or inline session expansions.
    Auxiliary(u64),
}

#[derive(Clone, PartialEq, Debug)]
pub enum QueryPayload {
    List(ListArgs),
    Search {
        topic: Option<TopicId>,
        args: SearchArgs,
    },
    Show {
        topic: Option<TopicId>,
        args: ShowArgs,
    },
}

#[derive(Clone, PartialEq, Debug)]
pub enum QueryAnswer {
    List(TopicPage),
    Search(Page),
    Show(Shown),
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum ConnectionLoss {
    End(Reason),
    UnexpectedClose,
    HandshakeFailed(String),
    Protocol(String),
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum QueueError {
    BusyExhausted,
    ConnectionLost(ConnectionLoss),
    Cancelled,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum DeliverError {
    Failure(Failure),
    Queue(QueueError),
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum RetryReason {
    Busy,
    Unavailable,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct RetryStatus {
    pub id: QueueRequestId,
    pub slot: RequestSlot,
    pub reason: RetryReason,
    pub ready_at_ms: u64,
    pub remaining_ms: u64,
    pub total_waited_ms: u64,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ConnectionPhase {
    IdleClosed,
    Connecting,
    Ready {
        max_in_flight: usize,
        expires_at_ms: u64,
    },
    Draining {
        expires_at_ms: u64,
    },
}

#[derive(Clone, PartialEq, Debug)]
pub enum QueueAction {
    Connect,
    CloseConnection,
    Send {
        id: QueueRequestId,
        payload: QueryPayload,
    },
    Deliver {
        id: QueueRequestId,
        slot: RequestSlot,
        outcome: Result<QueryAnswer, DeliverError>,
    },
}

#[derive(Clone, Debug)]
struct QueuedRequest {
    id: QueueRequestId,
    slot: RequestSlot,
    generation: u64,
    payload: QueryPayload,
    busy_waited_ms: u64,
    unavailable_retried: bool,
    transport_retried: bool,
}

#[derive(Clone, Debug)]
struct WaitingRetry {
    request: QueuedRequest,
    reason: RetryReason,
    ready_at_ms: u64,
}

/// Sans-IO request queue enforcing `limits.max_in_flight`, request coalescing,
/// the 10 s `connection_ttl` margin, `BUSY`/`UNAVAILABLE` backoff, and single
/// read-only auto-retry after transient connection closes.
#[derive(Debug)]
pub struct RequestQueue {
    phase: ConnectionPhase,
    next_id: u64,
    latest_generation: BTreeMap<RequestSlot, u64>,
    queued: VecDeque<QueuedRequest>,
    in_flight: VecDeque<QueuedRequest>,
    waiting_retry: Vec<WaitingRetry>,
}

impl Default for RequestQueue {
    fn default() -> Self {
        Self::new()
    }
}

impl RequestQueue {
    /// Margin before `connection_ttl` expiry during which no new request starts
    /// (`docs/spec/wire.md` "Lifetime").
    pub const CONNECTION_TTL_MARGIN_MS: u64 = 10_000;
    /// Minimum wait before retrying a `REASON_BUSY` refusal (`docs/spec/search.md`).
    pub const MIN_BUSY_RETRY_MS: u64 = 500;
    /// Maximum cumulative wait across retries for a busy/unavailable server.
    pub const MAX_BUSY_WAIT_MS: u64 = 30_000;
    /// Maximum jittered wait before the single `REASON_UNAVAILABLE` retry.
    pub const MAX_UNAVAILABLE_RETRY_MS: u64 = 1_000;

    pub fn new() -> Self {
        Self {
            phase: ConnectionPhase::IdleClosed,
            next_id: 1,
            latest_generation: BTreeMap::new(),
            queued: VecDeque::new(),
            in_flight: VecDeque::new(),
            waiting_retry: Vec::new(),
        }
    }

    pub fn phase(&self) -> ConnectionPhase {
        self.phase
    }

    pub fn queued_len(&self) -> usize {
        self.queued.len()
    }

    pub fn in_flight_len(&self) -> usize {
        self.in_flight.len()
    }

    pub fn is_superseded(&self, slot: RequestSlot, generation: u64) -> bool {
        Self::generation_superseded(&self.latest_generation, slot, generation)
    }

    fn generation_superseded(
        latest_generation: &BTreeMap<RequestSlot, u64>,
        slot: RequestSlot,
        generation: u64,
    ) -> bool {
        latest_generation
            .get(&slot)
            .is_some_and(|&latest| generation < latest)
    }

    /// Returns the earliest retry timer deadline, if any request is waiting on
    /// backoff.
    pub fn next_deadline_ms(&self) -> Option<u64> {
        self.waiting_retry
            .iter()
            .filter(|item| !self.is_superseded(item.request.slot, item.request.generation))
            .map(|item| item.ready_at_ms)
            .min()
    }

    /// Returns the earliest active retry banner, if any request is waiting on
    /// backoff.
    pub fn active_retry(&self, now_ms: u64) -> Option<RetryStatus> {
        self.waiting_retry
            .iter()
            .filter(|item| !self.is_superseded(item.request.slot, item.request.generation))
            .min_by_key(|item| item.ready_at_ms)
            .map(|item| RetryStatus {
                id: item.request.id,
                slot: item.request.slot,
                reason: item.reason,
                ready_at_ms: item.ready_at_ms,
                remaining_ms: item.ready_at_ms.saturating_sub(now_ms),
                total_waited_ms: item.request.busy_waited_ms,
            })
    }

    /// Enqueues `payload` in `slot`, coalescing any queued or retry-waiting
    /// request in the same slot and marking any in-flight request in that slot
    /// as superseded.
    pub fn enqueue(
        &mut self,
        slot: RequestSlot,
        payload: QueryPayload,
        now_ms: u64,
    ) -> (QueueRequestId, Vec<QueueAction>) {
        let generation = self.bump_generation(slot);
        self.queued.retain(|item| item.slot != slot);
        self.waiting_retry.retain(|item| item.request.slot != slot);

        let id = QueueRequestId(self.next_id);
        self.next_id += 1;
        self.queued.push_back(QueuedRequest {
            id,
            slot,
            generation,
            payload,
            busy_waited_ms: 0,
            unavailable_retried: false,
            transport_retried: false,
        });

        let mut actions = Vec::new();
        self.pump(now_ms, &mut actions);
        (id, actions)
    }

    pub fn on_connected(
        &mut self,
        limits: Limits,
        lifetime_ms: u64,
        now_ms: u64,
    ) -> Vec<QueueAction> {
        let max_in_flight = usize::try_from(limits.max_in_flight)
            .unwrap_or(usize::MAX)
            .max(1);
        let expires_at_ms = now_ms.saturating_add(lifetime_ms);
        self.phase = ConnectionPhase::Ready {
            max_in_flight,
            expires_at_ms,
        };
        let mut actions = Vec::new();
        self.pump(now_ms, &mut actions);
        actions
    }

    /// Processes a verified response (or server [`Failure`]) for an in-flight
    /// request. Superseded responses are discarded silently.
    pub fn on_response(
        &mut self,
        id: QueueRequestId,
        result: Result<QueryAnswer, Failure>,
        now_ms: u64,
        random: &dyn Random,
    ) -> Vec<QueueAction> {
        let mut actions = Vec::new();
        let Some(pos) = self.in_flight.iter().position(|item| item.id == id) else {
            return actions;
        };
        let Some(mut request) = self.in_flight.remove(pos) else {
            return actions;
        };

        if self.is_superseded(request.slot, request.generation) {
            self.pump(now_ms, &mut actions);
            return actions;
        }

        match result {
            Ok(answer) => {
                actions.push(QueueAction::Deliver {
                    id: request.id,
                    slot: request.slot,
                    outcome: Ok(answer),
                });
            }
            Err(Failure::Busy { retry_after_ms }) => {
                let wait_ms = u64::from(retry_after_ms).max(Self::MIN_BUSY_RETRY_MS);
                self.schedule_retry(request, RetryReason::Busy, wait_ms, now_ms, &mut actions);
            }
            Err(Failure::Unavailable) if !request.unavailable_retried => {
                request.unavailable_retried = true;
                let drawn = Backoff::new(
                    Duration::from_millis(Self::MAX_UNAVAILABLE_RETRY_MS),
                    Duration::from_millis(Self::MAX_UNAVAILABLE_RETRY_MS),
                )
                .next(random);
                let wait_ms = u64::try_from(drawn.as_millis())
                    .unwrap_or(Self::MAX_UNAVAILABLE_RETRY_MS)
                    .min(Self::MAX_UNAVAILABLE_RETRY_MS);
                self.schedule_retry(
                    request,
                    RetryReason::Unavailable,
                    wait_ms,
                    now_ms,
                    &mut actions,
                );
            }
            Err(failure) => {
                actions.push(QueueAction::Deliver {
                    id: request.id,
                    slot: request.slot,
                    outcome: Err(DeliverError::Failure(failure)),
                });
            }
        }

        self.pump(now_ms, &mut actions);
        actions
    }

    /// Processes a server `End` message.
    ///
    /// `Idle`, `Expired`, and `Shutdown` auto-retry interrupted in-flight
    /// requests once on a fresh connection; `Idle` and `Expired` with no
    /// in-flight work transition silently to [`ConnectionPhase::IdleClosed`].
    pub fn on_server_end(&mut self, reason: Reason, now_ms: u64) -> Vec<QueueAction> {
        let mut actions = Vec::new();
        self.phase = ConnectionPhase::IdleClosed;
        let in_flight: Vec<QueuedRequest> = self.in_flight.drain(..).collect();

        match reason {
            Reason::Idle | Reason::Expired | Reason::Shutdown => {
                self.retry_or_fail_interrupted(
                    in_flight,
                    &ConnectionLoss::End(reason),
                    &mut actions,
                );
            }
            Reason::Busy { retry_after_ms } => {
                let wait_ms = u64::from(retry_after_ms).max(Self::MIN_BUSY_RETRY_MS);
                let queued: Vec<QueuedRequest> = self.queued.drain(..).collect();
                for request in in_flight.into_iter().chain(queued) {
                    if !self.is_superseded(request.slot, request.generation) {
                        self.schedule_retry(
                            request,
                            RetryReason::Busy,
                            wait_ms,
                            now_ms,
                            &mut actions,
                        );
                    }
                }
            }
            Reason::Done | Reason::Protocol | Reason::Unspecified => {
                for request in in_flight {
                    if !self.is_superseded(request.slot, request.generation) {
                        actions.push(QueueAction::Deliver {
                            id: request.id,
                            slot: request.slot,
                            outcome: Err(DeliverError::Queue(QueueError::ConnectionLost(
                                ConnectionLoss::End(reason),
                            ))),
                        });
                    }
                }
            }
        }

        self.pump(now_ms, &mut actions);
        actions
    }

    /// Fails or retries affected requests when a connection closes or fails.
    ///
    /// Post-handshake unexpected closes auto-retry in-flight requests once;
    /// handshake and protocol errors fail affected requests without retrying.
    pub fn on_transport_closed(&mut self, loss: &ConnectionLoss, now_ms: u64) -> Vec<QueueAction> {
        let mut actions = Vec::new();
        let was_connecting = self.phase == ConnectionPhase::Connecting;
        self.phase = ConnectionPhase::IdleClosed;
        let in_flight: Vec<QueuedRequest> = self.in_flight.drain(..).collect();

        match loss {
            ConnectionLoss::UnexpectedClose if !was_connecting => {
                self.retry_or_fail_interrupted(in_flight, loss, &mut actions);
            }
            ConnectionLoss::UnexpectedClose
            | ConnectionLoss::HandshakeFailed(_)
            | ConnectionLoss::Protocol(_)
            | ConnectionLoss::End(_) => {
                for request in in_flight {
                    if !self.is_superseded(request.slot, request.generation) {
                        actions.push(QueueAction::Deliver {
                            id: request.id,
                            slot: request.slot,
                            outcome: Err(DeliverError::Queue(QueueError::ConnectionLost(
                                loss.clone(),
                            ))),
                        });
                    }
                }
                if was_connecting {
                    let queued: Vec<QueuedRequest> = self.queued.drain(..).collect();
                    for request in queued {
                        if !self.is_superseded(request.slot, request.generation) {
                            actions.push(QueueAction::Deliver {
                                id: request.id,
                                slot: request.slot,
                                outcome: Err(DeliverError::Queue(QueueError::ConnectionLost(
                                    loss.clone(),
                                ))),
                            });
                        }
                    }
                }
            }
        }

        self.pump(now_ms, &mut actions);
        actions
    }

    /// Advances retry timers and connection TTL checks to `now_ms`.
    pub fn tick(&mut self, now_ms: u64) -> Vec<QueueAction> {
        let mut actions = Vec::new();
        let mut ready = Vec::new();
        let mut remaining = Vec::new();
        let waiting = std::mem::take(&mut self.waiting_retry);
        for item in waiting {
            if self.is_superseded(item.request.slot, item.request.generation) {
                continue;
            }
            if item.ready_at_ms <= now_ms {
                ready.push(item.request);
            } else {
                remaining.push(item);
            }
        }
        self.waiting_retry = remaining;
        ready.sort_by_key(|req| req.id);
        for req in ready {
            self.queued.push_back(req);
        }
        self.pump(now_ms, &mut actions);
        actions
    }

    /// Cancels active retry timers (all slots when `slot` is `None`, or a
    /// single slot) and delivers [`QueueError::Cancelled`].
    pub fn cancel_retry(&mut self, slot: Option<RequestSlot>, now_ms: u64) -> Vec<QueueAction> {
        let mut actions = Vec::new();
        let mut remaining = Vec::new();
        let waiting = std::mem::take(&mut self.waiting_retry);
        for item in waiting {
            let matches = slot.is_none_or(|target| item.request.slot == target);
            if matches {
                if !self.is_superseded(item.request.slot, item.request.generation) {
                    actions.push(QueueAction::Deliver {
                        id: item.request.id,
                        slot: item.request.slot,
                        outcome: Err(DeliverError::Queue(QueueError::Cancelled)),
                    });
                }
            } else {
                remaining.push(item);
            }
        }
        self.waiting_retry = remaining;
        self.pump(now_ms, &mut actions);
        actions
    }

    /// Supersedes any queued, retry-waiting, or in-flight request in `slot`.
    pub fn cancel_slot(&mut self, slot: RequestSlot) {
        self.bump_generation(slot);
        self.queued.retain(|item| item.slot != slot);
        self.waiting_retry.retain(|item| item.request.slot != slot);
    }

    /// Resets the queue on operator `Disconnect`, closing any active
    /// connection.
    pub fn disconnect(&mut self) -> Vec<QueueAction> {
        let needs_close = self.phase != ConnectionPhase::IdleClosed;
        self.phase = ConnectionPhase::IdleClosed;
        self.queued.clear();
        self.waiting_retry.clear();
        self.in_flight.clear();
        for generation in self.latest_generation.values_mut() {
            *generation = generation.saturating_add(1);
        }
        if needs_close {
            vec![QueueAction::CloseConnection]
        } else {
            Vec::new()
        }
    }

    fn bump_generation(&mut self, slot: RequestSlot) -> u64 {
        let entry = self.latest_generation.entry(slot).or_insert(0);
        *entry = entry.saturating_add(1);
        *entry
    }

    fn schedule_retry(
        &mut self,
        mut request: QueuedRequest,
        reason: RetryReason,
        wait_ms: u64,
        now_ms: u64,
        actions: &mut Vec<QueueAction>,
    ) {
        let next_total = request.busy_waited_ms.saturating_add(wait_ms);
        if next_total > Self::MAX_BUSY_WAIT_MS {
            let err = match reason {
                RetryReason::Busy => DeliverError::Queue(QueueError::BusyExhausted),
                RetryReason::Unavailable => DeliverError::Failure(Failure::Unavailable),
            };
            actions.push(QueueAction::Deliver {
                id: request.id,
                slot: request.slot,
                outcome: Err(err),
            });
            return;
        }
        request.busy_waited_ms = next_total;
        self.waiting_retry.push(WaitingRetry {
            request,
            reason,
            ready_at_ms: now_ms.saturating_add(wait_ms),
        });
    }

    fn retry_or_fail_interrupted(
        &mut self,
        in_flight: Vec<QueuedRequest>,
        loss: &ConnectionLoss,
        actions: &mut Vec<QueueAction>,
    ) {
        let mut to_requeue = Vec::new();
        for mut request in in_flight {
            if self.is_superseded(request.slot, request.generation) {
                continue;
            }
            if request.transport_retried {
                actions.push(QueueAction::Deliver {
                    id: request.id,
                    slot: request.slot,
                    outcome: Err(DeliverError::Queue(QueueError::ConnectionLost(
                        loss.clone(),
                    ))),
                });
            } else {
                request.transport_retried = true;
                to_requeue.push(request);
            }
        }
        for request in to_requeue.into_iter().rev() {
            self.queued.push_front(request);
        }
    }

    fn pump(&mut self, now_ms: u64, actions: &mut Vec<QueueAction>) {
        let latest = &self.latest_generation;
        self.queued
            .retain(|item| !Self::generation_superseded(latest, item.slot, item.generation));

        match self.phase {
            ConnectionPhase::IdleClosed => {
                if !self.queued.is_empty() {
                    self.phase = ConnectionPhase::Connecting;
                    actions.push(QueueAction::Connect);
                }
            }
            ConnectionPhase::Connecting => {}
            ConnectionPhase::Ready {
                max_in_flight,
                expires_at_ms,
            } => {
                let near_expiry =
                    now_ms.saturating_add(Self::CONNECTION_TTL_MARGIN_MS) >= expires_at_ms;
                if near_expiry {
                    if self.in_flight.is_empty() {
                        actions.push(QueueAction::CloseConnection);
                        if self.queued.is_empty() {
                            self.phase = ConnectionPhase::IdleClosed;
                        } else {
                            self.phase = ConnectionPhase::Connecting;
                            actions.push(QueueAction::Connect);
                        }
                    } else {
                        self.phase = ConnectionPhase::Draining { expires_at_ms };
                    }
                    return;
                }
                while self.in_flight.len() < max_in_flight
                    && let Some(request) = self.queued.pop_front()
                {
                    actions.push(QueueAction::Send {
                        id: request.id,
                        payload: request.payload.clone(),
                    });
                    self.in_flight.push_back(request);
                }
            }
            ConnectionPhase::Draining { .. } => {
                if self.in_flight.is_empty() {
                    actions.push(QueueAction::CloseConnection);
                    if self.queued.is_empty() {
                        self.phase = ConnectionPhase::IdleClosed;
                    } else {
                        self.phase = ConnectionPhase::Connecting;
                        actions.push(QueueAction::Connect);
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use taipe_core::search::Query;
    use taipe_wire::RandomError;

    use super::*;

    struct FixedRandom(u8);

    impl Random for FixedRandom {
        fn fill(&self, bytes: &mut [u8]) -> Result<(), RandomError> {
            bytes.fill(self.0);
            Ok(())
        }
    }

    fn search_payload(term: &str) -> QueryPayload {
        QueryPayload::Search {
            topic: None,
            args: SearchArgs {
                query: Query {
                    terms: vec![term.to_owned()],
                    ..Query::default()
                },
            },
        }
    }

    fn show_payload(entry: &str) -> QueryPayload {
        QueryPayload::Show {
            topic: None,
            args: ShowArgs {
                entry: entry.to_owned(),
                before: 3,
                after: 3,
                from: None,
            },
        }
    }

    fn empty_page() -> QueryAnswer {
        QueryAnswer::Search(Page {
            hits: Vec::new(),
            next: None,
        })
    }

    fn empty_shown() -> QueryAnswer {
        QueryAnswer::Show(Shown {
            entries: Vec::new(),
            more_before: false,
            more_after: false,
        })
    }

    #[test]
    fn respects_max_in_flight_one_and_two_and_preserves_distinct_slots() {
        let mut queue = RequestQueue::new();
        let (search_id, actions) = queue.enqueue(RequestSlot::Search, search_payload("alpha"), 0);
        assert_eq!(actions, vec![QueueAction::Connect]);

        let (show_id, actions) = queue.enqueue(RequestSlot::Show, show_payload("zyxwvuts"), 0);
        assert_eq!(actions, []);

        let actions = queue.on_connected(Limits { max_in_flight: 1 }, 60_000, 100);
        assert_eq!(
            actions,
            vec![QueueAction::Send {
                id: search_id,
                payload: search_payload("alpha"),
            }]
        );
        assert_eq!(queue.in_flight_len(), 1);
        assert_eq!(queue.queued_len(), 1);

        let actions = queue.on_response(search_id, Ok(empty_page()), 200, &FixedRandom(0));
        assert_eq!(
            actions,
            vec![
                QueueAction::Deliver {
                    id: search_id,
                    slot: RequestSlot::Search,
                    outcome: Ok(empty_page()),
                },
                QueueAction::Send {
                    id: show_id,
                    payload: show_payload("zyxwvuts"),
                },
            ]
        );

        let mut q2 = RequestQueue::new();
        let (s1, _) = q2.enqueue(RequestSlot::Search, search_payload("alpha"), 0);
        let (sh1, _) = q2.enqueue(RequestSlot::Show, show_payload("zyxwvuts"), 0);
        let actions = q2.on_connected(Limits { max_in_flight: 2 }, 60_000, 100);
        assert_eq!(actions.len(), 2);
        assert!(matches!(actions[0], QueueAction::Send { id, .. } if id == s1));
        assert!(matches!(actions[1], QueueAction::Send { id, .. } if id == sh1));
    }

    #[test]
    fn coalesces_superseded_queued_requests_and_ignores_stale_in_flight_responses() {
        let mut queue = RequestQueue::new();
        let (id1, _) = queue.enqueue(RequestSlot::Show, show_payload("zzzzzzzz"), 0);
        let _ = queue.on_connected(Limits { max_in_flight: 1 }, 60_000, 10);

        let (_id2, a2) = queue.enqueue(RequestSlot::Show, show_payload("yyyyyyyy"), 20);
        let (_id3, a3) = queue.enqueue(RequestSlot::Show, show_payload("xxxxxxxx"), 30);
        let (id4, a4) = queue.enqueue(RequestSlot::Show, show_payload("wwwwwwww"), 40);
        assert!(a2.is_empty() && a3.is_empty() && a4.is_empty());
        assert_eq!(queue.queued_len(), 1);

        let actions = queue.on_response(id1, Ok(empty_shown()), 50, &FixedRandom(0));
        assert_eq!(
            actions,
            vec![QueueAction::Send {
                id: id4,
                payload: show_payload("wwwwwwww"),
            }]
        );

        let actions = queue.on_response(id4, Ok(empty_shown()), 60, &FixedRandom(0));
        assert_eq!(
            actions,
            vec![QueueAction::Deliver {
                id: id4,
                slot: RequestSlot::Show,
                outcome: Ok(empty_shown()),
            }]
        );
    }

    #[test]
    fn enforces_ten_second_connection_ttl_margin_and_drains_before_reconnecting() {
        let mut queue = RequestQueue::new();
        let (id1, _) = queue.enqueue(RequestSlot::Search, search_payload("one"), 0);
        let _ = queue.on_connected(Limits { max_in_flight: 2 }, 60_000, 1_000);
        let (id2, actions) = queue.enqueue(RequestSlot::Show, show_payload("zyxwvuts"), 51_000);
        assert_eq!(actions, []);
        assert_eq!(
            queue.phase(),
            ConnectionPhase::Draining {
                expires_at_ms: 61_000
            }
        );

        let actions = queue.on_response(id1, Ok(empty_page()), 51_100, &FixedRandom(0));
        assert_eq!(
            actions,
            vec![
                QueueAction::Deliver {
                    id: id1,
                    slot: RequestSlot::Search,
                    outcome: Ok(empty_page()),
                },
                QueueAction::CloseConnection,
                QueueAction::Connect,
            ]
        );
        assert_eq!(queue.phase(), ConnectionPhase::Connecting);

        let actions = queue.on_connected(Limits { max_in_flight: 2 }, 60_000, 51_200);
        assert_eq!(
            actions,
            vec![QueueAction::Send {
                id: id2,
                payload: show_payload("zyxwvuts"),
            }]
        );
    }

    #[test]
    fn retries_busy_with_floor_cap_and_cancel() {
        let mut queue = RequestQueue::new();
        let (id, _) = queue.enqueue(RequestSlot::Search, search_payload("busy"), 0);
        let _ = queue.on_connected(Limits { max_in_flight: 2 }, 120_000, 0);

        let actions = queue.on_response(
            id,
            Err(Failure::Busy {
                retry_after_ms: 100,
            }),
            1_000,
            &FixedRandom(0),
        );
        assert_eq!(actions, []);
        assert_eq!(queue.next_deadline_ms(), Some(1_500));
        let banner = queue.active_retry(1_200).unwrap();
        assert_eq!(banner.reason, RetryReason::Busy);
        assert_eq!(banner.remaining_ms, 300);
        assert_eq!(banner.total_waited_ms, 500);

        assert_eq!(queue.tick(1_499), []);
        let actions = queue.tick(1_500);
        assert_eq!(
            actions,
            vec![QueueAction::Send {
                id,
                payload: search_payload("busy"),
            }]
        );

        let _ = queue.on_response(
            id,
            Err(Failure::Busy {
                retry_after_ms: 2_000,
            }),
            2_000,
            &FixedRandom(0),
        );
        let actions = queue.cancel_retry(Some(RequestSlot::Search), 2_100);
        assert_eq!(
            actions,
            vec![QueueAction::Deliver {
                id,
                slot: RequestSlot::Search,
                outcome: Err(DeliverError::Queue(QueueError::Cancelled)),
            }]
        );
        assert_eq!(queue.next_deadline_ms(), None);

        let (id2, _) = queue.enqueue(RequestSlot::Search, search_payload("busy2"), 3_000);
        let _ = queue.on_response(
            id2,
            Err(Failure::Busy {
                retry_after_ms: 20_000,
            }),
            3_100,
            &FixedRandom(0),
        );
        let _ = queue.tick(23_100);
        let actions = queue.on_response(
            id2,
            Err(Failure::Busy {
                retry_after_ms: 11_000,
            }),
            23_200,
            &FixedRandom(0),
        );
        assert_eq!(
            actions,
            vec![QueueAction::Deliver {
                id: id2,
                slot: RequestSlot::Search,
                outcome: Err(DeliverError::Queue(QueueError::BusyExhausted)),
            }]
        );
    }

    #[test]
    fn retries_unavailable_once_within_one_second() {
        let mut queue = RequestQueue::new();
        let (id, _) = queue.enqueue(RequestSlot::Search, search_payload("unavail"), 0);
        let _ = queue.on_connected(Limits { max_in_flight: 2 }, 60_000, 0);

        let actions = queue.on_response(id, Err(Failure::Unavailable), 1_000, &FixedRandom(0x42));
        assert_eq!(actions, []);
        let deadline = queue.next_deadline_ms().unwrap();
        assert!((1_000..=2_000).contains(&deadline), "deadline={deadline}");
        assert_eq!(
            queue.active_retry(1_000).unwrap().reason,
            RetryReason::Unavailable
        );

        let actions = queue.tick(deadline);
        assert_eq!(actions.len(), 1);
        assert!(matches!(actions[0], QueueAction::Send { id: sent, .. } if sent == id));

        let actions = queue.on_response(
            id,
            Err(Failure::Unavailable),
            deadline + 50,
            &FixedRandom(0x42),
        );
        assert_eq!(
            actions,
            vec![QueueAction::Deliver {
                id,
                slot: RequestSlot::Search,
                outcome: Err(DeliverError::Failure(Failure::Unavailable)),
            }]
        );
    }

    #[test]
    fn auto_retries_once_on_idle_expired_shutdown_and_unexpected_close() {
        for trigger in [
            ConnectionLoss::End(Reason::Idle),
            ConnectionLoss::End(Reason::Expired),
            ConnectionLoss::End(Reason::Shutdown),
            ConnectionLoss::UnexpectedClose,
        ] {
            let mut queue = RequestQueue::new();
            let (id, _) = queue.enqueue(RequestSlot::Search, search_payload("retry"), 0);
            let _ = queue.on_connected(Limits { max_in_flight: 2 }, 60_000, 10);

            let actions = match &trigger {
                ConnectionLoss::End(reason) => queue.on_server_end(*reason, 100),
                other => queue.on_transport_closed(other, 100),
            };
            assert_eq!(actions, vec![QueueAction::Connect], "{trigger:?}");

            let actions = queue.on_connected(Limits { max_in_flight: 2 }, 60_000, 200);
            assert_eq!(
                actions,
                vec![QueueAction::Send {
                    id,
                    payload: search_payload("retry"),
                }],
                "{trigger:?}"
            );

            let actions = match &trigger {
                ConnectionLoss::End(reason) => queue.on_server_end(*reason, 300),
                other => queue.on_transport_closed(other, 300),
            };
            assert_eq!(
                actions,
                vec![QueueAction::Deliver {
                    id,
                    slot: RequestSlot::Search,
                    outcome: Err(DeliverError::Queue(QueueError::ConnectionLost(
                        trigger.clone(),
                    ))),
                }],
                "{trigger:?}"
            );
            assert_eq!(queue.phase(), ConnectionPhase::IdleClosed);
        }
    }

    #[test]
    fn idle_close_without_in_flight_requests_stays_clean_and_disconnect_clears() {
        let mut queue = RequestQueue::new();
        let _ = queue.on_connected(Limits { max_in_flight: 2 }, 60_000, 0);
        let actions = queue.on_server_end(Reason::Idle, 30_000);
        assert_eq!(actions, []);
        assert_eq!(queue.phase(), ConnectionPhase::IdleClosed);

        let _ = queue.enqueue(
            RequestSlot::Topics,
            QueryPayload::List(ListArgs { after: None }),
            31_000,
        );
        assert_eq!(queue.disconnect(), vec![QueueAction::CloseConnection]);
        assert_eq!(queue.queued_len(), 0);
        assert_eq!(queue.phase(), ConnectionPhase::IdleClosed);
        assert_eq!(queue.disconnect(), []);
    }

    #[test]
    fn end_busy_handshake_failure_cancel_slot_and_idle_ttl_reconnect() {
        let mut queue = RequestQueue::new();
        let (id, actions) = queue.enqueue(RequestSlot::Search, search_payload("one"), 0);
        assert_eq!(actions, vec![QueueAction::Connect]);

        let loss = ConnectionLoss::HandshakeFailed("timed out".to_owned());
        let actions = queue.on_transport_closed(&loss, 10_000);
        assert_eq!(
            actions,
            vec![QueueAction::Deliver {
                id,
                slot: RequestSlot::Search,
                outcome: Err(DeliverError::Queue(QueueError::ConnectionLost(loss))),
            }]
        );

        let (id2, _) = queue.enqueue(RequestSlot::Search, search_payload("two"), 11_000);
        let _ = queue.on_connected(Limits { max_in_flight: 1 }, 60_000, 11_100);
        let actions = queue.on_server_end(
            Reason::Busy {
                retry_after_ms: 250,
            },
            11_200,
        );
        assert_eq!(actions, []);
        assert_eq!(queue.next_deadline_ms(), Some(11_700));
        assert_eq!(queue.tick(11_700), vec![QueueAction::Connect]);
        let actions = queue.on_connected(Limits { max_in_flight: 1 }, 60_000, 11_800);
        assert_eq!(
            actions,
            vec![QueueAction::Send {
                id: id2,
                payload: search_payload("two"),
            }]
        );

        queue.cancel_slot(RequestSlot::Search);
        assert_eq!(
            queue.on_response(id2, Ok(empty_page()), 11_900, &FixedRandom(0)),
            []
        );

        let (_id3, actions) = queue.enqueue(RequestSlot::Show, show_payload("zzzzzzzz"), 62_000);
        assert_eq!(
            actions,
            vec![QueueAction::CloseConnection, QueueAction::Connect]
        );
    }

    #[test]
    fn terminal_end_protocol_close_and_busy_with_queued_work_behave_correctly() {
        for reason in [Reason::Protocol, Reason::Done] {
            let mut queue = RequestQueue::new();
            let (id, _) = queue.enqueue(RequestSlot::Search, search_payload("term"), 0);
            let _ = queue.on_connected(Limits { max_in_flight: 1 }, 60_000, 10);
            let actions = queue.on_server_end(reason, 20);
            assert_eq!(
                actions,
                vec![QueueAction::Deliver {
                    id,
                    slot: RequestSlot::Search,
                    outcome: Err(DeliverError::Queue(QueueError::ConnectionLost(
                        ConnectionLoss::End(reason),
                    ))),
                }]
            );
            assert_eq!(queue.phase(), ConnectionPhase::IdleClosed);
        }

        let mut connecting = RequestQueue::new();
        let (cid, _) = connecting.enqueue(RequestSlot::Search, search_payload("conn"), 0);
        let actions = connecting.on_transport_closed(&ConnectionLoss::UnexpectedClose, 10);
        assert_eq!(
            actions,
            vec![QueueAction::Deliver {
                id: cid,
                slot: RequestSlot::Search,
                outcome: Err(DeliverError::Queue(QueueError::ConnectionLost(
                    ConnectionLoss::UnexpectedClose,
                ))),
            }]
        );
        assert_eq!(connecting.phase(), ConnectionPhase::IdleClosed);

        let mut proto = RequestQueue::new();
        let (pid, _) = proto.enqueue(RequestSlot::Search, search_payload("proto"), 0);
        let _ = proto.on_connected(Limits { max_in_flight: 1 }, 60_000, 10);
        let loss = ConnectionLoss::Protocol("bad mac".to_owned());
        let actions = proto.on_transport_closed(&loss, 20);
        assert_eq!(
            actions,
            vec![QueueAction::Deliver {
                id: pid,
                slot: RequestSlot::Search,
                outcome: Err(DeliverError::Queue(QueueError::ConnectionLost(loss))),
            }]
        );

        let mut busy_both = RequestQueue::new();
        let (b1, _) = busy_both.enqueue(RequestSlot::Search, search_payload("a"), 0);
        let (b2, _) = busy_both.enqueue(RequestSlot::Show, show_payload("zzzzzzzz"), 0);
        let _ = busy_both.on_connected(Limits { max_in_flight: 1 }, 60_000, 10);
        assert_eq!(busy_both.in_flight_len(), 1);
        assert_eq!(busy_both.queued_len(), 1);
        assert_eq!(
            busy_both.on_server_end(
                Reason::Busy {
                    retry_after_ms: 600
                },
                20
            ),
            []
        );
        assert_eq!(busy_both.queued_len(), 0);
        assert_eq!(busy_both.next_deadline_ms(), Some(620));
        assert_eq!(busy_both.tick(620), vec![QueueAction::Connect]);
        let dispatched = busy_both.on_connected(Limits { max_in_flight: 2 }, 60_000, 630);
        assert_eq!(dispatched.len(), 2);
        assert!(matches!(dispatched[0], QueueAction::Send { id, .. } if id == b1));
        assert!(matches!(dispatched[1], QueueAction::Send { id, .. } if id == b2));
    }

    #[test]
    fn selective_cancel_retry_and_enqueue_supersede_waiting_retries() {
        let mut cancel_q = RequestQueue::new();
        let (search_id, _) = cancel_q.enqueue(RequestSlot::Search, search_payload("s"), 0);
        let (show_id, _) = cancel_q.enqueue(RequestSlot::Show, show_payload("zzzzzzzz"), 0);
        let _ = cancel_q.on_connected(Limits { max_in_flight: 2 }, 60_000, 10);
        let _ = cancel_q.on_response(
            search_id,
            Err(Failure::Busy {
                retry_after_ms: 1_000,
            }),
            20,
            &FixedRandom(0),
        );
        let _ = cancel_q.on_response(
            show_id,
            Err(Failure::Busy {
                retry_after_ms: 2_000,
            }),
            20,
            &FixedRandom(0),
        );
        let cancelled_search = cancel_q.cancel_retry(Some(RequestSlot::Search), 30);
        assert_eq!(
            cancelled_search,
            vec![QueueAction::Deliver {
                id: search_id,
                slot: RequestSlot::Search,
                outcome: Err(DeliverError::Queue(QueueError::Cancelled)),
            }]
        );
        assert_eq!(cancel_q.next_deadline_ms(), Some(2_020));
        let cancelled_rest = cancel_q.cancel_retry(None, 40);
        assert_eq!(
            cancelled_rest,
            vec![QueueAction::Deliver {
                id: show_id,
                slot: RequestSlot::Show,
                outcome: Err(DeliverError::Queue(QueueError::Cancelled)),
            }]
        );
        assert_eq!(cancel_q.next_deadline_ms(), None);

        let (old_id, _) = cancel_q.enqueue(RequestSlot::Search, search_payload("old"), 50);
        let _ = cancel_q.on_response(
            old_id,
            Err(Failure::Busy {
                retry_after_ms: 1_000,
            }),
            60,
            &FixedRandom(0),
        );
        let (new_id, actions) = cancel_q.enqueue(RequestSlot::Search, search_payload("new"), 70);
        assert_eq!(
            actions,
            vec![QueueAction::Send {
                id: new_id,
                payload: search_payload("new"),
            }]
        );
        assert_eq!(cancel_q.next_deadline_ms(), None);
        assert_eq!(cancel_q.tick(2_000), []);
    }
}
