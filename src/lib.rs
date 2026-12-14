//! Pure-Rust, runtime-agnostic `#![no_std]` + `alloc` Sequenced Reliable
//! Point-to-Point Delivery state machines generic over any ordered producer
//! identifier `P`.
//!
//! Provides Akka/Pekko-style sequenced at-least-once / effectively-once delivery
//! state machines ([`ReliableProducerState`] and [`ReliableConsumerState`]):
//!
//! - **Bounded unconfirmed window:** [`ReliableProducerConfig::max_in_flight`]
//!   bounds unacknowledged messages in memory.
//! - **Cumulative confirmations & redelivery:** [`ReliableProducerState`] emits
//!   event-sourced [`ProducerEvent<M>`] values so unacknowledged messages survive
//!   producer restarts and redeliver cleanly until acknowledged.
//! - **Idempotent consumer deduplication:** [`ReliableConsumerState`] tracks the
//!   highest contiguously confirmed sequence number per `producer_id`, returning
//!   [`ConsumerDecision::Duplicate`] on re-deliveries so domain side effects
//!   execute **at most once** while still re-acknowledging the producer to unblock
//!   its window.

#![no_std]
#![forbid(unsafe_code)]
#![warn(missing_docs, missing_debug_implementations)]
#![cfg_attr(doc, deny(rustdoc::broken_intra_doc_links))]

extern crate alloc;
#[cfg(test)]
extern crate std;

use alloc::{collections::BTreeMap, vec::Vec};
use core::{fmt, time::Duration};

/// Default maximum distinct producers tracked by one [`ReliableConsumerState`].
pub const DEFAULT_MAX_TRACKED_PRODUCERS: usize = 65_536;

/// Sequenced payload envelope sent from a reliable producer to a reliable consumer.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct DeliveryEnvelope<P, M> {
    /// Stable logical identity of the sending producer.
    pub producer_id: P,
    /// Strictly increasing 1-based sequence number assigned by the producer.
    pub seq_nr: u64,
    /// Domain payload to deliver exactly once.
    pub payload: M,
}

/// Cumulative delivery acknowledgment returned by a consumer to `producer_id`.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct DeliveryAck<P> {
    /// Producer whose messages up to `confirmed_seq_nr` have been durably accepted.
    pub producer_id: P,
    /// Highest contiguous 1-based sequence number confirmed by the consumer.
    pub confirmed_seq_nr: u64,
}

/// Errors returned by [`encode_delivery_ack_str`] and [`decode_delivery_ack_str`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeliveryAckCodecError {
    /// UTF-8 producer identifier byte length exceeded `u16::MAX`.
    ProducerIdTooLong {
        /// Actual UTF-8 byte length.
        len: usize,
        /// Maximum supported byte length (`u16::MAX`).
        max: usize,
    },
    /// Input buffer was shorter than the minimum 10-byte ack header/trailer.
    Truncated,
    /// Input buffer length did not match `2 + id_len + 8`.
    MalformedLength {
        /// Expected exact byte length.
        expected: usize,
        /// Actual input byte length.
        actual: usize,
    },
    /// Embedded `producer_id` bytes were not valid UTF-8.
    InvalidUtf8,
}

impl fmt::Display for DeliveryAckCodecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ProducerIdTooLong { len, max } => {
                write!(f, "producer_id byte length {len} exceeds maximum {max}")
            }
            Self::Truncated => f.write_str("truncated DeliveryAck payload"),
            Self::MalformedLength { expected, actual } => {
                write!(
                    f,
                    "malformed DeliveryAck length: expected {expected} bytes, got {actual}"
                )
            }
            Self::InvalidUtf8 => f.write_str("invalid UTF-8 producer_id in DeliveryAck"),
        }
    }
}

impl core::error::Error for DeliveryAckCodecError {}

/// Encodes a string-keyed delivery acknowledgment in compact little-endian wire format
/// (`[id_len: u16][id_utf8][confirmed_seq_nr: u64]`).
pub fn encode_delivery_ack_str(
    producer_id: &str,
    confirmed_seq_nr: u64,
    out: &mut Vec<u8>,
) -> Result<(), DeliveryAckCodecError> {
    let id_bytes = producer_id.as_bytes();
    let len = u16::try_from(id_bytes.len()).map_err(|_| {
        DeliveryAckCodecError::ProducerIdTooLong {
            len: id_bytes.len(),
            max: usize::from(u16::MAX),
        }
    })?;
    out.reserve(2 + id_bytes.len() + 8);
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(id_bytes);
    out.extend_from_slice(&confirmed_seq_nr.to_le_bytes());
    Ok(())
}

/// Zero-copy decoder for wire payloads produced by [`encode_delivery_ack_str`].
pub fn decode_delivery_ack_str(bytes: &[u8]) -> Result<(&str, u64), DeliveryAckCodecError> {
    if bytes.len() < 10 {
        return Err(DeliveryAckCodecError::Truncated);
    }
    let id_len = u16::from_le_bytes([bytes[0], bytes[1]]) as usize;
    let expected = 2usize.saturating_add(id_len).saturating_add(8);
    if bytes.len() != expected {
        return Err(DeliveryAckCodecError::MalformedLength {
            expected,
            actual: bytes.len(),
        });
    }
    let id_str = core::str::from_utf8(&bytes[2..2 + id_len])
        .map_err(|_| DeliveryAckCodecError::InvalidUtf8)?;
    let seq_off = 2 + id_len;
    let confirmed_seq_nr = u64::from_le_bytes([
        bytes[seq_off],
        bytes[seq_off + 1],
        bytes[seq_off + 2],
        bytes[seq_off + 3],
        bytes[seq_off + 4],
        bytes[seq_off + 5],
        bytes[seq_off + 6],
        bytes[seq_off + 7],
    ]);
    Ok((id_str, confirmed_seq_nr))
}

/// Errors produced by [`ReliableProducerState`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReliableDeliveryError {
    /// The producer's bounded unconfirmed window (`max_in_flight`) is currently full.
    WindowFull {
        /// Current number of unacknowledged messages in flight.
        in_flight: usize,
        /// Configured maximum unconfirmed window size.
        max_in_flight: usize,
    },
    /// The 64-bit sequence counter is exhausted.
    SequenceOverflow,
}

impl fmt::Display for ReliableDeliveryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::WindowFull {
                in_flight,
                max_in_flight,
            } => write!(
                f,
                "reliable producer unconfirmed window full ({in_flight}/{max_in_flight})"
            ),
            Self::SequenceOverflow => f.write_str("reliable producer sequence number overflow"),
        }
    }
}

impl core::error::Error for ReliableDeliveryError {}

/// Configuration for [`ReliableProducerState`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ReliableProducerConfig {
    /// Maximum number of unacknowledged messages kept in flight (default `64`).
    pub max_in_flight: usize,
    /// Recommended periodic redelivery interval for unacknowledged envelopes (default `500ms`).
    pub redelivery_interval: Duration,
}

impl Default for ReliableProducerConfig {
    fn default() -> Self {
        Self {
            max_in_flight: 64,
            redelivery_interval: Duration::from_millis(500),
        }
    }
}

impl ReliableProducerConfig {
    /// Sets the maximum unconfirmed window size (`>= 1`).
    #[must_use]
    pub const fn with_max_in_flight(mut self, max_in_flight: usize) -> Self {
        self.max_in_flight = if max_in_flight == 0 { 1 } else { max_in_flight };
        self
    }

    /// Sets the periodic redelivery interval.
    #[must_use]
    pub const fn with_redelivery_interval(mut self, interval: Duration) -> Self {
        self.redelivery_interval = interval;
        self
    }
}

/// Event-sourced state transition recorded by a reliable producer.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum ProducerEvent<M> {
    /// A new message was assigned `seq_nr` and queued for reliable delivery.
    Enqueued {
        /// Monotonic 1-based delivery sequence number.
        seq_nr: u64,
        /// Message payload to deliver.
        payload: M,
    },
    /// Cumulative consumer confirmation up through `seq_nr`.
    Confirmed {
        /// Highest confirmed sequence number.
        seq_nr: u64,
    },
}

/// Event-sourced state machine tracking unconfirmed reliable deliveries for one producer.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ReliableProducerState<P, M> {
    producer_id: P,
    config: ReliableProducerConfig,
    next_seq_nr: u64,
    confirmed_seq_nr: u64,
    unconfirmed: BTreeMap<u64, M>,
}

impl<P, M> ReliableProducerState<P, M> {
    /// Creates an empty producer state for `producer_id`.
    pub fn new(producer_id: P, config: ReliableProducerConfig) -> Self {
        Self {
            producer_id,
            config: ReliableProducerConfig {
                max_in_flight: config.max_in_flight.max(1),
                redelivery_interval: config.redelivery_interval,
            },
            next_seq_nr: 1,
            confirmed_seq_nr: 0,
            unconfirmed: BTreeMap::new(),
        }
    }

    /// Returns this producer's logical identifier.
    #[inline]
    pub const fn producer_id(&self) -> &P {
        &self.producer_id
    }

    /// Returns the configured [`ReliableProducerConfig`].
    #[inline]
    pub const fn config(&self) -> ReliableProducerConfig {
        self.config
    }

    /// Returns the next 1-based sequence number that will be assigned on enqueue.
    #[inline]
    pub const fn next_seq_nr(&self) -> u64 {
        self.next_seq_nr
    }

    /// Returns the highest cumulatively confirmed sequence number (`0` if none yet).
    #[inline]
    pub const fn confirmed_seq_nr(&self) -> u64 {
        self.confirmed_seq_nr
    }

    /// Returns the number of currently unacknowledged in-flight messages.
    #[inline]
    pub fn unconfirmed_count(&self) -> usize {
        self.unconfirmed.len()
    }

    /// Returns `true` when the unconfirmed window has reached `max_in_flight`.
    #[inline]
    pub fn is_window_full(&self) -> bool {
        self.unconfirmed.len() >= self.config.max_in_flight
    }

    /// Validates capacity and constructs a [`ProducerEvent::Enqueued`] for durable persistence
    /// without mutating in-memory state yet (fold via [`Self::apply_event`] after commit).
    pub fn prepare_enqueue(&self, payload: M) -> Result<ProducerEvent<M>, ReliableDeliveryError> {
        if self.unconfirmed.len() >= self.config.max_in_flight {
            return Err(ReliableDeliveryError::WindowFull {
                in_flight: self.unconfirmed.len(),
                max_in_flight: self.config.max_in_flight,
            });
        }
        if self.next_seq_nr == u64::MAX {
            return Err(ReliableDeliveryError::SequenceOverflow);
        }
        Ok(ProducerEvent::Enqueued {
            seq_nr: self.next_seq_nr,
            payload,
        })
    }

    /// Validates an incoming [`DeliveryAck`], returning `Some(ProducerEvent::Confirmed)`
    /// iff it matches this producer and advances [`Self::confirmed_seq_nr`] within the
    /// range of already-enqueued sequence numbers.
    pub fn prepare_confirm(&self, ack: &DeliveryAck<P>) -> Option<ProducerEvent<M>>
    where
        P: PartialEq,
    {
        if ack.producer_id != self.producer_id {
            return None;
        }
        let highest_sent = self.next_seq_nr.saturating_sub(1);
        if ack.confirmed_seq_nr <= self.confirmed_seq_nr || ack.confirmed_seq_nr > highest_sent {
            return None;
        }
        Some(ProducerEvent::Confirmed {
            seq_nr: ack.confirmed_seq_nr,
        })
    }

    /// Deterministically folds a committed [`ProducerEvent<M>`] into producer state.
    pub fn apply_event(&mut self, event: &ProducerEvent<M>)
    where
        M: Clone,
    {
        match event {
            ProducerEvent::Enqueued { seq_nr, payload } => {
                if *seq_nr >= self.next_seq_nr {
                    self.next_seq_nr = seq_nr.saturating_add(1);
                }
                if *seq_nr > self.confirmed_seq_nr {
                    self.unconfirmed.insert(*seq_nr, payload.clone());
                }
            }
            ProducerEvent::Confirmed { seq_nr } => {
                if *seq_nr > self.confirmed_seq_nr {
                    self.confirmed_seq_nr = *seq_nr;
                    self.unconfirmed.retain(|&k, _| k > self.confirmed_seq_nr);
                }
            }
        }
    }

    /// Returns all currently unconfirmed messages wrapped as [`DeliveryEnvelope<P, M>`]
    /// in strict ascending sequence order for initial dispatch or periodic redelivery.
    pub fn unconfirmed_envelopes(&self) -> Vec<DeliveryEnvelope<P, M>>
    where
        P: Clone,
        M: Clone,
    {
        self.unconfirmed
            .iter()
            .map(|(&seq_nr, payload)| DeliveryEnvelope {
                producer_id: self.producer_id.clone(),
                seq_nr,
                payload: payload.clone(),
            })
            .collect()
    }

    /// Returns the single unconfirmed [`DeliveryEnvelope<P, M>`] at `seq_nr`, if still unconfirmed.
    pub fn envelope_at(&self, seq_nr: u64) -> Option<DeliveryEnvelope<P, M>>
    where
        P: Clone,
        M: Clone,
    {
        self.unconfirmed.get(&seq_nr).map(|payload| DeliveryEnvelope {
            producer_id: self.producer_id.clone(),
            seq_nr,
            payload: payload.clone(),
        })
    }
}

/// Event-sourced confirmation record persisted by a reliable consumer alongside its
/// domain event to guarantee exactly-once side effects across crashes and redeliveries.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ConsumerConfirmEvent<P> {
    /// Producer whose sequence was confirmed.
    pub producer_id: P,
    /// Confirmed 1-based sequence number.
    pub seq_nr: u64,
}

/// Decision returned by [`ReliableConsumerState::evaluate`] for an incoming [`DeliveryEnvelope`].
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum ConsumerDecision<P> {
    /// Exact next expected sequence (`last_confirmed + 1`): apply domain logic and
    /// durably record `confirm` before replying with `ack`.
    Process {
        /// Confirmation event to persist atomically with domain state.
        confirm: ConsumerConfirmEvent<P>,
        /// Acknowledgment to send back to the producer after commit.
        ack: DeliveryAck<P>,
    },
    /// Already processed (`1 <= seq_nr <= last_confirmed`): skip domain execution and
    /// immediately resend `ack` so the producer clears its unconfirmed window.
    Duplicate {
        /// Cumulative acknowledgment reflecting the consumer's durable watermark.
        ack: DeliveryAck<P>,
    },
    /// Out-of-order gap (`seq_nr == 0` or `seq_nr > last_confirmed + 1`): do NOT execute
    /// domain logic; optionally hint `last_confirmed` so the producer redelivers the gap.
    OutOfOrder {
        /// Next contiguous sequence expected by this consumer.
        expected: u64,
        /// Received sequence number.
        received: u64,
        /// Last confirmed watermark (`None` if nothing confirmed yet for this producer).
        last_confirmed: Option<DeliveryAck<P>>,
    },
}

/// Idempotent consumer-side deduplication state tracking the highest contiguously
/// confirmed sequence number per producer `P`.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ReliableConsumerState<P: Ord> {
    confirmed: BTreeMap<P, u64>,
    max_producers: usize,
}

impl<P: Ord> Default for ReliableConsumerState<P> {
    fn default() -> Self {
        Self::new()
    }
}

impl<P: Ord> ReliableConsumerState<P> {
    /// Creates an empty consumer deduplication table with [`DEFAULT_MAX_TRACKED_PRODUCERS`].
    pub const fn new() -> Self {
        Self {
            confirmed: BTreeMap::new(),
            max_producers: DEFAULT_MAX_TRACKED_PRODUCERS,
        }
    }

    /// Creates an empty consumer deduplication table capped at `max_producers` entries (`>= 1`).
    pub fn with_max_producers(max_producers: usize) -> Self {
        Self {
            confirmed: BTreeMap::new(),
            max_producers: max_producers.max(1),
        }
    }

    /// Returns the highest contiguously confirmed sequence number for `producer_id` (`0` if none).
    #[inline]
    pub fn last_confirmed_for(&self, producer_id: &P) -> u64 {
        self.confirmed.get(producer_id).copied().unwrap_or(0)
    }

    /// Returns the number of distinct producers currently tracked.
    #[inline]
    pub fn tracked_producers(&self) -> usize {
        self.confirmed.len()
    }

    /// Evaluates `envelope` against the consumer's durable deduplication state without mutating it.
    ///
    /// - `seq_nr == 0` or `seq_nr > last_confirmed + 1` -> [`ConsumerDecision::OutOfOrder`].
    /// - `1 <= seq_nr <= last_confirmed` -> [`ConsumerDecision::Duplicate`] (re-ack, skip domain logic).
    /// - `seq_nr == last_confirmed + 1` -> [`ConsumerDecision::Process`] (apply & commit).
    pub fn evaluate<M>(&self, envelope: &DeliveryEnvelope<P, M>) -> ConsumerDecision<P>
    where
        P: Clone,
    {
        let last = self.last_confirmed_for(&envelope.producer_id);
        let expected = last.saturating_add(1);

        if envelope.seq_nr == 0 || envelope.seq_nr > expected {
            let last_confirmed = (last > 0).then(|| DeliveryAck {
                producer_id: envelope.producer_id.clone(),
                confirmed_seq_nr: last,
            });
            return ConsumerDecision::OutOfOrder {
                expected,
                received: envelope.seq_nr,
                last_confirmed,
            };
        }

        if envelope.seq_nr <= last {
            return ConsumerDecision::Duplicate {
                ack: DeliveryAck {
                    producer_id: envelope.producer_id.clone(),
                    confirmed_seq_nr: last,
                },
            };
        }

        ConsumerDecision::Process {
            confirm: ConsumerConfirmEvent {
                producer_id: envelope.producer_id.clone(),
                seq_nr: envelope.seq_nr,
            },
            ack: DeliveryAck {
                producer_id: envelope.producer_id.clone(),
                confirmed_seq_nr: envelope.seq_nr,
            },
        }
    }

    /// Deterministically folds a committed [`ConsumerConfirmEvent`] into deduplication state.
    pub fn apply_confirm(&mut self, event: &ConsumerConfirmEvent<P>)
    where
        P: Clone,
    {
        if let Some(entry) = self.confirmed.get_mut(&event.producer_id) {
            if event.seq_nr > *entry {
                *entry = event.seq_nr;
            }
            return;
        }
        if self.confirmed.len() >= self.max_producers
            && let Some(first_key) = self.confirmed.keys().next().cloned()
        {
            self.confirmed.remove(&first_key);
        }
        self.confirmed
            .insert(event.producer_id.clone(), event.seq_nr);
    }

    /// Exports all `(producer_id, confirmed_seq_nr)` pairs for compact snapshot serialization.
    pub fn snapshot_entries(&self) -> Vec<(P, u64)>
    where
        P: Clone,
    {
        self.confirmed
            .iter()
            .map(|(k, &v)| (k.clone(), v))
            .collect()
    }

    /// Restores deduplication state from snapshot `(producer_id, confirmed_seq_nr)` pairs.
    pub fn restore_entries(&mut self, entries: &[(P, u64)])
    where
        P: Clone,
    {
        self.confirmed.clear();
        for (producer_id, seq_nr) in entries {
            self.apply_confirm(&ConsumerConfirmEvent {
                producer_id: producer_id.clone(),
                seq_nr: *seq_nr,
            });
        }
    }
}

#[cfg(kani)]
mod kani_proofs {
    use super::*;

    #[kani::proof]
    #[kani::unwind(12)]
    fn kani_delivery_ack_str_codec_fidelity() {
        let seq: u64 = kani::any();
        let mut encoded = Vec::with_capacity(16);
        encode_delivery_ack_str("p1", seq, &mut encoded).expect("must encode");
        assert_eq!(encoded.len(), 12);
        let (pid, decoded_seq) = decode_delivery_ack_str(&encoded).expect("must decode");
        assert_eq!(pid, "p1");
        assert_eq!(decoded_seq, seq);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloc::{collections::BTreeSet, vec, vec::Vec};
    use stateright::{Checker, Model, Property};

    #[test]
    fn producer_window_confirm_and_consumer_dedup_decisions() {
        let cfg = ReliableProducerConfig::default().with_max_in_flight(2);
        let mut prod = ReliableProducerState::new("p1", cfg);
        let mut cons = ReliableConsumerState::<&str>::with_max_producers(2);

        let e1 = prod.prepare_enqueue("a").unwrap();
        prod.apply_event(&e1);
        let e2 = prod.prepare_enqueue("b").unwrap();
        prod.apply_event(&e2);
        assert!(prod.is_window_full());
        assert_eq!(
            prod.prepare_enqueue("c"),
            Err(ReliableDeliveryError::WindowFull {
                in_flight: 2,
                max_in_flight: 2
            })
        );

        // Out-of-order envelope 2 before 1 is rejected with expected=1.
        let env2 = prod.envelope_at(2).unwrap();
        assert_eq!(
            cons.evaluate(&env2),
            ConsumerDecision::OutOfOrder {
                expected: 1,
                received: 2,
                last_confirmed: None,
            }
        );

        // Seq 0 is rejected as out-of-order.
        let env0 = DeliveryEnvelope {
            producer_id: "p1",
            seq_nr: 0,
            payload: "bad",
        };
        assert!(matches!(
            cons.evaluate(&env0),
            ConsumerDecision::OutOfOrder { received: 0, .. }
        ));

        // Process 1, then re-evaluate 1 as Duplicate.
        let env1 = prod.envelope_at(1).unwrap();
        let ack1 = match cons.evaluate(&env1) {
            ConsumerDecision::Process { confirm, ack } => {
                cons.apply_confirm(&confirm);
                ack
            }
            other => panic!("expected Process, got {other:?}"),
        };
        assert_eq!(cons.evaluate(&env1), ConsumerDecision::Duplicate { ack: ack1.clone() });

        // Process 2 and confirm cumulatively on producer.
        let ack2 = match cons.evaluate(&env2) {
            ConsumerDecision::Process { confirm, ack } => {
                cons.apply_confirm(&confirm);
                ack
            }
            other => panic!("expected Process, got {other:?}"),
        };
        // Wrong producer ack ignored.
        assert_eq!(
            prod.prepare_confirm(&DeliveryAck {
                producer_id: "other",
                confirmed_seq_nr: 2,
            }),
            None
        );
        // Future ack beyond highest_sent ignored.
        assert_eq!(
            prod.prepare_confirm(&DeliveryAck {
                producer_id: "p1",
                confirmed_seq_nr: 3,
            }),
            None
        );
        let c2 = prod.prepare_confirm(&ack2).unwrap();
        prod.apply_event(&c2);
        assert_eq!(prod.confirmed_seq_nr(), 2);
        assert_eq!(prod.unconfirmed_count(), 0);
        // Stale ack ignored.
        assert_eq!(prod.prepare_confirm(&ack1), None);

        // Bounded max_producers cap eviction & snapshot/restore round-trip.
        cons.apply_confirm(&ConsumerConfirmEvent {
            producer_id: "p2",
            seq_nr: 5,
        });
        cons.apply_confirm(&ConsumerConfirmEvent {
            producer_id: "p3",
            seq_nr: 9,
        });
        assert_eq!(cons.tracked_producers(), 2);
        let snap = cons.snapshot_entries();
        let mut restored = ReliableConsumerState::with_max_producers(2);
        restored.restore_entries(&snap);
        assert_eq!(restored, cons);
    }

    #[test]
    fn delivery_ack_str_codec_round_trip_and_hostile_fuzz() {
        let mut buf = Vec::new();
        encode_delivery_ack_str("prod-42", 987_654_321, &mut buf).unwrap();
        assert_eq!(decode_delivery_ack_str(&buf), Ok(("prod-42", 987_654_321)));

        for cut in 0..buf.len() {
            assert!(decode_delivery_ack_str(&buf[..cut]).is_err());
        }
        let mut extra = buf.clone();
        extra.push(0);
        assert!(matches!(
            decode_delivery_ack_str(&extra),
            Err(DeliveryAckCodecError::MalformedLength { .. })
        ));

        // Invalid UTF-8 rejected cleanly.
        let mut bad_utf8 = Vec::new();
        bad_utf8.extend_from_slice(&2u16.to_le_bytes());
        bad_utf8.extend_from_slice(&[0xff, 0xfe]);
        bad_utf8.extend_from_slice(&1u64.to_le_bytes());
        assert_eq!(
            decode_delivery_ack_str(&bad_utf8),
            Err(DeliveryAckCodecError::InvalidUtf8)
        );

        let mut seed: u64 = 0xDE11_7E21;
        for _ in 0..20_000 {
            seed = seed.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let len = (seed as usize) % 64;
            let mut raw = vec![0u8; len];
            for b in &mut raw {
                seed = seed.wrapping_mul(0x5851_f42d_4c95_7f2d).wrapping_add(1);
                *b = (seed >> 24) as u8;
            }
            let _ = decode_delivery_ack_str(&raw);
        }
    }

    #[derive(Clone, Debug, PartialEq, Eq, Hash)]
    struct ReliableState {
        producer: ReliableProducerState<u8, u8>,
        consumer: ReliableConsumerState<u8>,
        envelopes_in_flight: BTreeSet<(u64, u8)>,
        acks_in_flight: BTreeSet<u64>,
        applied_domain_values: Vec<u8>,
        next_domain_val: u8,
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
    enum ReliableAction {
        EnqueueNext,
        RedeliverUnconfirmed,
        DeliverEnvelope(u64, u8),
        DropEnvelope(u64, u8),
        DeliverAck(u64),
    }

    struct ReliableDeliveryModel {
        total_msgs: u8,
        max_in_flight: usize,
    }

    impl Model for ReliableDeliveryModel {
        type State = ReliableState;
        type Action = ReliableAction;

        fn init_states(&self) -> Vec<Self::State> {
            vec![ReliableState {
                producer: ReliableProducerState::new(
                    1u8,
                    ReliableProducerConfig::default().with_max_in_flight(self.max_in_flight),
                ),
                consumer: ReliableConsumerState::new(),
                envelopes_in_flight: BTreeSet::new(),
                acks_in_flight: BTreeSet::new(),
                applied_domain_values: Vec::new(),
                next_domain_val: 1,
            }]
        }

        fn actions(&self, state: &Self::State, actions: &mut Vec<Self::Action>) {
            if state.next_domain_val <= self.total_msgs && !state.producer.is_window_full() {
                actions.push(ReliableAction::EnqueueNext);
            }
            if state.producer.unconfirmed_count() > 0 {
                actions.push(ReliableAction::RedeliverUnconfirmed);
            }
            for &(seq, val) in &state.envelopes_in_flight {
                actions.push(ReliableAction::DeliverEnvelope(seq, val));
                actions.push(ReliableAction::DropEnvelope(seq, val));
            }
            for &ack_seq in &state.acks_in_flight {
                actions.push(ReliableAction::DeliverAck(ack_seq));
            }
        }

        fn next_state(&self, last: &Self::State, action: Self::Action) -> Option<Self::State> {
            let mut next = last.clone();
            match action {
                ReliableAction::EnqueueNext => {
                    let val = next.next_domain_val;
                    let ev = next.producer.prepare_enqueue(val).ok()?;
                    next.producer.apply_event(&ev);
                    next.next_domain_val += 1;
                    for env in next.producer.unconfirmed_envelopes() {
                        next.envelopes_in_flight.insert((env.seq_nr, env.payload));
                    }
                }
                ReliableAction::RedeliverUnconfirmed => {
                    for env in next.producer.unconfirmed_envelopes() {
                        next.envelopes_in_flight.insert((env.seq_nr, env.payload));
                    }
                }
                ReliableAction::DropEnvelope(seq, val) => {
                    next.envelopes_in_flight.remove(&(seq, val));
                }
                ReliableAction::DeliverEnvelope(seq, val) => {
                    let env = DeliveryEnvelope {
                        producer_id: 1u8,
                        seq_nr: seq,
                        payload: val,
                    };
                    match next.consumer.evaluate(&env) {
                        ConsumerDecision::Process { confirm, ack } => {
                            next.consumer.apply_confirm(&confirm);
                            next.applied_domain_values.push(val);
                            next.acks_in_flight.insert(ack.confirmed_seq_nr);
                        }
                        ConsumerDecision::Duplicate { ack } => {
                            next.acks_in_flight.insert(ack.confirmed_seq_nr);
                        }
                        ConsumerDecision::OutOfOrder { last_confirmed, .. } => {
                            if let Some(ack) = last_confirmed {
                                next.acks_in_flight.insert(ack.confirmed_seq_nr);
                            }
                        }
                    }
                }
                ReliableAction::DeliverAck(ack_seq) => {
                    next.acks_in_flight.remove(&ack_seq);
                    let ack = DeliveryAck {
                        producer_id: 1u8,
                        confirmed_seq_nr: ack_seq,
                    };
                    if let Some(ev) = next.producer.prepare_confirm(&ack) {
                        next.producer.apply_event(&ev);
                    }
                }
            }
            Some(next)
        }

        fn properties(&self) -> Vec<Property<Self>> {
            vec![
                Property::<Self>::always(
                    "exact-once strictly contiguous domain application",
                    |_, s| {
                        s.applied_domain_values
                            .iter()
                            .enumerate()
                            .all(|(i, &v)| usize::from(v) == i + 1)
                    },
                ),
                Property::<Self>::always("bounded unconfirmed window <= max_in_flight", |m, s| {
                    s.producer.unconfirmed_count() <= m.max_in_flight
                }),
                Property::<Self>::always(
                    "producer confirmed_seq_nr <= consumer last_confirmed",
                    |_, s| s.producer.confirmed_seq_nr() <= s.consumer.last_confirmed_for(&1u8),
                ),
                Property::<Self>::sometimes(
                    "all messages delivered and confirmed despite loss/dup/reorder",
                    |m, s| {
                        s.applied_domain_values.len() == usize::from(m.total_msgs)
                            && s.producer.confirmed_seq_nr() == u64::from(m.total_msgs)
                            && s.producer.unconfirmed_count() == 0
                    },
                ),
            ]
        }
    }

    #[test]
    fn stateright_reliable_delivery_exact_once_under_loss_dup_reorder() {
        let model = ReliableDeliveryModel {
            total_msgs: 3,
            max_in_flight: 2,
        };
        model
            .checker()
            .threads(4)
            .spawn_bfs()
            .join()
            .assert_properties();
    }
}
