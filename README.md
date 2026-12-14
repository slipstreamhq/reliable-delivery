# `reliable-delivery`

> [!WARNING]
> **NB: Beta software — use with caution.** This crate is in beta and under active development; public APIs and interfaces may change without further notice prior to `1.0`.

Pure-Rust, runtime-agnostic, **`#![no_std]` + `alloc`**, **zero-dependency** sequenced at-least-once / effectively-once point-to-point delivery state machines generic over any ordered producer identifier `P`.

`#![forbid(unsafe_code)]` · Zero dependencies · Event-sourced producer & consumer state machines · Ready for Glommio `io_uring`, Tokio, `smol`, embedded targets, Stateright exhaustive model checking, and Kani SMT verification.

---

## Features

- **Bounded unconfirmed window ([`ReliableProducerState<P, M>`]):** Enforces `max_in_flight`, assigns strictly increasing 1-based sequence numbers, emits event-sourced [`ProducerEvent<M>`] values (`Enqueued` / `Confirmed`) for durable replay across crashes, and yields ordered unconfirmed [`DeliveryEnvelope<P, M>`] batches for periodic redelivery.
- **Idempotent contiguous consumer deduplication ([`ReliableConsumerState<P>`]):** Tracks the highest contiguously confirmed sequence number per producer (with bounded `max_producers` eviction cap), evaluating incoming envelopes into [`ConsumerDecision::Process`], [`ConsumerDecision::Duplicate`] (skip domain side effects, re-ack producer), or [`ConsumerDecision::OutOfOrder`] (gap hint).
- **Zero-copy binary `DeliveryAck` codec:** [`encode_delivery_ack_str`] and [`decode_delivery_ack_str`] encode/decode `[id_len: u16][id_utf8][seq_nr: u64]` with strict length and UTF-8 validation.

---

## Quick Start

```rust
use reliable_delivery::{
    ConsumerDecision, ReliableConsumerState, ReliableProducerConfig, ReliableProducerState,
};

let mut producer = ReliableProducerState::new("producer-1", ReliableProducerConfig::default());
let mut consumer = ReliableConsumerState::<&str>::new();

let ev = producer.prepare_enqueue("order-42").unwrap();
producer.apply_event(&ev);

let env = producer.envelope_at(1).unwrap();
match consumer.evaluate(&env) {
    ConsumerDecision::Process { confirm, ack } => {
        consumer.apply_confirm(&confirm);
        let confirm_ev = producer.prepare_confirm(&ack).unwrap();
        producer.apply_event(&confirm_ev);
    }
    _ => unreachable!(),
}

assert_eq!(producer.confirmed_seq_nr(), 1);
assert_eq!(producer.unconfirmed_count(), 0);
```

---

## Verification

```bash
cargo test
cargo clippy --all-targets -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps
```

Includes unit tests, hostile `DeliveryAck` codec fuzzing, an exhaustive **Stateright BFS** model verifying exact-once contiguous application and bounded windows under packet loss, duplication, and reordering, and a `#[cfg(kani)]` codec proof.

---

## License

Dual-licensed under either [Apache-2.0](LICENSE-APACHE) or [MIT](LICENSE-MIT) at your option.
