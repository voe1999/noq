//! Tests for pacing a queued application datagram to its own size

use alloc::{boxed::Box, sync::Arc, vec, vec::Vec};
use core::{any::Any, num::NonZeroUsize};

use bytes::Bytes;

use super::util::{ConnPair, subscribe};
use crate::{
    Dir, Duration, Instant,
    Side::*,
    Transmit,
    congestion::{Controller, ControllerFactory, ControllerMetrics},
};

/// 1 Mbit/s in bytes/sec: 2 ms of it earn 250 bytes, far less than a full segment
const RATE: u64 = 125_000;

/// A controller with a fixed window and a low pacing rate, whose send quantum of one byte
/// keeps the pacer's capacity at one MTU
#[derive(Debug, Clone)]
struct SlowPacedController {
    window: u64,
}

impl Controller for SlowPacedController {
    fn on_congestion_event(
        &mut self,
        _now: Instant,
        _sent: Instant,
        _is_persistent_congestion: bool,
        _is_ecn: bool,
        _lost_bytes: u64,
        _largest_lost_pn: u64,
    ) {
    }

    fn on_mtu_update(&mut self, _new_mtu: u16) {}

    fn window(&self) -> u64 {
        self.window
    }

    fn metrics(&self) -> ControllerMetrics {
        ControllerMetrics {
            congestion_window: self.window,
            pacing_rate: Some(RATE),
            send_quantum: Some(1),
            ..Default::default()
        }
    }

    fn clone_box(&self) -> Box<dyn Controller> {
        Box::new(self.clone())
    }

    fn initial_window(&self) -> u64 {
        self.window
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }
}

impl ControllerFactory for SlowPacedController {
    fn build(self: Arc<Self>, _now: Instant, _current_mtu: u16) -> Box<dyn Controller> {
        Box::new((*self).clone())
    }
}

/// Connects a pair whose client uses [`SlowPacedController`] with `window`, writes a bulk
/// transfer on the client, and sends at one instant until the client is held back with an
/// empty pacer
///
/// Returns that instant.
fn backlogged_pair(window: u64) -> (ConnPair, Instant) {
    let mut builder = ConnPair::builder().disable_mtud_discovery();
    builder
        .client_transport_cfg
        .congestion_controller_factory(Arc::new(SlowPacedController { window }));
    let mut pair = builder.connect();

    let s = pair.streams(Client).open(Dir::Uni).unwrap();
    pair.send_stream(Client, s)
        .write(&vec![0; 100_000])
        .unwrap();
    // Long enough for the pacer to refill to its capacity of one segment, which the stream
    // data then empties.
    let now = pair.time + Duration::from_millis(20);
    while poll_one_datagram(&mut pair, now).is_some() {}
    (pair, now)
}

fn poll_one_datagram(pair: &mut ConnPair, now: Instant) -> Option<Transmit> {
    let mut buf = Vec::new();
    pair.conn_mut(Client)
        .poll_transmit(now, NonZeroUsize::MIN, &mut buf)
}

fn queue_a_50_byte_datagram(pair: &mut ConnPair) {
    pair.datagrams(Client)
        .send(Bytes::from_static(&[0; 50]), false)
        .unwrap();
}

#[test]
fn a_small_datagram_leaves_once_the_pacer_has_its_size() {
    let _guard = subscribe();
    let (mut pair, blocked_at) = backlogged_pair(u64::MAX / 2);
    let empty = pair.datagrams(Client).send_buffer_space();

    // 2 ms later the pacer holds 250 bytes: a full segment of stream data still waits...
    let later = blocked_at + Duration::from_millis(2);
    assert!(poll_one_datagram(&mut pair, later).is_none());

    // ...but a queued 50 byte datagram leaves in a packet of its own size.
    queue_a_50_byte_datagram(&mut pair);
    assert!(pair.datagrams(Client).send_buffer_space() < empty);
    let transmit = poll_one_datagram(&mut pair, later).expect("the datagram must leave");
    assert!(
        transmit.size > 50 && transmit.size <= 250,
        "the datagram left in a {} byte packet",
        transmit.size
    );
    assert_eq!(pair.datagrams(Client).send_buffer_space(), empty);

    // The packet spent the pacer's tokens, so the stream data waits on.
    assert!(poll_one_datagram(&mut pair, later).is_none());
}

#[test]
fn a_small_datagram_short_of_tokens_wakes_the_connection_once_the_pacer_has_its_size() {
    let _guard = subscribe();
    let (mut pair, blocked_at) = backlogged_pair(u64::MAX / 2);
    let empty = pair.datagrams(Client).send_buffer_space();

    // Right after the pacer was emptied it holds less than the 50 byte datagram's packet.
    queue_a_50_byte_datagram(&mut pair);
    assert!(poll_one_datagram(&mut pair, blocked_at).is_none());

    // The connection asks to be woken once the datagram's packet is paid for, well before a
    // full segment (about 11.6 ms at this rate) is.
    let wake_at = pair
        .conn_mut(Client)
        .poll_timeout()
        .expect("the pacer must arm a timer");
    assert!(
        wake_at <= blocked_at + Duration::from_millis(2),
        "woken {:?} after the pacer was emptied",
        wake_at.saturating_duration_since(blocked_at)
    );
    let transmit = poll_one_datagram(&mut pair, wake_at).expect("the datagram must leave");
    assert!(transmit.size <= 250, "{} byte packet", transmit.size);
    assert_eq!(pair.datagrams(Client).send_buffer_space(), empty);
}

#[test]
fn a_small_datagram_does_not_bypass_the_congestion_window() {
    let _guard = subscribe();
    // Room for one full segment in flight, and not for a second one.
    let (mut pair, blocked_at) = backlogged_pair(1500);
    let empty = pair.datagrams(Client).send_buffer_space();

    // The pacer holds 250 bytes, but the window is full.
    queue_a_50_byte_datagram(&mut pair);
    let later = blocked_at + Duration::from_millis(2);
    assert!(poll_one_datagram(&mut pair, later).is_none());
    assert!(pair.datagrams(Client).send_buffer_space() < empty);
}
