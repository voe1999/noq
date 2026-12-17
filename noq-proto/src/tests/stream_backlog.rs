//! Tests for the stream backlog reported to the congestion controller

use alloc::{boxed::Box, sync::Arc, vec, vec::Vec};
use core::{
    any::Any,
    num::NonZeroUsize,
    sync::atomic::{AtomicU64, Ordering},
};

use super::util::{ConnPair, subscribe};
use crate::{
    Dir, Instant,
    Side::*,
    VarInt,
    congestion::{Controller, ControllerFactory},
};

/// Value of [`BacklogRecorder::reported`] before the first report
const NEVER: u64 = u64::MAX;

/// A controller with a fixed window that records the last stream backlog reported to it
#[derive(Debug, Clone)]
struct BacklogRecorder {
    reported: Arc<AtomicU64>,
}

impl Controller for BacklogRecorder {
    fn on_stream_backlog(&mut self, unsent_stream_bytes: u64) {
        self.reported.store(unsent_stream_bytes, Ordering::Relaxed);
    }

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
        4 * 1200
    }

    fn clone_box(&self) -> Box<dyn Controller> {
        Box::new(self.clone())
    }

    fn initial_window(&self) -> u64 {
        self.window()
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }
}

impl ControllerFactory for BacklogRecorder {
    fn build(self: Arc<Self>, _now: Instant, _current_mtu: u16) -> Box<dyn Controller> {
        Box::new((*self).clone())
    }
}

/// Asserts that the client's controller last saw exactly the stream data never sent, and
/// returns it
#[track_caller]
fn assert_reported_exactly(pair: &ConnPair, reported: &AtomicU64) -> u64 {
    let unsent = pair.conn(Client).unsent_stream_data_of_every_stream();
    assert_eq!(reported.load(Ordering::Relaxed), unsent);
    unsent
}

#[test]
fn controller_sees_the_exact_unsent_stream_data() {
    let _guard = subscribe();
    let reported = Arc::new(AtomicU64::new(NEVER));
    let mut builder = ConnPair::builder();
    builder
        .client_transport_cfg
        .congestion_controller_factory(Arc::new(BacklogRecorder {
            reported: reported.clone(),
        }));
    let mut pair = builder.connect();

    // A write is seen as soon as it returns.
    let a = pair.streams(Client).open(Dir::Uni).unwrap();
    pair.send_stream(Client, a).write(&vec![0; 20_000]).unwrap();
    assert_eq!(assert_reported_exactly(&pair, &reported), 20_000);

    // A transmit of one datagram sends part of it, and is seen as soon as it returns.
    let mut buf = Vec::new();
    let _lost = pair
        .poll_transmit(Client, NonZeroUsize::MIN, &mut buf)
        .expect("a stream write must produce a transmit");
    let after_one_datagram = assert_reported_exactly(&pair, &reported);
    assert!(after_one_datagram > 0 && after_one_datagram < 20_000);

    // A second stream adds to the same total, and its reset takes all of it off again.
    let b = pair.streams(Client).open(Dir::Uni).unwrap();
    pair.send_stream(Client, b).write(&vec![0; 5_000]).unwrap();
    assert_eq!(
        assert_reported_exactly(&pair, &reported),
        after_one_datagram + 5_000
    );
    pair.send_stream(Client, b)
        .reset(VarInt::from_u32(0))
        .unwrap();
    assert_eq!(
        assert_reported_exactly(&pair, &reported),
        after_one_datagram
    );

    // The window lets only part of the rest leave, so some is still unsent when the peer
    // stops the stream. The lost datagram is retransmitted, which leaves the total unchanged.
    pair.drive_client();
    assert_reported_exactly(&pair, &reported);
    pair.drive_server();
    assert_eq!(pair.streams(Server).accept(Dir::Uni), Some(a));
    let error_code = VarInt::from_u32(7);
    pair.recv_stream(Server, a).stop(error_code).unwrap();
    pair.drive_server();
    pair.drive_client();
    assert_eq!(pair.send_stream(Client, a).stopped(), Ok(Some(error_code)));
    assert!(assert_reported_exactly(&pair, &reported) > 0);

    // The reset that answers STOP_SENDING discards the rest.
    pair.send_stream(Client, a).reset(error_code).unwrap();
    assert_eq!(assert_reported_exactly(&pair, &reported), 0);
}

#[test]
fn controller_sees_the_backlog_drain_to_zero() {
    let _guard = subscribe();
    let reported = Arc::new(AtomicU64::new(NEVER));
    let mut builder = ConnPair::builder();
    builder
        .client_transport_cfg
        .congestion_controller_factory(Arc::new(BacklogRecorder {
            reported: reported.clone(),
        }));
    let mut pair = builder.connect();

    let s = pair.streams(Client).open(Dir::Uni).unwrap();
    pair.send_stream(Client, s).write(&vec![0; 50_000]).unwrap();
    pair.send_stream(Client, s).finish().unwrap();
    let mut last = assert_reported_exactly(&pair, &reported);
    while pair.step() {
        let unsent = assert_reported_exactly(&pair, &reported);
        assert!(unsent <= last);
        last = unsent;
    }
    assert_eq!(assert_reported_exactly(&pair, &reported), 0);
}
