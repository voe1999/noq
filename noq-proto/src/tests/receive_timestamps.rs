//! Tests for QUIC receive timestamps, draft-smith-quic-receive-ts

use alloc::{boxed::Box, sync::Arc, vec, vec::Vec};
use core::any::Any;
use std::sync::Mutex;

use testresult::TestResult;

use super::util::{ConnPair, ConnPairBuilder, subscribe};
use crate::{
    Dir, Duration, FourTuple, Instant, PathId, PathStatus, Side,
    Side::*,
    VarInt,
    congestion::{Controller, ControllerFactory},
};

/// A congestion controller call, tagged with the id of the controller it was made on
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Call {
    ReceiveTimestamp {
        controller: usize,
        now: Instant,
        sent: Instant,
        peer_received: Duration,
        pn: u64,
    },
    Ack {
        controller: usize,
        pn: u64,
    },
}

/// Records the calls of all controllers built by one endpoint
#[derive(Debug, Default)]
struct Recorder {
    calls: Mutex<Vec<Call>>,
    controllers: Mutex<usize>,
}

impl Recorder {
    fn calls(&self) -> Vec<Call> {
        self.calls.lock().unwrap().clone()
    }

    /// `(controller, now, sent, peer_received)` of all receive timestamps
    fn receive_timestamps(&self) -> Vec<(usize, Instant, Instant, Duration)> {
        self.calls()
            .into_iter()
            .filter_map(|call| match call {
                Call::ReceiveTimestamp {
                    controller,
                    now,
                    sent,
                    peer_received,
                    ..
                } => Some((controller, now, sent, peer_received)),
                Call::Ack { .. } => None,
            })
            .collect()
    }

    fn acks(&self) -> usize {
        self.calls()
            .iter()
            .filter(|call| matches!(call, Call::Ack { .. }))
            .count()
    }
}

#[derive(Debug, Clone)]
struct RecordingController {
    id: usize,
    recorder: Arc<Recorder>,
}

impl Controller for RecordingController {
    fn on_ack(
        &mut self,
        _now: Instant,
        _sent: Instant,
        _bytes: u64,
        pn: u64,
        _app_limited: bool,
        _rtt: &crate::RttEstimator,
    ) {
        self.recorder.calls.lock().unwrap().push(Call::Ack {
            controller: self.id,
            pn,
        });
    }

    fn on_ack_receive_timestamp(
        &mut self,
        now: Instant,
        sent: Instant,
        peer_received: Duration,
        _bytes: u64,
        pn: u64,
    ) {
        self.recorder
            .calls
            .lock()
            .unwrap()
            .push(Call::ReceiveTimestamp {
                controller: self.id,
                now,
                sent,
                peer_received,
                pn,
            });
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
        1_000_000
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

struct RecordingControllerFactory(Arc<Recorder>);

impl ControllerFactory for RecordingControllerFactory {
    fn build(self: Arc<Self>, _now: Instant, _current_mtu: u16) -> Box<dyn Controller> {
        let mut controllers = self.0.controllers.lock().unwrap();
        let id = *controllers;
        *controllers += 1;
        Box::new(RecordingController {
            id,
            recorder: self.0.clone(),
        })
    }
}

/// Configures receive timestamps and a recording controller on both sides
fn builder(
    builder: ConnPairBuilder,
    client_max: Option<u32>,
    server_max: Option<u32>,
) -> (ConnPairBuilder, Arc<Recorder>, Arc<Recorder>) {
    let mut builder = builder;
    let client = Arc::new(Recorder::default());
    let server = Arc::new(Recorder::default());
    builder
        .client_transport_cfg
        .max_receive_timestamps_per_ack(client_max.map(VarInt::from_u32))
        .congestion_controller_factory(Arc::new(RecordingControllerFactory(client.clone())));
    builder
        .server_transport_cfg
        .max_receive_timestamps_per_ack(server_max.map(VarInt::from_u32))
        .congestion_controller_factory(Arc::new(RecordingControllerFactory(server.clone())));
    (builder, client, server)
}

fn send(pair: &mut ConnPair, side: Side, len: usize) {
    let id = pair.streams(side).open(Dir::Uni).unwrap();
    pair.send_stream(side, id).write(&vec![0; len]).unwrap();
    pair.send_stream(side, id).finish().unwrap();
}

/// Drives the pair until idle with different one-way latencies in each direction
fn drive_asymmetric(pair: &mut ConnPair, client_to_server: Duration, server_to_client: Duration) {
    loop {
        pair.routes.set_latency(client_to_server);
        pair.drive_client();
        pair.routes.set_latency(server_to_client);
        pair.drive_server();
        if pair.client.is_idle() && pair.server.is_idle() {
            break;
        }
        pair.advance_time();
    }
}

/// Checks that each receive timestamp is passed right before the ACK of the same packet
#[track_caller]
fn assert_receive_timestamps_precede_acks(recorder: &Recorder) {
    let calls = recorder.calls();
    for (i, call) in calls.iter().enumerate() {
        if let Call::ReceiveTimestamp { controller, pn, .. } = *call {
            assert_eq!(calls.get(i + 1), Some(&Call::Ack { controller, pn }));
        }
    }
}

/// Sends data in both directions, returning the number of receive timestamps on each side
fn exchange_data(client_max: Option<u32>, server_max: Option<u32>) -> (usize, usize) {
    let _guard = subscribe();
    let (builder, client, server) = builder(ConnPair::builder(), client_max, server_max);
    let mut pair = builder.connect();
    send(&mut pair, Client, 20_000);
    send(&mut pair, Server, 20_000);
    pair.drive();

    assert!(client.acks() > 0);
    assert!(server.acks() > 0);
    assert_receive_timestamps_precede_acks(&client);
    assert_receive_timestamps_precede_acks(&server);
    (
        client.receive_timestamps().len(),
        server.receive_timestamps().len(),
    )
}

#[test]
fn receive_timestamps_negotiated() {
    let (client, server) = exchange_data(Some(16), Some(16));
    assert!(client > 10);
    assert!(server > 10);
}

#[test]
fn receive_timestamps_client_only() {
    assert_eq!(exchange_data(Some(16), None), (0, 0));
}

#[test]
fn receive_timestamps_server_only() {
    assert_eq!(exchange_data(None, Some(16)), (0, 0));
}

#[test]
fn receive_timestamps_disabled() {
    assert_eq!(exchange_data(None, None), (0, 0));
}

#[test]
fn receive_timestamps_none_wanted() {
    // The client supports the extension, so its ACK frames are extended, but asks for none
    let (client, server) = exchange_data(Some(0), Some(16));
    assert_eq!(client, 0);
    assert!(server > 10);
}

/// `peer_received - (sent - epoch)`: the one-way delay plus a constant clock offset
fn one_way_delays(samples: &[(usize, Instant, Instant, Duration)], epoch: Instant) -> Vec<i128> {
    samples
        .iter()
        .map(|&(_, _, sent, peer_received)| {
            peer_received.as_nanos() as i128 - (sent - epoch).as_nanos() as i128
        })
        .collect()
}

fn round_trips(samples: &[(usize, Instant, Instant, Duration)]) -> Vec<i128> {
    samples
        .iter()
        .map(|&(_, now, sent, _)| (now - sent).as_nanos() as i128)
        .collect()
}

#[track_caller]
fn mean(values: &[i128]) -> i128 {
    assert!(!values.is_empty());
    values.iter().sum::<i128>() / values.len() as i128
}

#[test]
fn receive_timestamps_track_forward_delay_only() {
    const MS: i128 = 1_000_000;
    let _guard = subscribe();
    let (builder, client, _server) = builder(ConnPair::builder(), Some(32), Some(32));
    let mut pair = builder.connect();
    let epoch = pair.epoch;

    let phase = |pair: &mut ConnPair, forward: u64, reverse: u64| {
        let before = client.receive_timestamps().len();
        send(pair, Client, 30_000);
        drive_asymmetric(
            pair,
            Duration::from_millis(forward),
            Duration::from_millis(reverse),
        );
        let samples = client.receive_timestamps()[before..].to_vec();
        assert!(samples.len() > 10, "only {} samples", samples.len());
        let delays = one_way_delays(&samples, epoch);
        let spread = delays.iter().max().unwrap() - delays.iter().min().unwrap();
        assert!(spread < MS, "one-way delay varies by {spread}ns");
        (mean(&delays), mean(&round_trips(&samples)))
    };

    let (symmetric, symmetric_rtt) = phase(&mut pair, 10, 10);
    let (slow_reverse, slow_reverse_rtt) = phase(&mut pair, 10, 60);
    let (slow_both, _) = phase(&mut pair, 40, 60);

    // The ACK round trip sees the slower reverse path...
    assert!(slow_reverse_rtt - symmetric_rtt > 45 * MS);
    // ...but the one-way delay does not
    assert!((slow_reverse - symmetric).abs() < MS);
    // A slower forward path shows up exactly
    assert!((slow_both - slow_reverse - 30 * MS).abs() < MS);

    assert_receive_timestamps_precede_acks(&client);
}

#[test]
fn receive_timestamps_multipath() -> TestResult {
    let _guard = subscribe();
    let (builder, client, server) =
        builder(ConnPair::builder().enable_multipath(), Some(16), Some(16));
    let mut pair = builder.connect();

    // Multipath connections acknowledge 1-RTT packets with PATH_ACK, even on the first path,
    // so these timestamps arrive in the experimental PATH_ACK variant
    let acks_before = pair.stats(Client).frame_rx.acks;
    send(&mut pair, Client, 20_000);
    send(&mut pair, Server, 20_000);
    pair.drive();
    let stats = pair.stats(Client);
    assert!(stats.frame_rx.path_acks > 0);
    assert_eq!(stats.frame_rx.acks, acks_before);
    let first_path_samples = client.receive_timestamps().len();
    assert!(first_path_samples > 10);
    assert!(server.receive_timestamps().len() > 10);
    assert!(client.receive_timestamps().iter().all(|s| s.0 == 0));

    // Move to a second path; its own controller receives the timestamps
    let server_addr = pair.routes.public_server_addr();
    let path_id = pair.open_path(
        Client,
        FourTuple::from_remote(server_addr),
        PathStatus::Available,
    )?;
    pair.drive();
    pair.close_path(Client, PathId::ZERO, 0u8.into())?;
    pair.drive();
    send(&mut pair, Client, 20_000);
    pair.drive();

    assert_ne!(path_id, PathId::ZERO);
    let second_path_samples = client.receive_timestamps()[first_path_samples..].to_vec();
    assert!(second_path_samples.len() > 10);
    assert!(second_path_samples.iter().all(|s| s.0 != 0));
    assert_receive_timestamps_precede_acks(&client);
    assert_receive_timestamps_precede_acks(&server);
    Ok(())
}
