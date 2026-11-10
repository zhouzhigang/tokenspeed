// Copyright (c) 2026 LightSeek Foundation
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to deal
// in the Software without restriction, including without limitation the rights
// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in
// all copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
// SOFTWARE.

//! A writer whose process is gone never acknowledges a stop, so a room's
//! destination pages would stay pinned for the rest of this process's life.
//! They go back after the release grace, and only then.

use std::{
    thread,
    time::{Duration, Instant},
};

use ts_pd::{DecodePeer, PdEvent, TransferPeer};

#[path = "../src/tests_support.rs"]
mod native;
mod support;
use support::*;

const GRACE: Duration = Duration::from_secs(1);

/// Admit a room whose only writer is unreachable, and leave it failing.
fn room_with_an_absent_writer(
    decode: &mut DecodePeer,
    outbox: &ts_pd::DecodeOutbox,
    bootstrap: &ts_pd::BootstrapInfo,
    mesh: &mut ts_collective::Mesh,
    group: &ts_collective::Group,
) {
    decode.register("stuck", bootstrap).unwrap();
    assert_eq!(
        next_event(decode, mesh, group),
        PdEvent::Bootstrapped("stuck".to_owned())
    );
    outbox.stage_remote_prefill(admission("stuck")).unwrap();
    outbox.hand_over_remote_prefill().unwrap();
}

#[test]
fn pages_go_back_after_the_grace_when_the_writer_is_gone() {
    let library = native::NativeLibrary::new();
    let destination = vec![0u8; BYTES];
    let (mut mesh, group) = single_rank();
    let (mut decode, outbox, server, bootstrap) =
        decode_only(library.path().to_owned(), &destination, GRACE);
    register_absent_prefill(&server);
    room_with_an_absent_writer(&mut decode, &outbox, &bootstrap, &mut mesh, &group);

    let admitted = Instant::now();
    expect_cancelled(&mut decode, "stuck", &mut mesh, &group);
    // A writer merely slow to retire its writes must keep the pages, so
    // the grace has to pass before they go back.
    assert!(
        admitted.elapsed() >= GRACE,
        "the pages went back after only {:?}",
        admitted.elapsed()
    );
    // And not much later either: the grace is what releases them, which
    // `pages_stay_pinned_without_a_grace` pins down from the other side -
    // the same fixture with no grace never releases at all, so no
    // acknowledgment can be reaching this room.
    assert!(
        admitted.elapsed() < 8 * GRACE,
        "the pages took {:?} to go back",
        admitted.elapsed()
    );
}

#[test]
fn pages_stay_pinned_without_a_grace() {
    let library = native::NativeLibrary::new();
    let destination = vec![0u8; BYTES];
    let (mut mesh, group) = single_rank();
    let (mut decode, outbox, server, bootstrap) =
        decode_only(library.path().to_owned(), &destination, Duration::ZERO);
    register_absent_prefill(&server);
    room_with_an_absent_writer(&mut decode, &outbox, &bootstrap, &mut mesh, &group);

    let mut events = Vec::new();
    let deadline = Instant::now() + 8 * GRACE;
    while Instant::now() < deadline {
        events.extend(decode.poll(&mut mesh, &group).unwrap());
        thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(events, [PdEvent::Failed("stuck".to_owned())]);
    assert!(
        decode.has_in_flight(),
        "without a grace the pages wait for an acknowledgment that never comes"
    );
}
