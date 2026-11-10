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

//! One thread runs every room's bootstrap lookups in turn, so a node that
//! answers nothing must not make the rooms behind it wait for a timeout
//! each.

use std::{
    net::TcpListener,
    thread,
    time::{Duration, Instant},
};

use ts_pd::{BootstrapInfo, TransferPeer};

#[path = "../src/tests_support.rs"]
mod native;
mod support;
use support::*;

/// A server that accepts a lookup and answers nothing, like a node whose
/// process is wedged or whose host stopped forwarding. A refused port
/// would answer at once and never reach the lookup timeout.
fn silent_server() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    thread::spawn(move || {
        let mut accepted = Vec::new();
        while let Ok((stream, _)) = listener.accept() {
            accepted.push(stream);
        }
    });
    port
}

#[test]
fn a_node_that_answers_no_lookup_fails_the_rooms_behind_it_at_once() {
    let library = native::NativeLibrary::new();
    let source = pattern();
    let destination = vec![0u8; BYTES];
    let mut pair = pair(
        library.path().to_owned(),
        &source,
        &destination,
        Duration::from_secs(30),
    );
    let (mut mesh, group) = single_rank();
    let silent = BootstrapInfo {
        host: "127.0.0.1".to_owned(),
        port: silent_server(),
        room: 7001,
    };

    // The first room waits out the lookup timeout and fails.
    let asked = Instant::now();
    pair.decode.register("first", &silent).unwrap();
    // No manifest went out, so the room retires as soon as it fails.
    expect_cancelled(&mut pair.decode, "first", &mut mesh, &group);
    let first = asked.elapsed();
    assert!(
        first >= Duration::from_secs(1),
        "the lookup did not reach its timeout: {first:?}"
    );

    // The next room must not pay for the same discovery: its lookups would
    // run after the first room's, and so would every healthy node's.
    let asked = Instant::now();
    pair.decode
        .register(
            "second",
            &BootstrapInfo {
                room: 7002,
                ..silent.clone()
            },
        )
        .unwrap();
    expect_cancelled(&mut pair.decode, "second", &mut mesh, &group);
    let second = asked.elapsed();
    assert!(
        second * 4 < first,
        "the second room waited {second:?} after the first waited {first:?}"
    );
}
