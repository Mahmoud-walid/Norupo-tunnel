//! End-to-end tests for raw TCP tunnels: a real edge, a real agent, a real
//! local TCP service, and real sockets on the public side.
//!
//! The path under test is: public port -> routing table (`tcp:PORT`) -> gRPC
//! session -> multiplexed stream -> local socket -> back again.

mod support;

use std::time::Duration;

use support::{
    connect_public, start_banner_server, start_echo_server, start_edge, start_tcp_agent,
    start_tcp_edge, tcp_round_trip, READY_TIMEOUT,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[tokio::test]
async fn bytes_round_trip_through_a_tcp_tunnel() {
    let app = start_echo_server().await;
    let edge = start_tcp_edge(4).await;
    let port = edge.tcp_addrs[1].port();
    let agent = start_tcp_agent(&edge, app.addr, Some(port))
        .await
        .expect("tunnel");

    assert_eq!(agent.public_url, format!("tcp://localhost:{port}"));

    let socket = connect_public(&edge, port).await;
    let echoed = tcp_round_trip(socket, b"ping over a raw tunnel".to_vec()).await;
    assert_eq!(echoed, b"ping over a raw tunnel");

    agent.stop();
    edge.shutdown().await;
}

#[tokio::test]
async fn payloads_larger_than_the_window_transfer_intact_both_ways() {
    // 4 MiB against a 256 KiB window: only passes if credit flows back in
    // both directions while the bytes are in flight.
    const SIZE: usize = 4 * 1024 * 1024;

    let app = start_echo_server().await;
    let edge = start_tcp_edge(2).await;
    let agent = start_tcp_agent(&edge, app.addr, None)
        .await
        .expect("tunnel");

    let payload: Vec<u8> = (0..SIZE).map(|i| (i % 251) as u8).collect();
    let socket = connect_public(&edge, agent.tcp_port()).await;
    let echoed = tcp_round_trip(socket, payload.clone()).await;

    assert_eq!(echoed.len(), SIZE);
    assert!(echoed == payload, "payload corrupted in transit");

    agent.stop();
    edge.shutdown().await;
}

#[tokio::test]
async fn half_close_keeps_the_other_direction_open() {
    // Write, half-close, and only then read: the echo server answers after it
    // sees our EOF. If the edge treated a half-close as a full close, the
    // answer would never arrive.
    let app = start_echo_server().await;
    let edge = start_tcp_edge(2).await;
    let agent = start_tcp_agent(&edge, app.addr, None)
        .await
        .expect("tunnel");

    let mut socket = connect_public(&edge, agent.tcp_port()).await;
    socket.write_all(b"first").await.unwrap();
    socket.write_all(b" second").await.unwrap();
    socket.shutdown().await.unwrap();

    let mut out = Vec::new();
    tokio::time::timeout(READY_TIMEOUT, socket.read_to_end(&mut out))
        .await
        .expect("answer after half-close")
        .unwrap();
    assert_eq!(out, b"first second");

    agent.stop();
    edge.shutdown().await;
}

#[tokio::test]
async fn a_server_that_speaks_first_is_heard() {
    // SSH, SMTP and MySQL all send a banner before the client says anything.
    let app = start_banner_server(b"SSH-2.0-norupo-test\r\n").await;
    let edge = start_tcp_edge(2).await;
    let agent = start_tcp_agent(&edge, app.addr, None)
        .await
        .expect("tunnel");

    let mut socket = connect_public(&edge, agent.tcp_port()).await;
    let mut banner = [0u8; 21];
    tokio::time::timeout(READY_TIMEOUT, socket.read_exact(&mut banner))
        .await
        .expect("banner")
        .unwrap();
    assert_eq!(&banner, b"SSH-2.0-norupo-test\r\n");

    agent.stop();
    edge.shutdown().await;
}

#[tokio::test]
async fn a_dead_local_service_closes_the_public_connection() {
    // Grab a port, then release it, so nothing is listening there.
    let dead = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let dead_addr = dead.local_addr().unwrap();
    drop(dead);

    let edge = start_tcp_edge(2).await;
    let agent = start_tcp_agent(&edge, dead_addr, None)
        .await
        .expect("tunnel");

    let mut socket = connect_public(&edge, agent.tcp_port()).await;
    let mut buf = [0u8; 16];
    // EOF or a reset are both acceptable; hanging is not.
    let read = tokio::time::timeout(Duration::from_secs(10), socket.read(&mut buf))
        .await
        .expect("the edge must close the connection instead of hanging");
    assert!(matches!(read, Ok(0) | Err(_)), "unexpected data: {read:?}");

    agent.stop();
    edge.shutdown().await;
}

#[tokio::test]
async fn two_agents_cannot_claim_the_same_port() {
    let app = start_echo_server().await;
    let edge = start_tcp_edge(2).await;
    let port = edge.tcp_addrs[0].port();

    let first = start_tcp_agent(&edge, app.addr, Some(port))
        .await
        .expect("first claim");
    let second = start_tcp_agent(&edge, app.addr, Some(port)).await;

    let Err(reason) = second else {
        panic!("a second agent must not win an owned port");
    };
    assert!(reason.contains(&format!("tcp:{port}")), "reason: {reason}");

    first.stop();
    edge.shutdown().await;
}

#[tokio::test]
async fn automatic_assignment_picks_a_configured_port_and_fills_the_edge() {
    let app = start_echo_server().await;
    let edge = start_tcp_edge(2).await;
    let configured: Vec<u16> = edge.tcp_addrs.iter().map(|a| a.port()).collect();

    let a = start_tcp_agent(&edge, app.addr, None).await.expect("first");
    let b = start_tcp_agent(&edge, app.addr, None)
        .await
        .expect("second");
    assert!(configured.contains(&a.tcp_port()));
    assert!(configured.contains(&b.tcp_port()));
    assert_ne!(a.tcp_port(), b.tcp_port());

    // Both ports are taken: a third automatic request has nowhere to go.
    let third = start_tcp_agent(&edge, app.addr, None).await;
    assert!(third.is_err(), "a full edge must refuse, not double-book");

    a.stop();
    b.stop();
    edge.shutdown().await;
}

#[tokio::test]
async fn ports_outside_the_configured_set_are_refused() {
    let app = start_echo_server().await;
    let edge = start_tcp_edge(1).await;
    let outside = edge.tcp_addrs[0].port().wrapping_add(1).max(1);

    let reason = start_tcp_agent(&edge, app.addr, Some(outside))
        .await
        .err()
        .expect("an unconfigured port must be refused");
    assert!(
        reason.contains("not one of this edge's TCP ports"),
        "{reason}"
    );

    edge.shutdown().await;
}

#[tokio::test]
async fn an_edge_without_tcp_ports_refuses_tcp_tunnels() {
    let app = start_echo_server().await;
    let edge = start_edge().await;

    let reason = start_tcp_agent(&edge, app.addr, None)
        .await
        .err()
        .expect("TCP must be refused when disabled");
    assert!(reason.contains("not enabled"), "{reason}");

    edge.shutdown().await;
}

#[tokio::test]
async fn concurrent_connections_are_multiplexed_over_one_session() {
    const CONNECTIONS: usize = 50;

    let app = start_echo_server().await;
    let edge = start_tcp_edge(2).await;
    let agent = start_tcp_agent(&edge, app.addr, None)
        .await
        .expect("tunnel");
    let port = agent.tcp_port();

    let mut tasks = Vec::new();
    for i in 0..CONNECTIONS {
        let socket = connect_public(&edge, port).await;
        tasks.push(tokio::spawn(async move {
            let payload = format!("connection {i} says hello").into_bytes();
            let echoed = tcp_round_trip(socket, payload.clone()).await;
            assert_eq!(echoed, payload, "connection {i} got someone else's bytes");
        }));
    }
    for task in tasks {
        task.await.expect("connection task");
    }

    agent.stop();
    edge.shutdown().await;
}

#[tokio::test]
async fn a_public_client_hanging_up_closes_the_local_connection() {
    let mut app = start_echo_server().await;
    let edge = start_tcp_edge(2).await;
    let agent = start_tcp_agent(&edge, app.addr, None)
        .await
        .expect("tunnel");

    let mut socket = connect_public(&edge, agent.tcp_port()).await;
    socket.write_all(b"hi").await.unwrap();
    let mut buf = [0u8; 2];
    socket.read_exact(&mut buf).await.unwrap();
    drop(socket);

    // The agent must not keep a connection to the local service open for a
    // public client that is gone.
    tokio::time::timeout(Duration::from_secs(10), app.closed.recv())
        .await
        .expect("local connection should be closed")
        .expect("closed signal");

    agent.stop();
    edge.shutdown().await;
}

#[tokio::test]
async fn a_disconnected_agent_frees_its_port() {
    let app = start_echo_server().await;
    let edge = start_tcp_edge(1).await;
    let port = edge.tcp_addrs[0].port();

    let first = start_tcp_agent(&edge, app.addr, Some(port))
        .await
        .expect("first");
    first.stop();

    // The edge releases the claim when the session ends; poll until it has.
    let deadline = tokio::time::Instant::now() + READY_TIMEOUT;
    let second = loop {
        match start_tcp_agent(&edge, app.addr, Some(port)).await {
            Ok(agent) => break agent,
            Err(_) if tokio::time::Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(e) => panic!("port was never released: {e}"),
        }
    };

    let socket = connect_public(&edge, port).await;
    assert_eq!(tcp_round_trip(socket, b"again".to_vec()).await, b"again");

    second.stop();
    edge.shutdown().await;
}
