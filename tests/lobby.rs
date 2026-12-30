//! Runs the relay on localhost and talks to it with real, encrypted connections.

use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::mpsc;
use std::time::Duration;

use RustyRelay::networking::client::{RelayClient, RelayClientCallback};
use RustyRelay::networking::packethandler::packets::error_packet::SendableError;
use RustyRelay::networking::server::tcp::TCPServerCore;
use bytes::Bytes;

/* The client blocks, so a hanging relay would hang the test forever without this */
fn with_timeout(test: impl FnOnce() + Send + 'static) {
    let (done, wait) = mpsc::channel();
    let handle = std::thread::spawn(move || {
        test();
        let _ = done.send(());
    });

    match wait.recv_timeout(Duration::from_secs(30)) {
        Err(mpsc::RecvTimeoutError::Timeout) => panic!("the relay hangs"),
        _ => handle.join().unwrap(),
    }
}

fn start_server() -> String {
    let address = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
    TCPServerCore::run(address);
    address.to_string()
}

fn connect(address: &str) -> RelayClient {
    for _ in 0..50 {
        if let Ok(client) = RelayClient::connect(address) {
            return client;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    panic!("could not connect");
}

fn next(client: &mut RelayClient) -> String {
    match client.poll_event().expect("connection closed") {
        RelayClientCallback::Broadcast { author_id, buffer } => format!("{author_id}: {}", String::from_utf8_lossy(&buffer)),
        RelayClientCallback::LobbyJoined { author_id } => format!("joined {author_id}"),
        RelayClientCallback::LobbyLeft { author_id } => format!("left {author_id}"),
        RelayClientCallback::LobbyKicked => "kicked".into(),
        RelayClientCallback::LobbySeatChanged { seat_id } => format!("seat {seat_id}"),
    }
}

#[test]
fn lobby_lifecycle() {
    with_timeout(|| {
        let address = start_server();
        let (mut host, mut a, mut b, mut late) = (connect(&address), connect(&address), connect(&address), connect(&address));

        let code = host.create_lobby().unwrap();
        a.join_lobby(code.clone()).unwrap();
        b.join_lobby(code.clone()).unwrap();
        assert_eq!(late.join_lobby(code.clone()), Err(SendableError::LobbyFull));
        assert_eq!((next(&mut host), next(&mut host)), ("joined 1".into(), "joined 2".into()));
        assert_eq!((next(&mut a), next(&mut a)), ("seat 1".into(), "joined 2".into()));
        assert_eq!(next(&mut b), "seat 2");

        /* The host reaches everyone or one seat, a member only the host */
        host.broadcast_lobby(Bytes::from_static(b"all")).unwrap();
        assert_eq!((next(&mut a), next(&mut b)), ("0: all".into(), "0: all".into()));
        host.send_explicit_lobby(2, Bytes::from_static(b"only b")).unwrap();
        assert_eq!(next(&mut b), "0: only b");
        a.broadcast_lobby(Bytes::from_static(b"hi")).unwrap();
        assert_eq!(next(&mut host), "1: hi");

        /* A kicked client is free again and can come back */
        host.kick_client(1).unwrap();
        assert_eq!((next(&mut a), next(&mut b), next(&mut host)), ("kicked".into(), "left 1".into(), "left 1".into()));
        assert_eq!(host.kick_client(1), Err(SendableError::SeatNotFound));
        a.join_lobby(code.clone()).unwrap();
        assert_eq!((next(&mut a), next(&mut b), next(&mut host)), ("seat 1".into(), "joined 1".into(), "joined 1".into()));

        /* Leaving and disconnecting both free the seat */
        b.leave_lobby().unwrap();
        assert_eq!((next(&mut b), next(&mut host)), ("seat 0".into(), "left 2".into()));
        drop(a);
        assert_eq!(next(&mut host), "left 1");

        /* Closing kicks everyone and the code is gone */
        b.join_lobby(code.clone()).unwrap();
        assert!(next(&mut b).starts_with("seat"));
        host.close_lobby().unwrap();
        assert_eq!(next(&mut b), "kicked");
        assert_eq!(late.join_lobby(code), Err(SendableError::LobbyNotFound));
        b.create_lobby().unwrap();
    });
}

#[test]
fn host_disconnect_closes_lobby() {
    with_timeout(|| {
        let address = start_server();
        let (mut host, mut member) = (connect(&address), connect(&address));

        let code = host.create_lobby().unwrap();
        member.join_lobby(code.clone()).unwrap();
        assert_eq!(next(&mut member), "seat 1");

        drop(host);
        assert_eq!(next(&mut member), "kicked");
        assert_eq!(member.join_lobby(code), Err(SendableError::LobbyNotFound));
    });
}

/* Everyone sends at the same time. 100 stays below the rate limit of LobbyBroadcast (120) */
#[test]
fn simultaneous_broadcasts_all_arrive() {
    with_timeout(|| {
        let address = start_server();
        let (mut host, mut a, mut b) = (connect(&address), connect(&address), connect(&address));

        let code = host.create_lobby().unwrap();
        a.join_lobby(code.clone()).unwrap();
        b.join_lobby(code).unwrap();

        let threads: Vec<_> = [(host, 200), (a, 100), (b, 100)].into_iter().map(|(mut client, expected)| {
            std::thread::spawn(move || {
                for _ in 0..100 {
                    client.broadcast_lobby(Bytes::from_static(b"x")).unwrap();
                }
                let mut received = 0;
                while received < expected {
                    if next(&mut client).ends_with(": x") {
                        received += 1;
                    }
                }
                client /* keep the connection open until everyone is done */
            })
        }).collect();

        let _clients: Vec<_> = threads.into_iter().map(|t| t.join().unwrap()).collect();
    });
}

/* A client that does not poll its events must still be able to talk to the relay */
#[test]
fn client_without_polling_does_not_hang() {
    with_timeout(|| {
        let address = start_server();
        let (mut host, mut member) = (connect(&address), connect(&address));

        member.join_lobby(host.create_lobby().unwrap()).unwrap();

        /* Stays below the rate limit of LobbyBroadcast (120) */
        for _ in 0..110 {
            host.broadcast_lobby(Bytes::from_static(b"x")).unwrap();
        }
        /* The reply only arrives after the relay handled all broadcasts */
        assert_eq!(host.kick_client(9), Err(SendableError::SeatNotFound));

        member.leave_lobby().unwrap();
    });
}

/* Connects through a proxy. Shutting down the returned stream cuts the connection to the relay */
fn connect_with_cable(address: &str) -> (RelayClient, TcpStream) {
    drop(connect(address)); /* wait until the relay is up */

    let proxy = TcpListener::bind("127.0.0.1:0").unwrap();
    let proxy_address = proxy.local_addr().unwrap().to_string();
    let address = address.to_string();

    let cable = std::thread::spawn(move || {
        let (client, _) = proxy.accept().unwrap();
        let relay = TcpStream::connect(address).unwrap();
        let cable = client.try_clone().unwrap();

        for (mut from, mut to) in [(client.try_clone().unwrap(), relay.try_clone().unwrap()), (relay, client)] {
            std::thread::spawn(move || {
                let _ = std::io::copy(&mut from, &mut to);
                let _ = to.shutdown(Shutdown::Both);
            });
        }
        cable
    });

    (RelayClient::connect(&proxy_address).unwrap(), cable.join().unwrap())
}

#[test]
fn lost_connection_returns_errors() {
    with_timeout(|| {
        let address = start_server();
        let (mut host, host_cable) = connect_with_cable(&address);
        let (mut alone, alone_cable) = connect_with_cable(&address);
        host.create_lobby().unwrap();

        for (client, cable) in [(&mut host, host_cable), (&mut alone, alone_cable)] {
            cable.shutdown(Shutdown::Both).unwrap();
            assert!(client.poll_event().is_none());
        }

        let closed = Err(SendableError::ConnectionClose);
        assert_eq!(alone.create_lobby().map(|_| ()), closed);
        assert_eq!(alone.join_lobby("ABCDEFGH".into()), closed);
        assert_eq!(host.broadcast_lobby(Bytes::from_static(b"x")), closed);
        assert_eq!(host.send_explicit_lobby(1, Bytes::from_static(b"x")), closed);
        assert_eq!(host.kick_client(1), closed);
        assert_eq!(host.leave_lobby(), closed);
        assert_eq!(host.close_lobby(), closed);
    });
}
