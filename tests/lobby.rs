//! Runs the relay on localhost and talks to it with real, encrypted connections.

use std::net::TcpListener;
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

/* Everyone sends a burst at the same time. Broadcasts have no rate limit, so none may get lost */
#[test]
fn simultaneous_broadcasts_all_arrive() {
    with_timeout(|| {
        let address = start_server();
        let (mut host, mut a, mut b) = (connect(&address), connect(&address), connect(&address));

        let code = host.create_lobby().unwrap();
        a.join_lobby(code.clone()).unwrap();
        b.join_lobby(code).unwrap();

        let threads: Vec<_> = [(host, 1000), (a, 500), (b, 500)].into_iter().map(|(mut client, expected)| {
            std::thread::spawn(move || {
                for _ in 0..500 {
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

        /* More events than the bounded queue of the client could hold before (96) */
        for _ in 0..110 {
            host.broadcast_lobby(Bytes::from_static(b"x")).unwrap();
        }
        /* The reply only arrives after the relay handled all broadcasts */
        assert_eq!(host.kick_client(9), Err(SendableError::SeatNotFound));

        member.leave_lobby().unwrap();
    });
}
