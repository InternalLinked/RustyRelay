//! A lobby system for grouping TCP client connections into host/client lobbies.
//!
//! There is no central lobby task. Every connection of a lobby holds an `Arc` to the same
//! [`Lobby`] (see [`ServerLobbyState`]) and sends directly to the other members, so the work
//! is spread over the tasks of the connections. The [`LobbyDirectory`] is only needed to
//! create, join and close a lobby, never to send.
//!
//! The member list sits behind a `std::sync::Mutex` that is held while sending. That is only
//! fine because sending never waits: `send_raw` and `reset_lobby_state` of
//! [`TCPClientInstanceHandle`] have to be synchronous (unbounded queue or `try_send`).

/* If send_raw or reset_lobby_state were still async, calling them without .await would silently
send nothing. This turns that mistake into a compile error */
#![deny(unused_must_use)]

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use dashmap::DashMap;
use slab::Slab;

use crate::networking::packethandler::packets::error_packet::SendableError;
use crate::networking::server::StreamHandle;
use crate::networking::server::tcp::tcp_client_handle::{ClientStats, TCPClientInstanceHandle};
use crate::util::random_code;

//This was part of AI genearted but under heavy observation by me and spicific instructions to save myself some time

/// Seat the host always occupies. It is inserted first and only [`Lobby::close`] removes it,
/// so an empty host seat means that the lobby is closed.
pub const HOST_SEAT: u64 = 0;

/// The role the client itself knows about. Only used on the client side, the server uses
/// [`ServerLobbyState`].
#[derive(PartialEq)]
pub enum LobbyState {
    /// Not currently hosting or a member of any lobby.
    Alone,
    /// Hosting the lobby identified by `lobby_id`.
    Host { lobby_id: u64, code: u64 },
    /// A client (non-host member) of the lobby identified by `lobby_id`, occupying
    /// seat `seat_id`.
    Member { lobby_id: u64, seat_id: u64 },
}

/// The role a connection has on the server. Held by the task of the connection.
pub enum ServerLobbyState {
    /// Not currently hosting or a member of any lobby.
    Alone,
    /// Hosting `lobby`.
    Host { lobby: Arc<Lobby> },
    /// A client (non-host member) of `lobby`, occupying seat `seat_id`.
    Member { lobby: Arc<Lobby>, seat_id: u64 },
}

/// A single lobby: one host plus a bounded set of clients. Shared by all of them as
/// `Arc<Lobby>`, so there is exactly one member list.
pub struct Lobby {
    id: u64,
    /// Randomly generated code other players use to join this lobby.
    code: u64,
    /// Connection id of the host.
    host_id: u64,
    /// Maximum number of clients, the host is not counted.
    max_members: usize,
    /// Every member keyed by seat id, including the host on [`HOST_SEAT`].
    members: Mutex<Slab<TCPClientInstanceHandle>>,
    host_stats: Arc<ClientStats>
}

impl Lobby {
    fn new(host: TCPClientInstanceHandle, id: u64, code: u64, max_members: usize) -> Self {
        let host_id = host.get_id();
        let host_stats = host.get_stats_atomic();

        /* The first insert into an empty slab always gets key 0, which is HOST_SEAT */
        let mut members = Slab::new();
        members.insert(host);

        Self { id, code, host_id, max_members, members: Mutex::new(members), host_stats }
    }

    pub fn get_id(&self) -> u64 {
        self.id
    }

    pub fn get_code(&self) -> u64 {
        self.code
    }

    pub fn is_host(&self, client_id: u64) -> bool {
        self.host_id == client_id
    }

    pub fn get_host_latency(&self) -> u64 {
        self.host_stats.latency.load(Ordering::Relaxed)
    }

    /// Number of clients in this lobby, the host is not counted.
    pub fn get_member_count(&self) -> usize {
        self.members.lock().unwrap().len().saturating_sub(1)
    }

    /// Adds `client` and returns its seat id. Private, as joining goes through
    /// [`LobbyDirectory::join`].
    ///
    /// Returns [`SendableError::LobbyNotFound`] if the lobby got closed in the meantime, or
    /// [`SendableError::LobbyFull`].
    fn add_member(&self, client: TCPClientInstanceHandle) -> Result<u64, SendableError> {
        let mut members = self.members.lock().unwrap();

        /* The lobby can get closed between looking up the code and getting here */
        if !members.contains(HOST_SEAT as usize) {
            return Err(SendableError::LobbyNotFound);
        }

        if members.len() - 1 >= self.max_members {
            return Err(SendableError::LobbyFull);
        }

        Ok(members.insert(client) as u64)
    }

    /// Removes the client `client_id` from `seat_id`, used when a client leaves or disconnects.
    /// The host can't be removed, the lobby has to be closed instead.
    ///
    /// Returns [`SendableError::SeatNotFound`] if the client does not sit there (anymore). It
    /// then got kicked and its `reset_lobby_state` is already queued, so the caller must not
    /// reset its own state.
    pub fn remove_member(&self, seat_id: u64, client_id: u64) -> Result<(), SendableError> {
        let mut members = self.members.lock().unwrap();

        /* Seats get reused. Without comparing the id a client that just got kicked could remove
        the client that took over its seat */
        let sits_there = members.get(seat_id as usize).is_some_and(|m| m.get_id() == client_id);
        if seat_id == HOST_SEAT || !sits_there {
            return Err(SendableError::SeatNotFound);
        }

        members.remove(seat_id as usize);
        Ok(())
    }

    /// Removes the client on `target_seat` on behalf of `requester_id` and tells it that it
    /// got kicked.
    ///
    /// Returns [`SendableError::NotAuthorized`] if `requester_id` is not the host, or
    /// [`SendableError::SeatNotFound`] if the seat is empty or the host's own.
    pub fn kick(&self, requester_id: u64, target_seat: u64) -> Result<(), SendableError> {
        if !self.is_host(requester_id) {
            return Err(SendableError::NotAuthorized);
        }

        let mut members = self.members.lock().unwrap();
        if target_seat == HOST_SEAT || !members.contains(target_seat as usize) {
            return Err(SendableError::SeatNotFound);
        }

        members.remove(target_seat as usize).reset_lobby_state();
        Ok(())
    }

    /// Sends `packet` to every client, but not to the host.
    ///
    /// Every recipient gets a `Bytes::clone`, which is only a refcount bump and no copy.
    pub fn broadcast(&self, packet: Bytes) {
        for (_, member) in self.members.lock().unwrap().iter().skip(1) {
            member.send_raw(packet.clone());
        }
    }

    /// Sends `packet` to the host and every client. Meant for packets of the relay itself
    /// (e.g. lobby events), not for relaying packets of a member.
    pub fn relay_broadcast(&self, packet: Bytes) {
        for (_, member) in self.members.lock().unwrap().iter() {
            member.send_raw(packet.clone());
        }
    }

    /// Sends `packet` to the host only. Ignored if the lobby is closed.
    pub fn send_host(&self, packet: Bytes) {
        if let Some(host) = self.members.lock().unwrap().get(HOST_SEAT as usize) {
            host.send_raw(packet);
        }
    }

    /// Sends `packet` to the client on `seat_id` only. Ignored if the seat is empty or the
    /// host's own.
    pub fn send_explicit(&self, seat_id: u64, packet: Bytes) {
        if seat_id == HOST_SEAT {
            return;
        }

        if let Some(member) = self.members.lock().unwrap().get(seat_id as usize) {
            member.send_raw(packet);
        }
    }

    /// Empties the lobby and tells every client that it got kicked. Private, as the join code
    /// has to be removed as well, see [`LobbyDirectory::close`].
    fn close(&self) {
        let members = std::mem::take(&mut *self.members.lock().unwrap());

        for (_, member) in members.iter().skip(1) {
            member.reset_lobby_state();
        }
    }
}

/// Finds lobbies by their join code. Shared by all connections as `Arc<LobbyDirectory>`.
pub struct LobbyDirectory {
    /// Join code -> lobby
    lobbies: DashMap<u64, Arc<Lobby>>,
    next_id: AtomicU64,
    max_lobbies: usize,
    max_members_per_lobby: usize,
}

impl LobbyDirectory {
    /// `max_members_per_lobby` does not count the host.
    pub fn new(max_lobbies: usize, max_members_per_lobby: usize) -> Self {
        Self { lobbies: DashMap::new(), next_id: AtomicU64::new(0), max_lobbies, max_members_per_lobby }
    }

    /// Creates a lobby hosted by `host`, or returns [`SendableError::MaxLobbiesExceded`].
    pub fn create(&self, host: TCPClientInstanceHandle) -> Result<Arc<Lobby>, SendableError> {
        /* shortcut: simultaneous creates can exceed max_lobbies by a few, count with an atomic
        if the limit ever has to be exact */
        if self.lobbies.len() >= self.max_lobbies {
            return Err(SendableError::MaxLobbiesExceded);
        }

        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let code = random_code();
        let lobby = Arc::new(Lobby::new(host, id, code, self.max_members_per_lobby));

        self.lobbies.insert(code, lobby.clone());
        Ok(lobby)
    }

    /// Adds `client` to the lobby with the join code `code` and returns the lobby and the seat
    /// id of the client.
    ///
    /// Returns [`SendableError::LobbyNotFound`] or [`SendableError::LobbyFull`].
    pub fn join(&self, code: u64, client: TCPClientInstanceHandle) -> Result<(Arc<Lobby>, u64), SendableError> {
        let lobby = self.lobbies.get(&code).map(|l| l.clone()).ok_or(SendableError::LobbyNotFound)?;
        let seat_id = lobby.add_member(client)?;
        Ok((lobby, seat_id))
    }

    /// Closes `lobby` on behalf of `requester_id` and kicks all of its clients. The host does
    /// not get notified, as it is the one closing it.
    ///
    /// Returns [`SendableError::NotAuthorized`] if `requester_id` is not the host.
    pub fn close(&self, lobby: &Lobby, requester_id: u64) -> Result<(), SendableError> {
        if !lobby.is_host(requester_id) {
            return Err(SendableError::NotAuthorized);
        }

        self.lobbies.remove(&lobby.code);
        lobby.close();
        Ok(())
    }
}
