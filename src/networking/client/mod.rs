use std::{error::Error, fmt, net::SocketAddr};

use bytes::Bytes;
use tokio::sync::mpsc::{self, UnboundedReceiver};

use crate::networking::{client::tcp::TCPClientHandle, packethandler::{AnyPacket::{self, LobbyBroadcastPacket, LobbyClosePacket, LobbyCreatePacket, LobbyKickPacket}, packets::{error_packet::SendableError, lobby::{broadcast::LobbyBroadcast, close::LobbyClose, create::LobbyCreate, explicit::LobbyExplicit, join::LobbyJoin, kick::LobbyKick, leave::LobbyLeave}}}, server::lobby_handler::LobbyState};
use crate::util::{RELAY_VERSION, packed_version_to_str};

pub mod tcp;
pub mod udp;

#[derive(Debug)]
pub enum RelayHandleError {
    ServerRefusedConnection,
    ConnectionClosed,
    HandshakeFailure,
    PipeError,
    InvalidAddress,
    /* This ip connected too often in a short time */
    RateLimited,
    /* This ip already has the maximum amount of open connections */
    TooManyConnections,
    /* Major or minor version differ. Use packed_version_to_str to decode server_version */
    VersionMismatch { server_version: u32 },
}

impl fmt::Display for RelayHandleError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RelayHandleError::ServerRefusedConnection => {
                write!(f, "server refused the connection")
            }
            RelayHandleError::HandshakeFailure => {
                write!(f, "handshake with the server failed")
            }
            RelayHandleError::PipeError => {
                write!(f, "the oneshot pipe was broken")
            }
            RelayHandleError::InvalidAddress => {
                write!(f, "given address is invalid")
            }
            RelayHandleError::ConnectionClosed => {
                write!(f, "the connection to the server was closed")
            }
            RelayHandleError::RateLimited => {
                write!(f, "too many connection attempts, try again later")
            }
            RelayHandleError::TooManyConnections => {
                write!(f, "too many open connections from this network")
            }
            RelayHandleError::VersionMismatch { server_version } => {
                write!(f, "server runs version {}, but this client is {RELAY_VERSION}", packed_version_to_str(*server_version))
            }
        }
    }
}

impl Error for RelayHandleError {}



pub enum RelayClientCallback {
    Broadcast{author_id: u64, buffer: Bytes},
    LobbyJoined{author_id: u64},
    LobbyLeft{author_id: u64},
    LobbyKicked,
    LobbySeatChanged{seat_id: u64}

}

pub struct RelayClient {

    tcp_client: TCPClientHandle,
    lobby_state: LobbyState,
    broadcast_reader: UnboundedReceiver<RelayClientCallback>
}


impl RelayClient {

    pub fn connect(address: &str) -> Result<Self, RelayHandleError> {

        let address: SocketAddr = address.parse().map_err(|_| RelayHandleError::InvalidAddress)?;

        /* shortcut: nothing limits the queue, events pile up in memory if poll_event is never called.
        Add a limit if that becomes a problem */
        let (sender, broadcast_reader) = mpsc::unbounded_channel::<RelayClientCallback>();

        let tcp_client = TCPClientHandle::new(address, sender)?;
        
        Ok(Self {tcp_client, lobby_state: LobbyState::Alone, broadcast_reader})
        
    }

    pub fn is_host(&self) -> bool {
        if let LobbyState::Host { lobby_id: _, code: _ } = self.lobby_state {
            return true;
        }
        false
    }

    pub fn get_latency(&self) -> u64 {
        self.tcp_client.get_latency()
    }

    pub fn get_latency_to_host(&self) -> u64 {
        self.tcp_client.get_latency_to_host()
    }

    pub fn create_lobby(&mut self) -> Result<String, SendableError>{

        /* Before sending a packet we first check locally if the client is actually already host/member */
        if self.lobby_state != LobbyState::Alone {
        
            return Err(SendableError::AlreadyHostOrMember);
        }

        let packet = LobbyCreate::new();

        match self.tcp_client.blocking_send_awaitable(LobbyCreatePacket(packet)).map_err(|_| SendableError::ConnectionClose)? {
            AnyPacket::LobbyCreateSuccessPacket(success) => {
                let bytes = success.read_lobby_code().to_be_bytes();
                self.lobby_state = LobbyState::Host { lobby_id: success.read_lobby_id(), code: success.read_lobby_code() };
                return Ok(String::from_utf8(bytes.to_vec()).unwrap());

            },
            AnyPacket::RelayErrorPacket(code) => return Err(SendableError::try_from(code.read_code()).unwrap()),
            _ => panic!("Unexpected packet"),
        }

    }

    pub fn join_lobby(&mut self, code: String) -> Result<(), SendableError> {

        /* We do the same as in create_lobby*/
        if self.lobby_state != LobbyState::Alone {
        
            return Err(SendableError::AlreadyHostOrMember);
        }

        /* Converting string into u64 for sending over network */
        let code = code.as_bytes();

        let mut buf = [0u8; 8];

        let len = code.len().min(8);
        buf[..len].copy_from_slice(&code[..len]);

        let code = u64::from_be_bytes(buf);

        let packet = LobbyJoin::new(code);


        match self.tcp_client.blocking_send_awaitable(AnyPacket::LobbyJoinPacket(packet)).map_err(|_| SendableError::ConnectionClose)? {

            AnyPacket::LobbyJoinSuccessPacket(success) => {

                self.lobby_state = LobbyState::Member { lobby_id: success.read_lobby_id(), seat_id: success.read_seat_id() };

                Ok(())
            }
            AnyPacket::RelayErrorPacket(code) =>  return Err(SendableError::try_from(code.read_code()).unwrap()),
            _ => panic!("Unexpected packet"),
        } 

    }


    pub fn leave_lobby(&mut self) -> Result<(), SendableError> {

        /* We do the same as in create_lobby*/
        if self.lobby_state == LobbyState::Alone {
        
            return Err(SendableError::NoMember);
        }

        let packet = LobbyLeave::new();

        match self.tcp_client.blocking_send_awaitable(AnyPacket::LobbyLeavePacket(packet)).map_err(|_| SendableError::ConnectionClose)? {

            AnyPacket::LobbyLeaveSuccessPacket(_) => {
                self.lobby_state = LobbyState::Alone;
                Ok(())
            }
            AnyPacket::RelayErrorPacket(code) =>  return Err(SendableError::try_from(code.read_code()).unwrap()),
            _ => panic!("Unexpected packet"),
        } 

    }

    pub fn broadcast_lobby(&mut self, packet: Bytes) -> Result<(), SendableError>{

        /* Check if the client is alone*/
        if self.lobby_state == LobbyState::Alone {
        
            return Err(SendableError::NoMember);
        }

        /* Anything bigger would not fit into one encrypted frame and could never be sent */
        if packet.len() > LobbyBroadcast::MAX_DYNAMIC_SIZE {
            return Err(SendableError::PayloadTooLarge);
        }

        let packet = {

            match self.lobby_state {
                LobbyState::Member { lobby_id: _, seat_id } => {
                    /* We do send or current seat id so that the host can check which client sent 
                    the package. If the seat id is worng the current client gets kicked entirely from the server */
                    LobbyBroadcast::new(seat_id, packet)
                }
                LobbyState::Host { lobby_id: _, code: _ } => {
                    /* If the broadcast is send by the Host the auther (seat_id) is completely irrelevant */
                    LobbyBroadcast::new(0, packet)
                }

                _ => panic!("Thats impossible. Never happens"),

            }

        };

        self.tcp_client.blocking_send(LobbyBroadcastPacket(packet)).map_err(|_| SendableError::ConnectionClose)?;
        Ok(())

    }


    pub fn send_explicit_lobby(&mut self, seat_id: u64, packet: Bytes) -> Result<(), SendableError>{

        /* Check if the client is alone*/
        if self.lobby_state == LobbyState::Alone {
        
            return Err(SendableError::NoMember);
        }

        /* Anything bigger would not fit into one encrypted frame and could never be sent */
        if packet.len() > LobbyExplicit::MAX_DYNAMIC_SIZE {
            return Err(SendableError::PayloadTooLarge);
        }

        let packet = {

            match self.lobby_state {
                LobbyState::Member { lobby_id: _, seat_id: _ } => {
                    return Err(SendableError::NotAuthorized);
                }
                LobbyState::Host { lobby_id: _, code: _ } => {

                    LobbyExplicit::new(seat_id, packet)
                }

                _ => panic!("Thats impossible. Never happens"),

            }

        };

        self.tcp_client.blocking_send(AnyPacket::LobbyExplicitPacket(packet)).map_err(|_| SendableError::ConnectionClose)?;
        Ok(())

    }

    pub fn kick_client(&mut self, seat_id: u64) -> Result<(), SendableError> {

        let LobbyState::Host { lobby_id, code } = self.lobby_state else {
            return Err(SendableError::NotAuthorized);
        };

        let packet = LobbyKick::new(seat_id);

        match self.tcp_client.blocking_send_awaitable(LobbyKickPacket(packet)).map_err(|_| SendableError::ConnectionClose)? {
            AnyPacket::LobbyKickSuccessPacket(_) => {
                return Ok(());
            },
            /* Kicking our own seat makes the relay close the lobby */
            AnyPacket::LobbyCloseSuccessPacket(_) => {
                self.lobby_state = LobbyState::Alone;
                return Ok(());
            },
            AnyPacket::RelayErrorPacket(code) =>  return Err(SendableError::try_from(code.read_code()).unwrap()),
            _ => panic!("Unexpected packet")
        }

    }

    pub fn close_lobby(&mut self) -> Result<(), SendableError> {

        /* Only the host can close the lobby, so we check locally before sending */
        if !self.is_host() {
            return Err(SendableError::NotAuthorized);
        }

        let packet = LobbyClose::new();

        match self.tcp_client.blocking_send_awaitable(AnyPacket::LobbyClosePacket(packet)).map_err(|_| SendableError::ConnectionClose)? {

            AnyPacket::LobbyCloseSuccessPacket(_) => {
                self.lobby_state = LobbyState::Alone;
                Ok(())
            }
            AnyPacket::RelayErrorPacket(code) =>  return Err(SendableError::try_from(code.read_code()).unwrap()),
            _ => panic!("Unexpected packet"),
        } 

    }

    pub fn poll_event(&mut self) -> Option<RelayClientCallback> {

        /* We check if we got kicked. If so we set the lobby_state to LobbyState::Alone.
        This comes with the disadvantage that the clients state only gets updated when we poll events as this is the only way currently.
        The advantage is, that we do not have to open another thread for just listening for the kick event or use another mutext that we have to pass to the handler  */
        
        let event = self.broadcast_reader.blocking_recv();
        if let Some(e) = &event {
            match e {
                RelayClientCallback::LobbyKicked => {
                    self.lobby_state = LobbyState::Alone;
                }
                RelayClientCallback::LobbySeatChanged { seat_id: new_seat_id } => {
                    /* Only a client has a seat. When we are Alone or Host the event is irrelevant (e.g. seat 0 after leaving) */
                    if let LobbyState::Member { lobby_id: _, seat_id } = &mut self.lobby_state {
                        *seat_id = *new_seat_id;
                    }
                }
                _ => ()
            }
        }

        event
    }

    pub fn close_client(&mut self) {
        let _ = self.tcp_client.blocking_close();
    }

}

impl Drop for RelayClient {
    fn drop(&mut self) {
        /* The run loop holds its own sender clone, so the channel never closes on its own.
        Without an explicit Close the connection task would live forever after the client is dropped */
        self.tcp_client.close_detached();
    }
}