use crate::{networking::{client::{RelayClientCallback, tcp::{TCPClientCore, TCPClientHandle}}, packethandler::{AnyPacket::{self}, packet::Packet, packets::error_packet::{RelayError, SendableError}}, server::{StreamHandle, lobby_handler::{LobbyDirectory, LobbyState, ServerLobbyState}, tcp::tcp_client_handle::{TCPClientInstanceCore, TCPClientInstanceHandle}}}, util::{ClientCallback, ServerCallback}};
use crate::networking::packethandler::packet::Awaitable;
use bytes::{Buf, BufMut, Bytes, BytesMut};
use crate::networking::packethandler::DynamicPacket;
use std::io::{self};

/* 0, 0, 0 means no rate limit. Broadcasts are fire and forget, so the client would never hear about a dropped
one. DEFAULT_MAX_BYTES_PER_SECOND still limits them, but closes the connection instead of losing packets */
#[packet_macro::packet(10, true, true, 0, 0, 0)]
pub struct LobbyBroadcast {
    author: u64
}

impl LobbyBroadcast {
    pub async fn on_trigger_server_tcp(&self, client_core: &mut TCPClientInstanceCore, lobbies: &LobbyDirectory) -> ServerCallback {
        
        match &client_core.lobby_state {
            ServerLobbyState::Alone => {
                if self.is_awaitable_client() {
                    let mut error = RelayError::new(SendableError::NoMember as u8);
                    error.set_awaitable_client();
                    error.set_nonce(self.get_nonce());
                    client_core.get_client_handle().send(AnyPacket::RelayErrorPacket(error));
                }
            },
            ServerLobbyState::Member { lobby, seat_id } => {

                /* Checking if the seat id of the instance matches with the id sent by the Client. If not the Client is probably 
                trying to impersonate another client. If that is the case the connection gets killed */
                if *seat_id != self.read_author() {

                    /* The entire reson for doing this so "clunky" is, that we can just pass the recieved bytes to the host without copying or alloacting once */
                    client_core.send_client_error(self, SendableError::NotAuthorized);

                    return ServerCallback::Kill;
                }
                
                lobby.send_host(self.get_self().clone());

            }
            ServerLobbyState::Host { lobby } => {
            
                lobby.broadcast(self.get_self().clone());
            }
        }

        ServerCallback::Pass
    }

    pub async fn on_trigger_client_tcp(&self, client_core: &mut TCPClientCore) -> ClientCallback{

        match client_core.lobby_state {
            LobbyState::Member { lobby_id, seat_id } => {
                let _ = client_core.relay_callback_writer.send(RelayClientCallback::Broadcast { author_id: 0, buffer: self.get_dynamic().clone() });
            },
            LobbyState::Host { lobby_id, code } => {
                let _ = client_core.relay_callback_writer.send(RelayClientCallback::Broadcast { author_id: self.read_author(), buffer: self.get_dynamic().clone() });
            },
            _ => ()

        }

        ClientCallback::Pass
    }
}
