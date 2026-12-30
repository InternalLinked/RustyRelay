use crate::{networking::{client::{RelayClientCallback, tcp::{TCPClientCore, TCPClientHandle}}, packethandler::{AnyPacket::self, packet::Packet, packets::{error_packet::{RelayError, SendableError}, lobby::{close::LobbyCloseSuccess, join::LobbyJoinedEvent}}}, server::{StreamHandle, lobby_handler::{LobbyDirectory, LobbyState, ServerLobbyState}, tcp::tcp_client_handle::{TCPClientInstanceCore, TCPClientInstanceHandle}}}, util::{ClientCallback, ServerCallback}};
use crate::networking::packethandler::packet::Awaitable;
use bytes::{Buf, BufMut, Bytes, BytesMut};
use std::io::{self};

#[packet_macro::packet(6, true, false, 3, 1000, 10000)]
pub struct LobbyLeave {
}

impl LobbyLeave {
    pub async fn on_trigger_server_tcp(&self, client_core: &mut TCPClientInstanceCore, lobbies: &LobbyDirectory) -> ServerCallback {

        match &client_core.lobby_state {
            ServerLobbyState::Member { lobby, seat_id } => {
                let (lobby, seat_id) = (lobby.clone(), *seat_id);

                /* On an error the client just got kicked. The state stays as it is, because the queued
                ResetLobbyState is going to reset it */
                if let Err(e) = lobby.remove_member(seat_id, client_core.get_client_handle().get_id()) {
                    client_core.send_client_error(self, e);
                    return ServerCallback::Pass;
                };
                
                client_core.lobby_state = ServerLobbyState::Alone;

                /* Notfiy the host that a client left */
                let mut left_event = LobbyLeftEvent::new(seat_id);
                let left_event = left_event.encode(&mut client_core.write_buffer).unwrap();
                lobby.relay_broadcast(left_event);

                let mut packet = LobbyLeaveSuccess::new();
                if self.is_awaitable_client() {
                    packet.set_awaitable_client();
                    packet.set_nonce(self.get_nonce());
                }

                client_core.get_client_handle().send(AnyPacket::LobbyLeaveSuccessPacket(packet));
                
                return ServerCallback::Pass;
            }

            ServerLobbyState::Alone => {
                if self.is_awaitable_client() {
                    let mut error = RelayError::new(SendableError::NoMember as u8);
                    error.set_awaitable_client();
                    error.set_nonce(self.get_nonce());
                    client_core.get_client_handle().send(AnyPacket::RelayErrorPacket(error));
                }

                
            },

            ServerLobbyState::Host { lobby } => {
                let lobby = lobby.clone();
                if let Err(e) = lobbies.close(&lobby, client_core.get_client_handle().get_id()) {
                    client_core.send_client_error(self, e);
                    return ServerCallback::Pass;
                };

                let mut packet = LobbyCloseSuccess::new();
                if self.is_awaitable_client() {
                    packet.set_awaitable_client();
                    packet.set_nonce(self.get_nonce());
                }
                

                client_core.get_client_handle().send(AnyPacket::LobbyCloseSuccessPacket(packet));

                client_core.lobby_state = ServerLobbyState::Alone;
            }
            
        }

        ServerCallback::Pass
    }

    pub async fn on_trigger_client_tcp(&self, client_core: &mut TCPClientCore) -> ClientCallback{
        
        ClientCallback::Pass
    }
}

#[packet_macro::packet(7, true, false, 1, 1000, 60000)]
pub struct LobbyLeaveSuccess {
}

impl LobbyLeaveSuccess {
    pub async fn on_trigger_server_tcp(&self, client_core: &mut TCPClientInstanceCore, lobbies: &LobbyDirectory) -> ServerCallback {

        ServerCallback::Pass
    }

    pub async fn on_trigger_client_tcp(&self, client_core: &mut TCPClientCore) -> ClientCallback{
        
        client_core.lobby_state = LobbyState::Alone;
        let _ = client_core.relay_callback_writer.send(RelayClientCallback::LobbySeatChanged { seat_id: 0}).await;

        ClientCallback::Pass
    }
}


#[packet_macro::packet(14, true, false, 1, 1000, 60000)]
pub struct LobbyLeftEvent {
    seat_id: u64
}

impl LobbyLeftEvent {
    pub async fn on_trigger_server_tcp(&self, client_core: &mut TCPClientInstanceCore, lobbies: &LobbyDirectory) -> ServerCallback {

        ServerCallback::Pass
    }

    pub async fn on_trigger_client_tcp(&self, client_core: &mut TCPClientCore) -> ClientCallback{


        match client_core.lobby_state {
            LobbyState::Host { lobby_id: _, code: _ } => {

                let _ = client_core.relay_callback_writer.send(RelayClientCallback::LobbyLeft { author_id: self.read_seat_id() }).await;

            },
            LobbyState::Member { lobby_id, seat_id }=> {
                
                if self.read_seat_id() == seat_id {
                    return ClientCallback::Pass;
                }

                let _ = client_core.relay_callback_writer.send(RelayClientCallback::LobbyLeft { author_id: self.read_seat_id() }).await;
            },

            _ => ()

        }
        
        ClientCallback::Pass
    }
}