use crate::{networking::{client::{RelayClientCallback, tcp::{TCPClientCore, TCPClientHandle}}, packethandler::{AnyPacket::{LobbyJoinSuccessPacket, RelayErrorPacket}, packet::Packet, packets::error_packet::{RelayError, SendableError}}, server::{StreamHandle, lobby_handler::{LobbyDirectory, LobbyState, ServerLobbyState}, tcp::tcp_client_handle::{TCPClientInstanceCore, TCPClientInstanceHandle}}}, util::{ClientCallback, ServerCallback}};
use crate::networking::packethandler::packet::Awaitable;
use bytes::{Buf, BufMut, Bytes, BytesMut};
use std::io::{self};

#[packet_macro::packet(4, true, false, 3, 2000, 30000)]
pub struct LobbyJoin {
    code: u64,
}

impl LobbyJoin {
    pub async fn on_trigger_server_tcp(&self, client_core: &mut TCPClientInstanceCore, lobbies: &LobbyDirectory) -> ServerCallback {

        if !matches!(client_core.lobby_state, ServerLobbyState::Alone) {
            
            client_core.send_client_error(self, SendableError::AlreadyHostOrMember);

            return ServerCallback::Pass;
        }

        match lobbies.join(self.read_code(), client_core.get_client_handle().clone()) {
            Ok((lobby, seat_id)) => {

                /* Notfiy the host that a client joined */
                let mut joined_event = LobbyJoinedEvent::new(seat_id);
                let joined_event = joined_event.encode(&mut client_core.write_buffer).unwrap();
                lobby.relay_broadcast(joined_event);

                let mut packet = LobbyJoinSuccess::new(lobby.get_id(), seat_id);
                client_core.lobby_state = ServerLobbyState::Member { lobby, seat_id };

                if self.is_awaitable_client() {
                    packet.set_awaitable_client();
                    packet.set_nonce(self.get_nonce());
                }

                client_core.get_client_handle().send(LobbyJoinSuccessPacket(packet));
                

            },
            Err(e) => {
                client_core.send_client_error(self, e);

            }
        }


        ServerCallback::Pass
    }

    pub async fn on_trigger_client_tcp(&self, client_core: &mut TCPClientCore) -> ClientCallback{
        
        ClientCallback::Pass
    }
}

#[packet_macro::packet(5, true, false, 1, 1000, 60000)]
pub struct LobbyJoinSuccess {
    lobby_id: u64,
    seat_id: u64
}

impl LobbyJoinSuccess {
    pub async fn on_trigger_server_tcp(&self, client_core: &mut TCPClientInstanceCore, lobbies: &LobbyDirectory) -> ServerCallback {

        ServerCallback::Pass
    }

    pub async fn on_trigger_client_tcp(&self, client_core: &mut TCPClientCore) -> ClientCallback{

        client_core.lobby_state = LobbyState::Member { lobby_id: self.read_lobby_id(), seat_id: self.read_seat_id() };
        let _ = client_core.relay_callback_writer.send(RelayClientCallback::LobbySeatChanged { seat_id: self.read_seat_id()}).await;
        
        ClientCallback::Pass
    }
}

#[packet_macro::packet(13, true, false, 1, 1000, 60000)]
pub struct LobbyJoinedEvent {
    seat_id: u64
}

impl LobbyJoinedEvent {
    pub async fn on_trigger_server_tcp(&self, client_core: &mut TCPClientInstanceCore, lobbies: &LobbyDirectory) -> ServerCallback {

        ServerCallback::Pass
    }

    pub async fn on_trigger_client_tcp(&self, client_core: &mut TCPClientCore) -> ClientCallback{

        match client_core.lobby_state {
            LobbyState::Host { lobby_id: _, code: _ } => {

                let _ = client_core.relay_callback_writer.send(RelayClientCallback::LobbyJoined { author_id: self.read_seat_id() }).await;

            },
            LobbyState::Member { lobby_id, seat_id }=> {

                if self.read_seat_id() == seat_id {
                    return ClientCallback::Pass;
                }

                let _ = client_core.relay_callback_writer.send(RelayClientCallback::LobbyJoined { author_id: self.read_seat_id() }).await;
            },

            _ => ()

        }

        
        ClientCallback::Pass
    }
}
