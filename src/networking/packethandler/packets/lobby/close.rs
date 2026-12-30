use crate::{networking::{client::tcp::{TCPClientCore, TCPClientHandle}, packethandler::{AnyPacket::{LobbyCloseSuccessPacket, LobbyCreateSuccessPacket}, packet::Packet, packets::error_packet::SendableError}, server::{StreamHandle, lobby_handler::{LobbyDirectory, LobbyState, ServerLobbyState}, tcp::tcp_client_handle::{TCPClientInstanceCore, TCPClientInstanceHandle}}}, util::{ClientCallback, ServerCallback}};
use crate::networking::packethandler::packet::Awaitable;
use bytes::{Buf, BufMut, Bytes, BytesMut};
use crate::networking::packethandler::DynamicPacket;
use std::io::{self};

#[packet_macro::packet(11, true, false, 3, 1000, 10000)]
pub struct LobbyClose {
    
}

impl LobbyClose {
    pub async fn on_trigger_server_tcp(&self, client_core: &mut TCPClientInstanceCore, lobbies: &LobbyDirectory) -> ServerCallback {
        
        match &client_core.lobby_state {
            
            ServerLobbyState::Host { lobby } => {
                let lobby = lobby.clone();
                if let Err(e) = lobbies.close(&lobby, client_core.get_client_handle().get_id()) {
                    client_core.send_client_error(self, e);
                    return ServerCallback::Pass;
                };

                
                client_core.lobby_state = ServerLobbyState::Alone;
                
                let mut packet = LobbyCloseSuccess::new();
                if self.is_awaitable_client() {
                    packet.set_awaitable_client();
                    packet.set_nonce(self.get_nonce());
                }


                client_core.get_client_handle().send(LobbyCloseSuccessPacket(packet));
            }

            _ => {

                client_core.send_client_error(self, SendableError::AlreadyHostOrMember);
            },


        }

        ServerCallback::Pass
    }

    pub async fn on_trigger_client_tcp(&self, client_core: &mut TCPClientCore) -> ClientCallback{
        


        ClientCallback::Pass
    }
}



#[packet_macro::packet(12, true, false, 1, 1000, 60000)]
pub struct LobbyCloseSuccess {
    
}

impl LobbyCloseSuccess {
    pub async fn on_trigger_server_tcp(&self, client_core: &mut TCPClientInstanceCore, lobbies: &LobbyDirectory) -> ServerCallback {
        

        ServerCallback::Pass
    }

    pub async fn on_trigger_client_tcp(&self, client_core: &mut TCPClientCore) -> ClientCallback{
        
        println!("Lobby closed");
        client_core.lobby_state = LobbyState::Alone;

        ClientCallback::Pass
    }
}
