use crate::{networking::{client::tcp::{TCPClientCore, TCPClientHandle}, packethandler::{AnyPacket, packet::Packet}, server::{StreamHandle, lobby_handler::{LobbyDirectory, LobbyState, ServerLobbyState}, tcp::tcp_client_handle::{TCPClientInstanceCore, TCPClientInstanceHandle}}}, util::{ClientCallback, ServerCallback, now_ms}};
use crate::networking::packethandler::packet::Awaitable;
use bytes::{Buf, BufMut, Bytes, BytesMut};
use crate::networking::packethandler::DynamicPacket;
use std::{io::{self}, thread::{self, Thread}, time::{Duration, SystemTime, UNIX_EPOCH}};

#[packet_macro::packet(0, true, false, 5, 500, 5000)]
pub struct Ping {
}

impl Ping {
    pub async fn on_trigger_server_tcp(&self, client_core: &mut TCPClientInstanceCore, lobbies: &LobbyDirectory) -> ServerCallback {

        let mut latency: u64 = 0;        
        if let ServerLobbyState::Member { lobby, seat_id: _ } = &client_core.lobby_state {
            latency = lobby.get_host_latency();
        }

        client_core.get_client_handle().send(AnyPacket::PongPacket(Pong::new(latency)));


        ServerCallback::Pass
    }

    pub async fn on_trigger_client_tcp(&self, client_core: &mut TCPClientCore) -> ClientCallback{
        
        let _ = client_core.get_client_handle().send(AnyPacket::PongPacket(Pong::new(0)));

        ClientCallback::Pass
    }
}


#[packet_macro::packet(16, true, false, 5, 500, 5000)]
pub struct Pong {
    host_latency: u64
}

impl Pong {
    pub async fn on_trigger_server_tcp(&self, client_core: &mut TCPClientInstanceCore, lobbies: &LobbyDirectory) -> ServerCallback {

        let now = now_ms();
        let latency = now.saturating_sub(client_core.last_ping_timestamp);
        
        client_core.last_pong_timestamp = now;
        client_core.stats.latency.store(latency, std::sync::atomic::Ordering::Relaxed);

        ServerCallback::Pass
    }

    pub async fn on_trigger_client_tcp(&self, client_core: &mut TCPClientCore) -> ClientCallback{
        
        let now = now_ms();
        let latency = now.saturating_sub(client_core.last_ping_timestamp);
        
        client_core.latency.store(latency, std::sync::atomic::Ordering::Relaxed);
        if let LobbyState::Member { lobby_id: _, seat_id: _ } = client_core.lobby_state {
            client_core.latency_to_host.store(self.host_latency, std::sync::atomic::Ordering::Relaxed);
        }

        ClientCallback::Pass
    }
    
}