use std::io;

use bytes::Bytes;

use crate::networking::packethandler::AnyPacket;

pub mod tcp;
pub mod udp;
pub mod lobby_handler;


/* A handle to a connection of the server. Sending only queues the packet and never waits, so it is
fine to send while holding a lock and two connections can't block each other */
pub trait StreamHandle: Send + 'static {
    fn send(&self, packet: AnyPacket);

    fn send_raw(&self, packet: Bytes);

    fn send_awaitable(&self, packet: AnyPacket) -> impl Future<Output = io::Result<AnyPacket>> + Send;

    fn close(&self);

    /* Removes the connection from its lobby on its own side and notifies the client that it got kicked */
    fn reset_lobby_state(&self);

    fn get_id(&self) -> u64;
}