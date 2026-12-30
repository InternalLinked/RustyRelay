use std::{sync::{Arc, atomic::AtomicU64}};

use bytes::Bytes;
use tokio::sync::{mpsc::UnboundedSender, oneshot};

use crate::{networking::{packethandler::AnyPacket, server::StreamHandle}, util::ClientContextInstruction};

#[derive(Clone)]
pub struct UDPClientInstanceHandle {
    sender: UnboundedSender<ClientContextInstruction>,
    latency: Arc<AtomicU64>
}
