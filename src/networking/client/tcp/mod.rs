use std::error::Error;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use std::{fmt, net::SocketAddr};
use std::thread;

use bytes::{Buf, Bytes, BytesMut, buf};
use slab::Slab;
use tokio::time::{Interval, interval};
use tokio::{io::{self, AsyncReadExt}, net::{TcpStream, tcp::{OwnedReadHalf, OwnedWriteHalf, ReadHalf, WriteHalf}}, select, sync::{mpsc::{self, UnboundedReceiver, UnboundedSender}, oneshot}};

use crate::networking::client::{RelayClientCallback, RelayHandleError};
use crate::networking::encryption_layer::{ClientEncryptionLayer, EncryptionHandler};
use crate::networking::frame_reader::{FrameError, FramedReader, FramedWriter};
use crate::networking::packethandler::TCPClientPacketHandler;
use crate::networking::packethandler::packets::ping::Ping;
use crate::networking::server::lobby_handler::LobbyState;
use crate::util::{ClientCallback, ClientContextInstruction, RELAY_VERSION_BYTES, client_runtime, noise_params, now_ms};
use crate::{networking::{packethandler::{ AnyPacket, TCPServerPacketHandler, packet::{MAX_TCP_LENGTH, Packet}}}, util::{EncryptionState}};


pub struct TCPClientCore {

    client_handle: TCPClientHandle,
    pub relay_callback_writer: UnboundedSender<RelayClientCallback>,
    pub lobby_state: LobbyState,
    pub last_ping_timestamp: u64,
    pub latency: Arc<AtomicU64>,
    pub latency_to_host: Arc<AtomicU64>

}

impl TCPClientCore {
    pub fn new(client_handle: TCPClientHandle, relay_callback_writer: UnboundedSender<RelayClientCallback>, latency: Arc<AtomicU64>, latency_to_host: Arc<AtomicU64>) -> Self {

        Self {client_handle, lobby_state: LobbyState::Alone, relay_callback_writer, last_ping_timestamp: 0, latency, latency_to_host}
    }

    pub fn get_client_handle(&mut self) -> &mut TCPClientHandle {
        &mut self.client_handle
    }

}


#[derive(Clone)]
pub struct TCPClientHandle {
    sender: UnboundedSender<ClientContextInstruction>,
    latency: Arc<AtomicU64>,
    latency_to_host: Arc<AtomicU64>
}

/* Every send returns an error if the connection is closed */
impl TCPClientHandle {

    pub fn send(&self, anypacket: AnyPacket) -> io::Result<()> {
        self.sender.send(ClientContextInstruction::Packet {anypacket}).map_err(|e| io::Error::new(io::ErrorKind::Other, e))
    }

    pub fn send_raw(&self, packet: Bytes) -> io::Result<()> {
        self.sender.send(ClientContextInstruction::RawPacket { raw_packet: packet }).map_err(|e| io::Error::new(io::ErrorKind::Other, e))
    }

    pub async fn send_awaitable(&self, anypacket: AnyPacket) -> io::Result<AnyPacket> {
        let (sender, r) = oneshot::channel::<AnyPacket>();

        self.sender.send(ClientContextInstruction::Awaitable{anypacket, sender}).map_err(|e| io::Error::new(io::ErrorKind::Other, e))?;
        r.await.map_err(|e| io::Error::new(io::ErrorKind::Other, e))
    }

    pub fn close(&self) -> io::Result<()> {
        self.sender.send(ClientContextInstruction::Close).map_err(|e| io::Error::new(io::ErrorKind::Other, e))
    }
}



impl TCPClientHandle {
    pub fn new(address: SocketAddr, relay_callback_writer: UnboundedSender<RelayClientCallback>) -> Result<TCPClientHandle, RelayHandleError> {
        let (sender, receiver) = oneshot::channel::<Result<TCPClientHandle, RelayHandleError>>();

        client_runtime().spawn(async move {
        
        
            match TcpStream::connect(address).await {

                Ok(stream) => {
                    /* Disable Nagle's algorithm: game traffic is many small, latency-sensitive frames,
                    and Nagle combined with delayed ACKs can hold a frame back for ~40ms */
                    if let Err(e) = stream.set_nodelay(true) {
                        println!("[Client] Failed to set TCP_NODELAY: {e}");
                    }
                    let handle = TCPClientContext::instantiate(stream, relay_callback_writer, Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0))).await;
                    let _ = sender.send(handle);
                },
                Err(_) => {
                    let _ = sender.send(Err(RelayHandleError::ServerRefusedConnection));
                }


            }
            

        });
        
        receiver
            .blocking_recv()
            .map_err(|_| RelayHandleError::PipeError)?
    }

    pub fn blocking_send(&mut self, anypacket: AnyPacket) -> io::Result<()> {
        self.sender.send(ClientContextInstruction::Packet {anypacket})
        .map_err(|e| io::Error::new(io::ErrorKind::Other, e))
    }

    pub fn blocking_send_awaitable(&mut self, anypacket: AnyPacket) -> io::Result<AnyPacket> {
        let (sender, r) = oneshot::channel::<AnyPacket>();

        self.sender.send(ClientContextInstruction::Awaitable{anypacket, sender}).map_err(|e| io::Error::new(io::ErrorKind::Other, e))?;
        r.blocking_recv().map_err(|e| io::Error::new(io::ErrorKind::Other, e))
    }

    pub fn blocking_close(&mut self) -> io::Result<()>{
        self.sender.send(ClientContextInstruction::Close).map_err(|e| io::Error::new(io::ErrorKind::Other, e))
    }

    /* Close for use in Drop: the connection may already be gone, so a closed channel is ignored */
    pub fn close_detached(&self) {
        let _ = self.sender.send(ClientContextInstruction::Close);
    }

    pub fn get_latency(&self) -> u64 {
        self.latency.load(Ordering::Relaxed)
    }

    pub fn get_latency_to_host(&self) -> u64 {
        self.latency.load(Ordering::Relaxed) + self.latency_to_host.load(Ordering::Relaxed)
    }

}


/* Everything the task of a connection needs. Packets only get to see the core, not the socket or the
encryption */
struct TCPClientContext {
    core: TCPClientCore,
    receiver: UnboundedReceiver<ClientContextInstruction>,
    awaitable_cache: Slab<oneshot::Sender<AnyPacket>>,
    read_half: FramedReader<OwnedReadHalf>,
    write_half: FramedWriter<OwnedWriteHalf>,
    encryption_handler: EncryptionHandler,
    read_buffer: BytesMut,
    write_buffer: BytesMut,
    ticker: Interval,
}

impl TCPClientContext {
    pub async fn instantiate(stream: TcpStream, relay_callback_writer: UnboundedSender<RelayClientCallback>, latency: Arc<AtomicU64>, latency_to_host: Arc<AtomicU64>) -> Result<TCPClientHandle, RelayHandleError>{
        let (read_half, write_half, encryption_handler) = ClientEncryptionLayer::new(stream).await?;

        /* Has to be unbounded, as the run loop also sends into its own queue (e.g. Ping and Pong). With a
        full bounded queue it would wait for itself forever */
        let (sender, receiver) = mpsc::unbounded_channel::<ClientContextInstruction>();
        let client_handle = TCPClientHandle { sender, latency: latency.clone(), latency_to_host: latency_to_host.clone() };

        let context = TCPClientContext {
            core: TCPClientCore::new(client_handle.clone(), relay_callback_writer, latency, latency_to_host),
            receiver,
            awaitable_cache: Slab::new(),
            read_half,
            write_half,
            encryption_handler,
            read_buffer: BytesMut::with_capacity(MAX_TCP_LENGTH),
            write_buffer: BytesMut::with_capacity(MAX_TCP_LENGTH),
            ticker: interval(Duration::from_secs(5)),
        };

        tokio::spawn(context.run());

        Ok(client_handle)
    }

    async fn run(mut self) {
        loop {
            let result = tokio::select! {
                _ = self.ticker.tick() => self.handle_tick(),
                frame = self.read_half.read_frame() => self.handle_frame(frame).await,
                instruction = self.receiver.recv() => self.handle_instruction(instruction).await,
            };

            if let ClientCallback::Kill = result {
                break;
            }
        }

        println!("[Client] Close");
    }

    fn handle_tick(&mut self) -> ClientCallback {
        self.core.last_ping_timestamp = now_ms();
        let _ = self.core.client_handle.send(AnyPacket::PingPacket(Ping::new()));
        ClientCallback::Pass
    }

    /* Returning Kill ends the loop, which drops both socket halves and closes the connection */
    async fn handle_frame(&mut self, frame: Result<Bytes, FrameError>) -> ClientCallback {
        let Ok(buffer) = frame else {
            return ClientCallback::Kill;
        };

        let Ok(len) = self.encryption_handler.decrypt(&buffer, &mut self.read_buffer) else {
            println!("[Client] Decryption error");
            return ClientCallback::Kill;
        };

        let result = TCPClientPacketHandler::handle_packet(&mut self.read_buffer.split_to(len), &mut self.core, &mut self.awaitable_cache).await;
        if let ClientCallback::Kill = result {
            println!("[Client] Handler instructed to kill.");
        }

        result
    }

    async fn handle_instruction(&mut self, instruction: Option<ClientContextInstruction>) -> ClientCallback {
        match instruction {
            Some(ClientContextInstruction::Packet { mut anypacket }) => {
                let encoded = anypacket.encode(&mut self.write_buffer).unwrap();
                self.write(encoded).await
            }
            Some(ClientContextInstruction::Awaitable { mut anypacket, sender }) => {
                let key = self.awaitable_cache.insert(sender);
                let encoded = anypacket.encode_awaitable_client(&mut self.write_buffer, key as u64).unwrap();
                self.write(encoded).await
            }
            /* Only the server uses these */
            Some(ClientContextInstruction::RawPacket { .. } | ClientContextInstruction::ResetLobbyState) => {
                self.core.latency_to_host.store(0, Ordering::Relaxed);
                ClientCallback::Pass
            },
            Some(ClientContextInstruction::Close) | None => ClientCallback::Kill,
        }
    }

    /* Encrypts an encoded packet and writes it to the socket */
    async fn write(&mut self, packet: Bytes) -> ClientCallback {
        let Ok(len) = self.encryption_handler.encrypt(&packet, &mut self.write_buffer) else {
            println!("[Client] Encryption error.");
            return ClientCallback::Kill;
        };

        let Ok(()) = self.write_half.write_frame(&mut self.write_buffer.split_to(len)).await else {
            println!("[Client] Write error");
            return ClientCallback::Kill;
        };

        ClientCallback::Pass
    }
}
