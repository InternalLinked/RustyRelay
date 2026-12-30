use std::io::Error;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use bytes::{Buf, Bytes, BytesMut, buf};
use slab::Slab;
use snow::{Builder, error};
use tokio::io::AsyncWriteExt;
use tokio::time::{Instant, Interval, interval};
use tokio::{io::{self, AsyncReadExt}, net::{TcpStream, tcp::{OwnedReadHalf, OwnedWriteHalf, ReadHalf, WriteHalf}}, select, sync::{Notify, mpsc::{self, UnboundedReceiver, UnboundedSender}, oneshot}};

use crate::networking::client::tcp::TCPClientHandle;
use crate::networking::encryption_layer::{ClientEncryptionLayer, EncryptionHandler, ServerEncryptionLayer};
use crate::networking::frame_reader::{FrameError, FramedReader, FramedWriter};
use crate::networking::packethandler::packets::error_packet::{RelayError, SendableError};
use crate::networking::packethandler::packets::lobby::kick::LobbyClientKick;
use crate::networking::packethandler::packets::lobby::leave::LobbyLeftEvent;
use crate::networking::packethandler::packets::ping::{Ping, Pong};
use crate::networking::ratecache::RateCache;
use crate::networking::server::lobby_handler::ServerLobbyState;
use crate::util::{ClientContextInstruction, DEFAULT_MAX_BYTES_PER_SECOND, DEFAULT_MAX_QUEUED_BYTES, mono_epoch, now_ms};
use crate::util::EncryptionState::{Handshake, Unsecure};
use crate::{networking::{packethandler::{ AnyPacket, TCPServerPacketHandler, packet::{MAX_TCP_LENGTH, Packet}}, server::{StreamHandle, lobby_handler::LobbyDirectory}}, util::ServerCallback};

/* How long a freshly accepted peer gets to complete the Noise handshake */
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/* How long writing one frame may take. It only takes long if the client stopped reading */
const WRITE_TIMEOUT: Duration = Duration::from_secs(10);

/* How long a client may go without answering a Ping. TCP alone does not notice a frozen client, or only
after many minutes. Checked with every Ping (5s), so a client gets closed 15s after its last Pong. A Pong
arrives shortly after its Ping, with exactly 15s the check would just miss it and take 20s */
const PONG_TIMEOUT: Duration = Duration::from_secs(14);

#[derive(Default)]
pub struct ClientStats {
    pub latency: AtomicU64,
    pub bytes_received: AtomicU64,
    pub bytes_sent: AtomicU64,
    pub queued_bytes: AtomicUsize, 
}


#[derive(Clone)]
pub struct TCPClientInstanceHandle {
    sender: UnboundedSender<ClientContextInstruction>,
    id: u64,
    stats: Arc<ClientStats>,
    /* Tells the connection to close when its queue is full. Can't go through the queue itself, as the
    connection may be stuck writing to a client that does not read */
    queue_full: Arc<Notify>
}

impl TCPClientInstanceHandle {
    /* Returns None if the encryption handshake fails or the peer does not complete it in time */
    pub async fn new(stream: TcpStream, id: u64, lobbies: Arc<LobbyDirectory>, _ip_slot: Arc<()>) -> Option<Self> {
        TCPClientContext::instantiate(stream, id, lobbies, _ip_slot).await
    }

    pub fn get_latency(&self) -> u64 {
        self.stats.latency.load(std::sync::atomic::Ordering::Relaxed)
    }

    fn queue(&self, instruction: ClientContextInstruction) {
        let size = instruction.queued_size();

        if self.stats.queued_bytes.fetch_add(size, Ordering::Relaxed) + size > DEFAULT_MAX_QUEUED_BYTES {
            self.queue_full.notify_one();
            return;
        }

        /* Fails if the client is already gone, then there is nobody left to send to */
        let _ = self.sender.send(instruction);
    }
}

impl StreamHandle for TCPClientInstanceHandle {

    fn send(&self, anypacket: AnyPacket) {
        self.queue(ClientContextInstruction::Packet {anypacket});
    }

    fn send_raw(&self, packet: Bytes) {
        self.queue(ClientContextInstruction::RawPacket { raw_packet: packet });
    }

    async fn send_awaitable(&self, anypacket: AnyPacket) -> io::Result<AnyPacket> {
        let (sender, r) = oneshot::channel::<AnyPacket>();

        self.queue(ClientContextInstruction::Awaitable{anypacket, sender});

        r.await.map_err(|e: oneshot::error::RecvError| io::Error::new(io::ErrorKind::Other, e))
    }

    fn close(&self) {
        self.queue(ClientContextInstruction::Close);
    }

    /* Is used when a client gets kicked or the lobby it is in gets closed. The client may already be
    gone, then there is no state left to reset, so a closed channel is ignored */
    fn reset_lobby_state(&self) {
        self.queue(ClientContextInstruction::ResetLobbyState);
    }

    fn get_id(&self) -> u64 {
        self.id
    }
}


pub struct TCPClientInstanceCore {

    client_handle: TCPClientInstanceHandle,
    awaitable_cache: Slab<oneshot::Sender<AnyPacket>>,
    pub write_buffer: BytesMut,
    pub lobby_state: ServerLobbyState,
    pub stats: Arc<ClientStats>,
    pub last_ping_timestamp: u64,
    pub last_pong_timestamp: u64,

}

impl TCPClientInstanceCore {
    pub fn new(client_handle: TCPClientInstanceHandle, stats: Arc<ClientStats>) -> Self {

        Self {client_handle, awaitable_cache: Slab::new(), lobby_state: ServerLobbyState::Alone, write_buffer: BytesMut::with_capacity(MAX_TCP_LENGTH), stats, last_ping_timestamp: 0, last_pong_timestamp: now_ms()}
    }

    pub fn get_client_handle(&mut self) -> &mut TCPClientInstanceHandle {
        &mut self.client_handle
    }

    pub fn get_awaitable_cache(&mut self) -> &mut Slab<oneshot::Sender<AnyPacket>> {
        &mut self.awaitable_cache
    }

    /* Takes packet and the error to send. The function automatically checks if the client expects a response
    if so it sends the errorcode back */
    pub fn send_client_error(&mut self, packet: &impl Packet, error: SendableError) {
        if !packet.is_awaitable_client() {
            return
        }

        let mut error_packet = RelayError::new(error as u8);
        error_packet.set_awaitable_client();
        error_packet.set_nonce(packet.get_nonce());
        self.get_client_handle().send(AnyPacket::RelayErrorPacket(error_packet));
    }

}

/* Everything the task of a connection needs. Packets only get to see the core, not the socket or the
encryption */
struct TCPClientContext {
    core: TCPClientInstanceCore,
    receiver: UnboundedReceiver<ClientContextInstruction>,
    read_half: FramedReader<OwnedReadHalf>,
    write_half: FramedWriter<OwnedWriteHalf>,
    encryption_handler: EncryptionHandler,
    read_buffer: BytesMut,
    rate_limiter: RateCache,
    ticker: Interval,
    /* Start of the current window in ms (see now_ms) and the bytes received in it */
    window_start: Instant,
    bytes_in_window: usize,
    lobbies: Arc<LobbyDirectory>,
    _ip_slot: Arc<()>,
}


impl TCPClientContext {
    pub async fn instantiate(stream: TcpStream, id: u64, lobbies: Arc<LobbyDirectory>, _ip_slot: Arc<()>) -> Option<TCPClientInstanceHandle> {
        /* Handshake first, so nothing gets allocated for peers that never finish it. The timeout stops
        a peer that connects and stays silent from holding the socket (and this task) forever */
        let handshake = tokio::time::timeout(HANDSHAKE_TIMEOUT, ServerEncryptionLayer::new(stream)).await;

        let (read_half, write_half, encryption_handler) = match handshake {
            Ok(Ok(layer)) => layer,
            Ok(Err(())) => {
                println!("[Server] Id: {id} handshake failed");
                return None;
            }
            Err(_) => {
                println!("[Server] Id: {id} handshake timed out");
                return None;
            }
        };

        /* Unbounded, so sending never waits. TCPClientInstanceHandle::queue limits the bytes in it */
        let (sender, receiver) = mpsc::unbounded_channel::<ClientContextInstruction>();

        let stats = Arc::new(ClientStats::default());
        let client_handle = TCPClientInstanceHandle { sender, stats: stats.clone(), id, queue_full: Arc::new(Notify::new()) };

        let context = TCPClientContext {
            core: TCPClientInstanceCore::new(client_handle.clone(), stats),
            receiver,
            read_half,
            write_half,
            encryption_handler,
            read_buffer: BytesMut::with_capacity(MAX_TCP_LENGTH),
            rate_limiter: RateCache::new(),
            ticker: interval(Duration::from_secs(5)),
            window_start: Instant::now(),
            bytes_in_window: 0,
            lobbies,
            _ip_slot,
        };

        tokio::spawn(context.run());
        Some(client_handle)
    }

    async fn run(mut self) {
        let queue_full = self.core.client_handle.queue_full.clone();

        /* Dropping the loop also cancels a write that is stuck, because the client does not read */
        tokio::select! {
            _ = queue_full.notified() => println!("[Server] Id: {} reads too slowly, closing connection", self.core.client_handle.get_id()),
            _ = self.run_loop() => (),
        }

        self.cleanup();
    }

    async fn run_loop(&mut self) {
        loop {
            let result = tokio::select! {
                _ = self.ticker.tick() => self.handle_tick(),
                frame = self.read_half.read_frame() => self.handle_frame(frame).await,
                instruction = self.receiver.recv() => self.handle_instruction(instruction).await,
            };

            if let ServerCallback::Kill = result {
                break;
            }
        }
    }

    fn handle_tick(&mut self) -> ServerCallback {
        let now = now_ms();

        if now.saturating_sub(self.core.last_pong_timestamp) >= PONG_TIMEOUT.as_millis() as u64 {
            println!("[Server] Id: {} does not answer pings, closing connection", self.core.client_handle.get_id());
            return ServerCallback::Kill;
        }

        self.core.last_ping_timestamp = now;
        self.core.client_handle.send(AnyPacket::PingPacket(Ping::new()));
        ServerCallback::Pass
    }

    /* Returning Kill ends the loop, which drops both socket halves and closes the connection */
    async fn handle_frame(&mut self, frame: Result<Bytes, FrameError>) -> ServerCallback {

        let buffer = match frame {
            Ok(buffer) => {

                if self.window_start.elapsed() >= Duration::from_secs(1) {
                    self.window_start = Instant::now();
                    self.bytes_in_window = 0;
                }
                
                if self.bytes_in_window >= DEFAULT_MAX_BYTES_PER_SECOND {
                    return ServerCallback::Kill;
                }
                self.bytes_in_window += buffer.len();
                buffer

            },
            /* An oversized frame is a protocol violation, so it gets logged explicitly */
            Err(FrameError::FrameTooLarge(len)) => {
                println!("[Server] Id: {} sent oversized frame ({len} bytes), closing connection", self.core.client_handle.get_id());
                return ServerCallback::Kill;
            }
            Err(_) => return ServerCallback::Kill,
        };

        let Ok(len) = self.encryption_handler.decrypt(&buffer, &mut self.read_buffer) else {
            println!("[Server] Decryption error");
            return ServerCallback::Kill;
        };

        let result = TCPServerPacketHandler::handle_packet(&mut self.read_buffer.split_to(len), &mut self.rate_limiter, &mut self.core, &self.lobbies).await;
        if let ServerCallback::Kill = result {
            println!("[Server] Handler instructed to kill.");
        }

        result
    }

    async fn handle_instruction(&mut self, instruction: Option<ClientContextInstruction>) -> ServerCallback {
        if let Some(instruction) = &instruction {
            self.core.stats.queued_bytes.fetch_sub(instruction.queued_size(), Ordering::Relaxed);
        }

        match instruction {
            Some(ClientContextInstruction::Packet { mut anypacket }) => {
                let encoded = anypacket.encode(&mut self.core.write_buffer).unwrap();
                self.write(encoded).await
            }
            Some(ClientContextInstruction::RawPacket { raw_packet }) => self.write(raw_packet).await,
            Some(ClientContextInstruction::Awaitable { mut anypacket, sender }) => {
                let key = self.core.awaitable_cache.insert(sender);
                let encoded = anypacket.encode_awaitable_client(&mut self.core.write_buffer, key as u64).unwrap();
                self.write(encoded).await
            }
            Some(ClientContextInstruction::ResetLobbyState) => {
                self.core.lobby_state = ServerLobbyState::Alone;
                self.core.client_handle.send(AnyPacket::LobbyClientKickPacket(LobbyClientKick::new()));
                ServerCallback::Pass
            }
            Some(ClientContextInstruction::Close) | None => ServerCallback::Kill,
        }
    }

    /* Encrypts an encoded packet and writes it to the socket */
    async fn write(&mut self, packet: Bytes) -> ServerCallback {
        let Ok(len) = self.encryption_handler.encrypt(&packet, &mut self.core.write_buffer) else {
            println!("[Server] Encryption error.");
            return ServerCallback::Kill;
        };

        let frame = self.core.write_buffer.split_to(len);
        match tokio::time::timeout(WRITE_TIMEOUT, self.write_half.write_frame(&frame)).await {
            Ok(Ok(())) => ServerCallback::Pass,
            Ok(Err(_)) => {
                println!("[Server] Write error");
                ServerCallback::Kill
            }
            Err(_) => {
                println!("[Server] Id: {} write timed out, closing connection", self.core.client_handle.get_id());
                ServerCallback::Kill
            }
        }
    }

    /* Removes the client from its lobby once the connection is over */
    fn cleanup(&mut self) {
        let client_id = self.core.get_client_handle().get_id();

        match &self.core.lobby_state {
            
            ServerLobbyState::Alone => (),
            ServerLobbyState::Host { lobby } => {
                let _ = self.lobbies.close(lobby, client_id);
            },
            ServerLobbyState::Member { lobby, seat_id } => {
                /* Notify the host that the client left. An error means it already got kicked, then the
                lobby knows about it and the seat may belong to someone else */
                if lobby.remove_member(*seat_id, client_id).is_ok() {
                    let mut left_event = LobbyLeftEvent::new(*seat_id);
                    let left_event = left_event.encode(&mut self.core.write_buffer).unwrap();
                    lobby.send_host(left_event);
                }
            },
        }

        println!("[Server] Id: {} closed", self.core.client_handle.get_id());
        
    }
}