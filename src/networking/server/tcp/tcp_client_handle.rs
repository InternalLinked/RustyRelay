use std::io::Error;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize};
use std::time::Duration;

use bytes::{Buf, Bytes, BytesMut};
use slab::Slab;
use snow::{Builder, error};
use tokio::io::AsyncWriteExt;
use tokio::time::interval;
use tokio::{io::{self, AsyncReadExt}, net::{TcpStream, tcp::{OwnedReadHalf, OwnedWriteHalf, ReadHalf, WriteHalf}}, select, sync::{mpsc::{self, UnboundedReceiver, UnboundedSender}, oneshot}};

use crate::networking::client::tcp::TCPClientHandle;
use crate::networking::encryption_layer::{ClientEncryptionLayer, EncryptionHandler, ServerEncryptionLayer};
use crate::networking::frame_reader::{FrameError, FramedReader, FramedWriter};
use crate::networking::packethandler::packets::error_packet::{RelayError, SendableError};
use crate::networking::packethandler::packets::lobby::kick::LobbyClientKick;
use crate::networking::packethandler::packets::lobby::leave::LobbyLeftEvent;
use crate::networking::packethandler::packets::ping::{Ping, Pong};
use crate::networking::ratecache::RateCache;
use crate::networking::server::lobby_handler::ServerLobbyState;
use crate::util::{ClientContextInstruction, mono_epoch, now_ms};
use crate::util::EncryptionState::{Handshake, Unsecure};
use crate::{networking::{packethandler::{ AnyPacket, TCPServerPacketHandler, packet::{MAX_TCP_LENGTH, Packet}}, server::{StreamHandle, lobby_handler::LobbyDirectory}}, util::ServerCallback};

/* How long a freshly accepted peer gets to complete the Noise handshake */
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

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
    stats: Arc<ClientStats>
}

impl TCPClientInstanceHandle {
    /* Returns None if the encryption handshake fails or the peer does not complete it in time */
    pub async fn new(stream: TcpStream, id: u64, lobbies: Arc<LobbyDirectory>, _ip_slot: Arc<()>) -> Option<Self> {
        TCPClientContext::instantiate(stream, id, lobbies, _ip_slot).await
    }

    pub fn get_latency(&self) -> u64 {
        self.stats.latency.load(std::sync::atomic::Ordering::Relaxed)
    }
}

impl StreamHandle for TCPClientInstanceHandle {

    fn send(&self, anypacket: AnyPacket) {
        let _ = self.sender.send(ClientContextInstruction::Packet {anypacket});
    }

    fn send_raw(&self, packet: Bytes) {
        let _ = self.sender.send(ClientContextInstruction::RawPacket { raw_packet: packet });
    }

    async fn send_awaitable(&self, anypacket: AnyPacket) -> io::Result<AnyPacket> {
        let (sender, r) = oneshot::channel::<AnyPacket>();

        let _ =  self.sender.send(ClientContextInstruction::Awaitable{anypacket, sender});

        r.await.map_err(|e: oneshot::error::RecvError| io::Error::new(io::ErrorKind::Other, e))
    }

    fn close(&self) {
        let _ = self.sender.send(ClientContextInstruction::Close);
    }

    /* Is used when a client gets kicked or the lobby it is in gets closed. The client may already be
    gone, then there is no state left to reset, so a closed channel is ignored */
    fn reset_lobby_state(&self) {
        let _ = self.sender.send(ClientContextInstruction::ResetLobbyState);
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

}

impl TCPClientInstanceCore {
    pub fn new(client_handle: TCPClientInstanceHandle, stats: Arc<ClientStats>) -> Self {

        Self {client_handle, awaitable_cache: Slab::new(), lobby_state: ServerLobbyState::Alone, write_buffer: BytesMut::with_capacity(MAX_TCP_LENGTH), stats, last_ping_timestamp: 0}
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

struct TCPClientContext {
    receiver: UnboundedReceiver<ClientContextInstruction>,
    lobbies: Arc<LobbyDirectory>,
    stats: Arc<ClientStats>,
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

        /* shortcut: nothing limits the queue, a client that reads too slowly can fill up the memory.
        Track the outstanding bytes per client and disconnect it above a limit */
        let (sender, receiver) = mpsc::unbounded_channel::<ClientContextInstruction>();

        let stats = Arc::new(ClientStats::default());
        let clone_stats = stats.clone();

        let client_handle = TCPClientInstanceHandle { sender, stats: stats.clone(), id };

        let mut context = TCPClientContext {
            receiver,
            lobbies,
            stats,
            _ip_slot
        };

        let client_handle_clone  = client_handle.clone();

        tokio::spawn(async move {
            context.run(client_handle_clone, read_half, write_half, encryption_handler, clone_stats).await;
        });
        Some(client_handle)
    }

    pub async fn run(&mut self, client_handle: TCPClientInstanceHandle, mut read_half: FramedReader<OwnedReadHalf>, mut write_half: FramedWriter<OwnedWriteHalf>, mut encryption_handler: EncryptionHandler, stats: Arc<ClientStats>) {
        /* Really ugly code here but rusts burrowchecker forces me to do this */
        
        let mut read_buffer = BytesMut::with_capacity(MAX_TCP_LENGTH);
        let mut core = TCPClientInstanceCore::new(client_handle, stats);

        let mut ticker = interval(Duration::from_secs(5));

        let mut rate_limiter = RateCache::new();

        loop {
             tokio::select! {

                _ = ticker.tick() => {
                    
                    let now = now_ms();
                    
                    core.last_ping_timestamp = now;

                    core.client_handle.send(AnyPacket::PingPacket(Ping::new()));

                }


                callback = read_half.read_frame() => {

                    /* Any frame error ends the loop, which drops both socket halves and closes the
                    connection. An oversized frame is a protocol violation, so it gets logged explicitly */
                    let buffer = match callback {
                        Ok(buffer) => buffer,
                        Err(FrameError::FrameTooLarge(len)) => {
                            println!("[Server] Id: {} sent oversized frame ({len} bytes), closing connection", core.client_handle.get_id());
                            break;
                        }
                        Err(_) => break,
                    };

                    let Ok(len) = encryption_handler.decrypt(&buffer, &mut read_buffer) else {
                        println!("[Server] Decryption error");
                        break;
                    };

                    match TCPServerPacketHandler::handle_packet(&mut read_buffer.split_to(len), &mut rate_limiter, &mut core, &self.lobbies).await {
                        ServerCallback::Kill => {
                            println!("[Server] Handler instructed to kill.");
                            break;
                        },
                        _ => ()
                    }

                }

                instruction = self.receiver.recv() => {
                    let Some(instruction) = instruction else {
                        break;
                    };
                    
                    match instruction {
                        ClientContextInstruction::Packet {mut anypacket} => {
                            
                            let encoded = anypacket.encode(&mut core.write_buffer).unwrap();
                            //write_buffer.resize(MAX_TCP_LENGTH, 0);
                            let Ok(len) = encryption_handler.encrypt(&encoded, &mut core.write_buffer) else {
                                println!("[Client] Encryption error.");
                                break;
                            };

                            let Ok(()) = write_half.write_frame(&mut core.write_buffer.split_to(len).freeze()).await else {
                                println!("[Client] Write error");
                                break;
                            };
                            

                        },

                        ClientContextInstruction::RawPacket {raw_packet} => {

                            let Ok(len) = encryption_handler.encrypt(&raw_packet, &mut core.write_buffer) else {
                                println!("[Client] Encryption error.");
                                break;
                            };

                            let Ok(()) = write_half.write_frame(&mut core.write_buffer.split_to(len)).await else {
                                println!("[Client] Write error");
                                break;
                            };
                        }, 
                        

                        ClientContextInstruction::Awaitable {mut anypacket, sender} => {
                            let key = core.awaitable_cache.insert(sender);

                            let encoded = anypacket.encode_awaitable_client(&mut core.write_buffer, key as u64).unwrap();
                            //write_buffer.resize(MAX_TCP_LENGTH, 0);
                            let Ok(len) = encryption_handler.encrypt(&encoded, &mut core.write_buffer) else {
                                println!("[Client] Encryption error.");
                                break;
                            };

                            let Ok(()) = write_half.write_frame(&mut core.write_buffer.split_to(len).freeze()).await else {
                                println!("[Client] Write error");
                                break;
                            };

                        }

                        ClientContextInstruction::ResetLobbyState => {
                            core.lobby_state = ServerLobbyState::Alone;

                            let packet = LobbyClientKick::new();
                            core.get_client_handle().send(AnyPacket::LobbyClientKickPacket(packet));
                            
                        }

                        ClientContextInstruction::Close => {
                            break;
                        }
                    }
                }

            }

        }


        /* Cleaing up referenced lobby to the client */

        let client_id = core.get_client_handle().get_id();

        match &core.lobby_state {
            
            ServerLobbyState::Alone => (),
            ServerLobbyState::Host { lobby } => {
                let _ = self.lobbies.close(lobby, client_id);
            },
            ServerLobbyState::Member { lobby, seat_id } => {
                /* Notify the host that the client left. An error means it already got kicked, then the
                lobby knows about it and the seat may belong to someone else */
                if lobby.remove_member(*seat_id, client_id).is_ok() {
                    let mut left_event = LobbyLeftEvent::new(*seat_id);
                    let left_event = left_event.encode(&mut core.write_buffer).unwrap();
                    lobby.send_host(left_event);
                }
            },
        }

        println!("[Server] Id: {} closed", core.client_handle.get_id());
        
    }
}