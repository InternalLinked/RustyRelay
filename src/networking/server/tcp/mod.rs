
pub mod tcp_client_handle;

use std::{collections::HashMap, net::{IpAddr, Ipv6Addr, SocketAddr}, time::Duration};

use dashmap::DashMap;
use tokio::{net::{TcpListener, TcpStream}, runtime::Runtime, time::interval};

use crate::{networking::{encryption_layer::{HelloStatus, send_hello}, frame_reader::FramedWriter, ratecache::{RateIpNode, RateNode}, server::{lobby_handler::{LobbyManager, LobbyManagerHandle}, tcp::tcp_client_handle::TCPClientInstanceHandle}}, util::{now_ms, server_runtime}};

/* Config for the server on how handle connections */
pub struct TCPIpConfig {
    /* The threshold in which a client gets flagged (hits cache) */
    threshold: Duration,
    /* The max anmount of cache hits an ip can have until it is getting timeouted for connecting */
    max_cache_hits: usize,
    /* The duration of the timeout */
    time_out: Duration,
    /* The max amount of connection one address can have */
    open_per_ip: usize,
    /* The threshold but also interval in which the server checks if information about an ip can be removed from memory*/
    cleanup_interval: Duration
}

pub const DEFAULT_TCP_IP_SETTINGS: TCPIpConfig = TCPIpConfig {threshold: Duration::from_secs(10), max_cache_hits: 10, time_out: Duration::from_secs(30), open_per_ip: 10, cleanup_interval: Duration::from_mins(10)};


pub struct TCPServerCore {
    listener: TcpListener,
    lobby_manager: LobbyManagerHandle<TCPClientInstanceHandle>,
    ip_config: TCPIpConfig,
    rate_limit_cache: HashMap<IpAddr, RateIpNode>,
    next_id: u64,

}


/* Tells the client why it gets refused and closes the connection. Runs on its own task, so it can't
stall the accept loop. The few bytes always fit into the empty send buffer of a new socket, so the
task never waits for the client */
fn reject(stream: TcpStream, status: HelloStatus) {
    tokio::spawn(async move {
        let _ = send_hello(&mut FramedWriter::new(stream), status).await;
    });
}


impl TCPServerCore {


    pub fn run(address: SocketAddr) {

        server_runtime().spawn(async move {

            let listener = TcpListener::bind(address).await.unwrap();
            let mut core = TCPServerCore { listener, lobby_manager: LobbyManagerHandle::new(96, 255, 2), ip_config: DEFAULT_TCP_IP_SETTINGS, next_id: 0, rate_limit_cache: HashMap::new() };
            core.handle().await.unwrap();


        });
    }

    async fn handle(&mut self) -> std::io::Result<()> {

        let mut ticker = interval(self.ip_config.cleanup_interval);
        loop {
            tokio::select! {

                _ = ticker.tick() => {
                    /* If the connections are 0 and the last connection is more than cleanup_interval then the entry gets removed and memory is freed */
                    self.rate_limit_cache.retain(|_, n| n.get_connections() > 0 || now_ms() - n.get_last_used() < self.ip_config.cleanup_interval.as_millis() as u64);
                }
                _ = self.listen() => ()

            }
        }

    }

    async fn listen(&mut self) -> std::io::Result<()> {

        let Ok((stream, address)) = self.listener.accept().await else {
            tokio::time::sleep(Duration::from_millis(100)).await;
            return Ok(());
        };
        
        let ip = match address.ip().to_canonical() {
            IpAddr::V6(v6) => IpAddr::V6(Ipv6Addr::from(u128::from(v6) & !(u64::MAX as u128))),
            v4 => v4,
        };

        let node = self.rate_limit_cache.entry(ip).or_insert_with(RateIpNode::new);

        if !node.try_pass(self.ip_config.threshold) {
            reject(stream, HelloStatus::RateLimited);
            return Ok(());
        }

        if node.get_cache_hit() > self.ip_config.max_cache_hits {
            node.set_timeout(self.ip_config.time_out);
            
            println!("[Server] connection refused. {ip} is timeouted");
            reject(stream, HelloStatus::RateLimited);
            return Ok(());
        }

        if node.get_connections() >= self.ip_config.open_per_ip {
            println!("[Server] Max connection limit exceeded for {ip} ");
            reject(stream, HelloStatus::TooManyConnections);
            return Ok(());
        }
        
        /* We just get a new Arc here. It is going to get passed into the client handler. If the client handler closes. The Arc gets dropped in every way.
        If this happens we get and updated version of the connections per ip */
        let ip_slot = node.add_connection();

        println!("[Server] New connection from {}", ip);

        /* Disable Nagle's algorithm: relay traffic is many small, latency-sensitive frames, and
        Nagle combined with delayed ACKs can hold a frame back for ~40ms */
        if let Err(e) = stream.set_nodelay(true) {
            println!("[Server] Failed to set TCP_NODELAY for {address}: {e}");
        }
        /* The handshake runs on its own task, so a slow or silent peer can't stall the accept loop
        and a failed handshake only drops that one connection */
        let id = self.next_id;
        let lobby_manager = self.lobby_manager.clone();
        tokio::spawn(async move {
            TCPClientInstanceHandle::new(stream, id, lobby_manager, ip_slot).await;
        });
        self.next_id += 1;
        Ok(())

    }


}
 
