
pub mod tcp_client_handle;

use std::{collections::HashMap, net::{IpAddr, SocketAddr}, time::Duration};

use dashmap::DashMap;
use tokio::{net::TcpListener, runtime::Runtime};

use crate::{networking::{ratecache::{EMPTY_IP_NODE, RateIpNode, RateNode}, server::{lobby_handler::{LobbyManager, LobbyManagerHandle}, tcp::tcp_client_handle::TCPClientInstanceHandle}}, util::server_runtime};

pub struct TCPServerCore {
    listener: TcpListener,
    lobby_manager: LobbyManagerHandle<TCPClientInstanceHandle>,
    rate_limit_cache: HashMap<IpAddr, RateIpNode>,
    next_id: u64,
}


impl TCPServerCore {


    pub fn run(address: SocketAddr) {

        server_runtime().spawn(async move {

            let listener = TcpListener::bind(address).await.unwrap();
            let mut core = TCPServerCore { listener, lobby_manager: LobbyManagerHandle::new(96, 255, 2), next_id: 0, rate_limit_cache: HashMap::new() };
            core.listen().await.unwrap();


        });
    }

    async fn listen(&mut self) -> std::io::Result<()> {


        loop {

            let Ok((stream, address)) = self.listener.accept().await else {
                continue;
            };
            

            let node = self.rate_limit_cache.entry(address.ip()).or_insert(EMPTY_IP_NODE);

            if !node.try_pass(Duration::from_secs(1)) {

                continue;
            }

            if node.get_cache_hit() > 3 {
                node.set_timeout(Duration::from_millis(10000));
                
                println!("[Server] connection refused. {address} is timeouted");
                continue;
            }

            println!("[Server] New connection from {}", address);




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
                TCPClientInstanceHandle::new(stream, id, lobby_manager).await;
            });
            self.next_id += 1;

        }

    }


}
 
