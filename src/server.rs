use std::collections::HashSet;
use std::error::Error;
use std::io::Bytes;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{self, Path, PathBuf};
use std::sync::Arc;
use tokio::fs::File;
use tokio::io::AsyncReadExt;

use quinn::{Incoming, SendStream};
use tokio::fs;

use crate::utils::create_server_endpoint;
// use rustls::pki_types::{IpAddr, Ipv4Addr};

#[derive(Debug)]
pub struct ServerOptions {
    root: PathBuf,
    stateless_reload: bool,
    block_addr: HashSet<SocketAddr>,
    pub(crate) listen_address: SocketAddr,
    connection_limit: Option<usize>,
}

pub struct ServerOptionsBuilder {
    root: PathBuf,
    stateless_reload: bool,
    block_addr: HashSet<SocketAddr>,
    listen_address: Option<SocketAddr>,
    connection_limit: Option<usize>,
}

impl ServerOptionsBuilder {
    pub fn new() -> Self {
        Self {
            root: Path::new("./").to_path_buf(),
            stateless_reload: false,
            block_addr: HashSet::new(),
            listen_address: None,
            connection_limit: None,
        }
    }

    pub fn stateless_reload(mut self, reload: bool) -> Self {
        self.stateless_reload = reload;
        self
    }

    pub fn block_addr(mut self, addr: SocketAddr) -> Self {
        self.block_addr.insert(addr);
        self
    }

    pub fn listen_address(mut self, address: Option<Ipv4Addr>, port: u16) -> Self {
        let sock_addr = SocketAddr::new(IpAddr::V4(address.unwrap_or(Ipv4Addr::LOCALHOST)), port);
        self.listen_address = Some(sock_addr);
        self
    }

    pub fn connection_limit(mut self, limit: usize) -> Self {
        self.connection_limit = Some(limit);
        self
    }

    pub fn build(self) -> Result<ServerOptions, &'static str> {
        let listen_address = self.listen_address.ok_or("listen_address is required")?;

        Ok(ServerOptions {
            root: self.root,
            stateless_reload: self.stateless_reload,
            block_addr: self.block_addr,
            listen_address,
            connection_limit: self.connection_limit,
        })
    }
}

impl ServerOptions {
    pub fn run(self: Arc<Self>) {
        let (endpoint, _cert) = create_server_endpoint(self.listen_address).unwrap();
        let server = Arc::clone(&self);

        tokio::spawn(async move {
            while let Some(conn) = endpoint.accept().await {
                let server = server.clone();
                tokio::spawn(async move {
                    if let Err(e) = server.handle_connection(conn).await {
                        eprintln!("connection error: {e}");
                    }
                });
            }
        });
    }

    async fn handle_connection(self: Arc<Self>, mut conn: Incoming) -> Result<(), Box<dyn Error>> {
        let connection = conn.await?;
        println!("new connection: {}", connection.remote_address());

        while let Ok((send, recv)) = connection.accept_bi().await {
            let server = self.clone();
            tokio::spawn(async move {
                server.handle_request((send, recv)).await;
            });
        }

        Ok(())
    }

    async fn handle_request(self: Arc<Self>, (mut send, mut recv): (quinn::SendStream, quinn::RecvStream)) {
        let req = match recv.read_to_end(64 * 1024).await {
            Ok(r) => r,
            Err(e) => {
                eprintln!("read error: {e}");
                return;
            }
        };

        if let Err(e) = self.process_request(&req, send).await {
            eprintln!("request error: {e}");
        }
    }

    async fn process_request(self: Arc<Self>, req: &[u8], mut send: SendStream) -> Result<(), Box<dyn Error>> {
        if req.len() < 4 || &req[0..4] != b"GET " {
            return Err("invalid request".into());
        }
        if req[4..].len() < 2 || &req[req.len() - 2..] != b"\r\n" {
            return Err("missing CRLF".into());
        }

        let req = &req[4..req.len() - 2];
        let end = req.iter().position(|&c| c == b' ').unwrap_or(req.len());
        let path = str::from_utf8(&req[..end])?;
        let path = Path::new(&path);

        let mut real_path = self.root.clone();
        let mut components = path.components();
        match components.next() {
            Some(path::Component::RootDir) => {}
            _ => return Err("path must be absolute".into()),
        }

        for c in components {
            match c {
                path::Component::Normal(x) => real_path.push(x),
                _ => return Err("illegal component".into()),
            }
        }

        println!("serving: {}", real_path.display());

        let mut file = File::open(real_path).await?;
        let mut chunk = vec![0; 4096];
        loop {
            let n = file.read(&mut chunk).await?;
            if n == 0 {
                break;
            }
            let chunk = bytes::Bytes::copy_from_slice(&chunk[..n]);
            send.write_chunk(chunk).await?;
        }
        send.finish()?;
        Ok(())
    }
}

// impl ServerOptions {
//     pub fn run(&self)  {
//         let (endpoint, _cert) = create_server_endpoint(self.listen_address).unwrap();
//         tokio::task::spawn(async move {
//             while let Some(conn) = endpoint.accept().await {
//                 if !conn.remote_address_validated() {
//                     conn.retry().unwrap();
//                 } else {
//                     self.handle_connection(conn);
//                 }
//             }
//         });
//     }

//     pub async fn handle_connection(&self, mut conn: quinn::Incoming) -> Result<(), Box<dyn Error>> {
//         let connection = conn.await.unwrap();
//         // Handle the connection here
//         async {
//             loop {
//                 let stream = connection.accept_bi().await;
//                 let stream = match stream {
//                     Err(quinn::ConnectionError::ApplicationClosed { .. }) => {
//                         eprintln!("connection closed");
//                         return Ok(());
//                     }
//                     Err(e) => {
//                         return Err(e);
//                     }
//                     Ok(s) => s,
//                 };
//                 let fut = self.handle_request(stream);
//             }
//         };
//         Ok(())
//     }

//     async fn handle_request(&self, (mut send, mut recv): (quinn::SendStream, quinn::RecvStream)) {
//         let req = recv.read_to_end(64 * 1024).await.map_err(|e| {
//             eprintln!("{:?}", e);
//         }).unwrap();
//         let mut escaped = String::new();
//         for x in &req {
//             let part = std::ascii::escape_default(*x).collect::<Vec<_>>();
//             escaped.push_str(str::from_utf8(&part).unwrap());
//         }
//     }

//     async fn process_request(&self, req: &[u8], mut send: SendStream) {
//         if req.len() < 4 || &req[0..4] != b"GET " {
//             panic!("GET failed I dont have anything handled yet")
//         }

//         if req[4..].len() < 2 || &req[req.len() - 2..] != b"\r\n" {
//             panic!("missing \\r\\n")
//         }

//         let req = &req[4..req.len() - 2];
//         let end = req.iter().position(|&c| c == b' ').unwrap_or(req.len());
//         let path = str::from_utf8(&req[..end]).unwrap();
//         let path = Path::new(&path);
//         let mut real_path = PathBuf::from(self.root.clone());
//         let mut components = path.components();
//         match components.next() {
//             Some(path::Component::RootDir) => {}
//             _ => {
//                 panic!("path must be absolute");
//             }
//         }
//         for c in components {
//             match c {
//                 path::Component::Normal(x) => {
//                     real_path.push(x);
//                 }
//                 x => {
//                     panic!("illegal component in path: {:?}", x);
//                 }
//             }
//         }
//         let mut file = File::open(real_path).await.unwrap();
//         let mut chunk = vec![0; 4096];
//         let mut number_of_lines = 0;
//         loop {
//             let n = file.read(&mut chunk).await.unwrap();
//             if n == 0 {
//                 break;
//             }
//             let chunk = bytes::Bytes::copy_from_slice(&chunk[..n]);

//             send.write_chunk(chunk).await.unwrap();
//         }
//         send.finish().unwrap();
//     }
// }
