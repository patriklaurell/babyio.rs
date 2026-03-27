use std::time::Duration;

use anyhow::anyhow;
use clap::{Parser, Subcommand};
use futures::{SinkExt, StreamExt};
use iroh::{
    Endpoint, EndpointAddr,
    endpoint::{
        BindError, ConnectError, Connection, ConnectionError, RecvStream, SendStream, WriteError,
        presets,
    },
    protocol::{AcceptError, ProtocolHandler, Router},
};
use iroh_tickets::{ParseError, Ticket, endpoint::EndpointTicket};
use n0_error::{AnyError, Meta, Result};
use n0_future::boxed::BoxFuture;
use thiserror::Error;
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    sync::mpsc::{self, Sender, error::SendError},
};
use tokio_util::codec::{FramedRead, FramedWrite, LinesCodec, LinesCodecError};

pub const ALPN: &[u8] = b"iroh/baby/0";

// TODO: use smarter conversion throuhg ANyError
#[derive(Debug, Error)]
pub enum Error {
    #[error("connection error")]
    ConnectionError(#[from] ConnectionError),
    #[error("codex error")]
    CodecError(#[from] LinesCodecError),
    #[error("send error")]
    SendError(#[from] SendError<talker::TalkerMsg>),
    #[error("IO error")]
    IOError(#[from] std::io::Error),
    #[error("Write errot")]
    WriteError(#[from] WriteError),
    #[error("bind error")]
    BindError(#[from] BindError),
    #[error("parse error")]
    ParseError(#[from] ParseError),
    #[error("connect error")]
    ConnectError(#[from] ConnectError),
}

pub mod talker {
    use super::*;

    #[derive(Debug)]
    struct TalkerProtocolHandler {
        tx: mpsc::Sender<TalkerMsg>,
    }

    struct Talker {
        peers: Vec<Peer>,
        rx: mpsc::Receiver<TalkerMsg>,
    }

    struct Peer {
        tx: mpsc::Sender<String>,
    }

    impl Talker {
        fn new(rx: mpsc::Receiver<TalkerMsg>) -> Self {
            Self { rx, peers: vec![] }
        }
    }
    pub enum TalkerMsg {
        HandleConnection(Connection),
        BroadcastFrame(String),
    }

    impl Talker {
        async fn handle_new_connection(&mut self, conn: Connection) -> Result<(), Error> {
            println!("connection established");

            let (send, _) = conn.accept_bi().await?;

            let (tx, mut rx) = mpsc::channel::<String>(32);

            tokio::spawn(async move {
                let mut writer = FramedWrite::new(send, LinesCodec::new());
                while let Some(line) = rx.recv().await {
                    writer.send(line).await;
                }
            });

            println!("uni opened");

            self.peers.push(Peer { tx });

            Ok(())
        }

        async fn broadcast_frame(&mut self, line: String) -> Result<(), Error> {
            let mut i = 0;
            while i < self.peers.len() {
                match self.peers[i].tx.send(line.clone()).await {
                    Ok(()) => {
                        i += 1;
                    }
                    Err(_) => {
                        self.peers.remove(i);
                    }
                }
            }

            Ok(())
        }

        async fn process_msgs(&mut self) -> Result<(), Error> {
            while let Some(msg) = self.rx.recv().await {
                match msg {
                    TalkerMsg::HandleConnection(conn) => {
                        self.handle_new_connection(conn).await; // TODO: is it OK to await here?
                    }
                    TalkerMsg::BroadcastFrame(line) => {
                        self.broadcast_frame(line).await;
                    }
                }
            }

            Ok(())
        }
    }

    impl ProtocolHandler for TalkerProtocolHandler {
        fn accept(&self, connection: Connection) -> BoxFuture<Result<(), AcceptError>> {
            let tx = self.tx.clone();

            Box::pin(async move {
                tx.send(TalkerMsg::HandleConnection(connection))
                    .await
                    .map_err(|e| AcceptError::User {
                        source: AnyError::from_string(
                            "failed to send Msg::HandleConnection".to_string(),
                        ),
                        meta: Meta::new(),
                    })?;

                Ok(())
            })
        }
    }

    pub async fn broadcast_loop() -> Result<(), Error> {
        let endpoint = Endpoint::bind(presets::N0).await?;

        endpoint.online().await;

        let (tx, mut rx) = mpsc::channel::<TalkerMsg>(32);

        let ticket = EndpointTicket::new(endpoint.addr());
        println!("receiving on ticket: {ticket}");

        let protocol_handler = TalkerProtocolHandler { tx: tx.clone() };

        let _router = Router::builder(endpoint)
            .accept(ALPN, protocol_handler)
            .spawn();

        let mut talker = Talker::new(rx);

        tokio::spawn(async move {
            talker.process_msgs().await?;

            Ok::<(), Error>(())
        });

        let stdin = tokio::io::stdin();
        let mut lines = FramedRead::new(stdin, LinesCodec::new());

        while let Some(line) = lines.next().await.transpose()? {
            println!("sending '{line}'");
            let s = format!("{line}\n");
            tx.send(TalkerMsg::BroadcastFrame(s)).await?;
        }

        tokio::signal::ctrl_c().await?;

        Ok(())
    }
}

pub mod listener {
    use super::*;

    pub async fn listener_loop(talker_ticket: &str) -> Result<(), Error> {
        let endpoint = Endpoint::bind(presets::N0).await?;

        println!("talking...");
        let ticket = EndpointTicket::deserialize(talker_ticket)?;
        println!("connecting to {:?}", ticket);

        let conn = endpoint
            .connect(ticket.endpoint_addr().clone(), ALPN)
            .await?;

        println!("opening uni");
        let (_, recv) = conn.open_bi().await?;

        let mut reader = FramedRead::new(recv, LinesCodec::new());

        while let Some(line) = reader.next().await.transpose()? {
            println!("{line}");
        }

        Ok(())
    }
}
