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

// TODO: add support for multiple consumers

// TODO: use smarter conversion throuhg ANyError
#[derive(Debug, Error)]
pub enum Error {
    #[error("connection error")]
    ConnectionError(#[from] ConnectionError),
    #[error("codex error")]
    CodecError(#[from] LinesCodecError),
    #[error("send error")]
    SendError(#[from] SendError<Msg>),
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

#[derive(Parser)]
#[command(version, about, long_about = None)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    Listen,
    Talk { listener: String },
}

#[derive(Debug)]
struct SenderSession {
    send: SendStream,
}

struct ListenerSession {
    lines: FramedRead<RecvStream, LinesCodec>,
}

#[derive(Debug)]
struct BabyIO {
    tx: mpsc::Sender<Msg>,
}

enum Msg {
    HandleConnection(Connection),
    PrintLine(String),
}

impl BabyIO {}

impl ProtocolHandler for BabyIO {
    fn accept(&self, connection: Connection) -> BoxFuture<Result<(), AcceptError>> {
        let tx = self.tx.clone();

        Box::pin(async move {
            tx.send(Msg::HandleConnection(connection))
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

async fn handle_session(conn: Connection, tx: Sender<Msg>) -> Result<(), Error> {
    println!("connection established");

    let (_, recv) = conn.accept_bi().await?;

    println!("uni opened");

    let mut lines = FramedRead::new(recv, LinesCodec::new());

    println!("awaiting lines");
    while let Some(line) = lines.next().await.transpose()? {
        println!("got line '{line}'");
        tx.send(Msg::PrintLine(line)).await?;
    }

    Ok(())
}

#[tokio::main]
async fn main() -> anyhow::Result<(), Error> {
    let cli = Cli::parse();

    let endpoint = Endpoint::bind(presets::N0).await?;

    let (tx, mut rx) = mpsc::channel::<Msg>(32);

    let baby_io = BabyIO { tx: tx.clone() };

    match &cli.command {
        Commands::Listen => {
            endpoint.online().await;

            let ticket = EndpointTicket::new(endpoint.addr());

            let _router = Router::builder(endpoint).accept(ALPN, baby_io).spawn();

            tokio::spawn(async move {
                if let Some(msg) = rx.recv().await {
                    match msg {
                        Msg::HandleConnection(conn) => handle_session(conn, tx).await?,
                        Msg::PrintLine(line) => {
                            let stdout = tokio::io::stdout();
                            let mut writer = FramedWrite::new(stdout, LinesCodec::new());

                            writer.send(line).await?;
                        }
                    }
                }

                Ok::<(), Error>(())
            });

            println!("receiving on ticket: {ticket}");

            tokio::signal::ctrl_c().await?;
        }
        Commands::Talk { listener } => {
            println!("talking...");
            let ticket = EndpointTicket::deserialize(listener)?;
            println!("connecting to {:?}", ticket);

            let conn = endpoint
                .connect(ticket.endpoint_addr().clone(), ALPN)
                .await?;

            println!("opening uni");
            let (mut send, _) = conn.open_bi().await?;

            let stdin = tokio::io::stdin();
            let mut lines = BufReader::new(stdin).lines();

            while let Some(line) = lines.next_line().await? {
                println!("sending '{line}'");
                let s = format!("{line}\n");
                send.write(s.as_bytes()).await?;
            }
        }
    }

    Ok(())
}
