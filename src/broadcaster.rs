use cpal::{
    InputCallbackInfo, SampleFormat,
    traits::{DeviceTrait, HostTrait, StreamTrait},
};
use futures::StreamExt;
use iroh::{Endpoint, endpoint::presets, protocol::Router};
use iroh_tickets::endpoint::EndpointTicket;
use tokio::sync::mpsc;
use tokio_util::codec::{FramedRead, LengthDelimitedCodec};

use crate::{ALPN, broadcaster::audio_actor::AudioActorMsg};

pub mod error {
    use std::string::FromUtf8Error;

    use cpal::{BuildStreamError, DefaultStreamConfigError, PlayStreamError};
    use iroh::endpoint::{BindError, ConnectError, ConnectionError, SendDatagramError, WriteError};
    use iroh_tickets::ParseError;
    use thiserror::Error;
    use tokio::sync::mpsc::error::SendError;
    use tokio_util::codec::LinesCodecError;

    use crate::broadcaster;

    // TODO: use smarter conversion throuhg ANyError
    #[derive(Debug, Error)]
    pub enum Error {
        #[error("connection error")]
        ConnectionError(#[from] ConnectionError),
        #[error("codex error")]
        CodecError(#[from] LinesCodecError),
        #[error("send error")]
        SendError(#[from] SendError<super::network::NetworkActorMsg>),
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
        #[error("CPAL config error")]
        CpalConfigError(#[from] DefaultStreamConfigError),
        #[error("From UTF8 error")]
        FromUtf8Error(#[from] FromUtf8Error),
        #[error("Play stream error")]
        PlayStreamError(#[from] PlayStreamError),
        #[error("Build stream error")]
        BuildStreamError(#[from] BuildStreamError),
        #[error("Opus error")]
        OpusError(#[from] opus::Error),
        #[error("Send datagram error")]
        SendDatagramError(#[from] SendDatagramError),
    }
}

pub mod network {
    use futures::{SinkExt, future::BoxFuture};
    use iroh::{
        endpoint::Connection,
        protocol::{AcceptError, ProtocolHandler},
    };
    use n0_error::{AnyError, Meta};
    use tokio::sync::mpsc;
    use tokio_util::codec::{FramedWrite, LinesCodec};

    #[derive(Debug)]
    pub(crate) struct NetworkProtocolHandler {
        pub tx: mpsc::Sender<NetworkActorMsg>,
    }

    pub(crate) struct NetworkActor {
        peers: Vec<Peer>,
        rx: mpsc::Receiver<NetworkActorMsg>,
    }

    struct Peer {
        conn: Connection,
    }

    impl NetworkActor {
        pub fn new(rx: mpsc::Receiver<NetworkActorMsg>) -> Self {
            Self { rx, peers: vec![] }
        }
    }
    pub enum NetworkActorMsg {
        HandleConnection(Connection),
        BroadcastFrame(Vec<u8>),
    }

    impl NetworkActor {
        async fn handle_new_connection(
            &mut self,
            conn: Connection,
        ) -> Result<(), super::error::Error> {
            println!("handling connection request");

            self.peers.push(Peer { conn });

            Ok(())
        }

        async fn broadcast_frame(&self, frame: Vec<u8>) -> Result<(), super::error::Error> {
            for peer in &self.peers {
                peer.conn.send_datagram(frame.clone().into())?; // TODO: can we get around clone ?
            }

            Ok(())
        }

        pub async fn process_msgs(&mut self) -> Result<(), super::error::Error> {
            while let Some(msg) = self.rx.recv().await {
                match msg {
                    NetworkActorMsg::HandleConnection(conn) => {
                        self.handle_new_connection(conn).await?; // TODO: don't await here
                    }
                    NetworkActorMsg::BroadcastFrame(line) => {
                        self.broadcast_frame(line).await?;
                    }
                }
            }

            Ok(())
        }
    }

    impl ProtocolHandler for NetworkProtocolHandler {
        #[allow(refining_impl_trait)]
        fn accept(&'_ self, connection: Connection) -> BoxFuture<Result<(), AcceptError>> {
            let tx = self.tx.clone();

            Box::pin(async move {
                tx.send(NetworkActorMsg::HandleConnection(connection))
                    .await
                    .map_err(|_| AcceptError::User {
                        source: AnyError::from_string(
                            "failed to send Msg::HandleConnection".to_string(),
                        ),
                        meta: Meta::new(),
                    })?;

                Ok(())
            })
        }
    }
}

pub mod audio_actor {
    use cpal::StreamConfig;
    use opus::Channels;
    use tokio::sync::mpsc::{self, error::TrySendError};

    pub enum AudioActorMsg {
        RawPCMInput(Vec<f32>),
    }

    // Opus frame length in milliseconds
    const OPUS_FRAME_LEN: u8 = 20;

    pub async fn process_msgs(
        mut rx: mpsc::Receiver<AudioActorMsg>,
        network_actor_tx: mpsc::Sender<super::network::NetworkActorMsg>,
        &StreamConfig {
            sample_rate,
            channels,
            ..
        }: &StreamConfig,
    ) -> Result<(), super::error::Error> {
        let mut pcm_buffer = vec![];
        while let Some(msg) = rx.recv().await {
            match msg {
                AudioActorMsg::RawPCMInput(pcm_frames) => {
                    pcm_buffer.extend(pcm_frames);

                    // TODO: fix casting to usize. could panic on machines with usize < u32. Do they exist ?
                    let samples_per_opus_frame =
                        (sample_rate * channels as u32 / OPUS_FRAME_LEN as u32) as usize;

                    let channels = match channels {
                        1 => Channels::Mono,
                        2 => Channels::Stereo,
                        x => panic!("unsupported number of input channels: {}", x),
                    };

                    let mut encoder =
                        opus::Encoder::new(sample_rate, channels, opus::Application::Voip)?;

                    while pcm_buffer.len() > samples_per_opus_frame {
                        let frame: Vec<f32> =
                            pcm_buffer.drain(..samples_per_opus_frame.clone()).collect();
                        let mut encoded_frame = vec![];
                        let n_encoded_bytes =
                            encoder.encode_float(&frame, encoded_frame.as_mut_slice())?;
                        println!("encoded {} bytes into opus frame", n_encoded_bytes);

                        // Broadcast the encoded Opus frame to the listeners. If the network actor message
                        // queue is full we just drop the frame and move on to processing the next audio.
                        // There is no need to keep a backpressure of old audio since we are only interested
                        // in live audio feed.
                        match network_actor_tx.try_send(
                            crate::broadcaster::network::NetworkActorMsg::BroadcastFrame(
                                encoded_frame,
                            ),
                        ) {
                            Ok(_) => {}
                            Err(TrySendError::Full(_)) => {
                                // TODO: add logging
                                println!(
                                    "Failed to broadcast audio frame. Network actor channel is full."
                                );
                            }
                            Err(TrySendError::Closed(_)) => {
                                // TODO: properly handle re-establishing channel
                            }
                        };
                    }
                }
            }
        }
        Ok(())
    }
}

pub async fn broadcast_loop() -> Result<(), error::Error> {
    // Create CPAL input device for reading microphone
    let host = cpal::default_host();
    let device = host
        .default_input_device()
        .expect("no input device available");
    let config = device.default_input_config()?;
    let sample_format = config.sample_format();
    println!("Stream config: {:?}", config);

    let (audio_actor_tx, audio_actor_rx) = mpsc::channel::<AudioActorMsg>(32);

    // Setup the input stream with a callback that populates the audio actor
    let stream = match sample_format {
        SampleFormat::F32 => device.build_input_stream(
            &config.clone().into(),
            move |data: &[f32], _info: &InputCallbackInfo| match audio_actor_tx
                .try_send(AudioActorMsg::RawPCMInput(data.to_vec()))
            {
                Ok(_) => {
                    println!("sent {} PCM frames to tokio channel", data.len());
                }
                // TODO: granular error handling
                Err(e) => {
                    println!("failed to send audio data over tokio channel: {:?}", e);
                }
            },
            |e| panic!("input stream error : {:?}", e),
            None,
        )?,
        _ => panic!("unsupported sample format"),
    };

    stream.play()?;

    println!("Finished audio input stream setup.");

    // Setup iroh connection and get ticket
    let endpoint = Endpoint::bind(presets::N0).await?;
    endpoint.online().await;
    let ticket = EndpointTicket::new(endpoint.addr());
    println!("receiving on ticket: {ticket}");

    let (network_actor_tx, network_actor_rx) = mpsc::channel::<network::NetworkActorMsg>(32);
    let protocol_handler = network::NetworkProtocolHandler {
        tx: network_actor_tx.clone(),
    };

    // TODO: is there some way to do this without using Router ?
    let _router = Router::builder(endpoint)
        .accept(ALPN, protocol_handler)
        .spawn();

    let mut network_actor = network::NetworkActor::new(network_actor_rx);

    // Spawn a tokio task to process the network actor inbox
    tokio::spawn(async move {
        network_actor.process_msgs().await?;

        Ok::<(), error::Error>(())
    });

    // Spawn a tokio task to process the audio actor inbox
    tokio::spawn(async move {
        audio_actor::process_msgs(audio_actor_rx, network_actor_tx, &config.into()).await?;

        Ok::<(), error::Error>(())
    });

    tokio::signal::ctrl_c().await?;

    Ok(())
}
