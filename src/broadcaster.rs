use core::fmt;
use std::{fmt::Display, sync::Arc, time::Duration};

use cpal::{
    InputCallbackInfo, SampleFormat,
    traits::{DeviceTrait, HostTrait, StreamTrait},
};
use futures::StreamExt;
use iroh::{Endpoint, endpoint::presets, protocol::Router};
use iroh_tickets::endpoint::EndpointTicket;
use rtrb::PushError;
use tokio::sync::{Notify, mpsc};
use tokio_util::codec::{FramedRead, LengthDelimitedCodec};

use crate::{
    ALPN,
    broadcaster::audio_actor::{AudioActorMsg, AudioEncodingParams, OPUS_FRAME_LEN},
};

pub mod error {
    use std::string::FromUtf8Error;

    use cpal::{BuildStreamError, DefaultStreamConfigError, PlayStreamError};
    use iroh::endpoint::{BindError, ConnectError, ConnectionError, SendDatagramError, WriteError};
    use iroh_tickets::ParseError;
    use rtrb::PopError;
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
        #[error("Opus error: {0}")]
        OpusError(#[from] opus::Error),
        #[error("Send datagram error")]
        SendDatagramError(#[from] SendDatagramError),
        #[error("Pop error")]
        PopError(#[from] PopError),
        #[error("Postcard error")]
        PostcardError(#[from] postcard::Error),
        #[error("Generic: {0}")]
        Generic(String),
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

    use crate::broadcaster::audio_actor::AudioEncodingParams;

    #[derive(Debug)]
    pub(crate) struct NetworkProtocolHandler {
        pub tx: mpsc::Sender<NetworkActorMsg>,
    }

    pub(crate) struct NetworkActor {
        peers: Vec<Peer>,
        rx: mpsc::Receiver<NetworkActorMsg>,
        audio_encoding_params: AudioEncodingParams,
    }

    #[derive(Debug)]
    struct Peer {
        conn: Connection,
    }

    impl NetworkActor {
        pub fn new(
            rx: mpsc::Receiver<NetworkActorMsg>,
            audio_encoding_params: AudioEncodingParams,
        ) -> Self {
            Self {
                rx,
                peers: vec![],
                audio_encoding_params,
            }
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

            // Send the audio encoding params to the listener
            let audio_params_bytes = postcard::to_allocvec(&self.audio_encoding_params)?;
            conn.send_datagram(audio_params_bytes.into())?;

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
                        if let Err(e) = self.handle_new_connection(conn).await {
                            log::error!("failed to handle connection: {e:?}");
                        }
                    }
                    NetworkActorMsg::BroadcastFrame(line) => {
                        if let Err(e) = self.broadcast_frame(line).await {
                            log::error!("failed to broadcast frame: {e:?}");
                        }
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
    use std::{sync::Arc, time::Duration};

    use cpal::StreamConfig;
    use log::debug;
    use opus::Channels;
    use serde::{Deserialize, Serialize};
    use tokio::sync::{
        Notify,
        mpsc::{self, error::TrySendError},
    };

    use crate::broadcaster::network::NetworkActorMsg;

    pub enum AudioActorMsg {
        RawPCMInput(Vec<f32>),
    }

    // Opus frame length in milliseconds
    pub const OPUS_FRAME_LEN: u8 = 20;

    #[derive(Clone, Copy, Debug, serde::Serialize, serde::Deserialize)]
    pub enum AudioSampleFormat {
        F32,
        I16,
        U16,
    }

    impl TryFrom<cpal::SampleFormat> for AudioSampleFormat {
        type Error = anyhow::Error;

        fn try_from(value: cpal::SampleFormat) -> Result<Self, Self::Error> {
            match value {
                cpal::SampleFormat::F32 => Ok(Self::F32),
                cpal::SampleFormat::I16 => Ok(Self::I16),
                cpal::SampleFormat::U16 => Ok(Self::U16),
                other => anyhow::bail!("unsupported sample format: {other:?}"),
            }
        }
    }

    #[derive(Clone, Serialize, Deserialize, Debug)]
    pub struct AudioEncodingParams {
        pub sample_rate: u32,
        pub sample_format: AudioSampleFormat,
        pub channels: u16,
        pub opus_frame_len: Duration,
    }

    impl AudioEncodingParams {
        pub fn pcm_samples_per_frame(&self) -> usize {
            (self.sample_rate * self.channels as u32 * self.opus_frame_len.as_millis() as u32
                / 1000) as usize
        }
    }

    impl TryFrom<&AudioEncodingParams> for opus::Decoder {
        type Error = String;

        fn try_from(value: &AudioEncodingParams) -> Result<Self, Self::Error> {
            let channels = match value.channels {
                1 => opus::Channels::Mono,
                2 => opus::Channels::Stereo,
                _ => return Err("unsupported channel count".to_string()),
            };

            Ok(opus::Decoder::new(value.sample_rate, channels).map_err(|e| format!("{:?}", e))?)
        }
    }

    impl TryFrom<&AudioEncodingParams> for opus::Encoder {
        type Error = String;

        fn try_from(value: &AudioEncodingParams) -> Result<Self, Self::Error> {
            let channels = match value.channels {
                1 => opus::Channels::Mono,
                2 => opus::Channels::Stereo,
                _ => return Err("unsupported channel count".to_string()),
            };

            Ok(
                opus::Encoder::new(value.sample_rate, channels, opus::Application::Voip)
                    .map_err(|e| format!("{:?}", e))?,
            )
        }
    }

    pub async fn encode_opus_frames(
        mut cons: rtrb::Consumer<f32>,
        tx: mpsc::Sender<NetworkActorMsg>,
        notifier: Arc<Notify>,
        audio_encoding_params: &AudioEncodingParams,
    ) -> Result<(), super::error::Error> {
        println!("hat");
        // Setup Opus encoder
        println!("audio_encoding_params = {:?}", audio_encoding_params);
        let mut encoder = opus::Encoder::try_from(audio_encoding_params)
            .map_err(|e| super::error::Error::Generic(e))?;
        println!("cat");

        // TODO: fix casting to usize. could panic on machines with usize < u32. Do they exist ?
        let samples_per_opus_frame = audio_encoding_params.pcm_samples_per_frame();
        println!("samples_per_opus_frame = {}", samples_per_opus_frame);

        let mut frame_seq_nr = 0u16;
        loop {
            debug!("awaiting notification");
            notifier.notified().await;
            debug!("notification received");
            debug!("{}, {}", cons.slots(), samples_per_opus_frame);

            // TODO: dont hard code ring buf capacity
            while cons.slots() > samples_per_opus_frame {
                let mut frame = Vec::with_capacity(samples_per_opus_frame);
                for i in 0..samples_per_opus_frame {
                    frame.push(cons.pop()?);
                }
                debug!(
                    "popped {} samples from ring rub. encoding...",
                    samples_per_opus_frame
                );

                // Opus encode the PCM samples into a frame. Preallocate 4kB array for encoder to write to
                // TODO: smaller preallocate. way over kill atm
                let mut opus_encoded_frame = vec![0u8; 4000];
                let n_encoded_bytes = encoder
                    .encode_float(frame.as_mut_slice(), opus_encoded_frame.as_mut_slice())?;

                // Truncate the frame. QUIC datagram must not exceed ~1kB
                opus_encoded_frame.truncate(n_encoded_bytes);
                debug!("encoded {} bytes into opus frame", n_encoded_bytes);

                // TODO: properly test wrapping around of sequence number
                let mut packet = Vec::with_capacity(2 + opus_encoded_frame.len());
                packet.extend_from_slice(&frame_seq_nr.to_be_bytes());
                packet.extend_from_slice(&opus_encoded_frame);

                frame_seq_nr = frame_seq_nr.wrapping_add(1);

                // We don't spawn a task here. Spawning would result in the tokio task spawning straight away
                // and if the channel is full it would be blocked. This means that with backpressure we might
                // end up spawning a lot of frames and falling further and further behind. That would consume
                // unbounded memory and we would send outdated frames instead of live frames. For this reason
                // we use try_send and just drop the frame if the channel is full.
                match tx.try_send(NetworkActorMsg::BroadcastFrame(packet)) {
                    Ok(_) => {
                        debug!("Successfully sent BroadcastFrame message to network actor");
                    }
                    Err(TrySendError::Full(_)) => {
                        debug!("Network actor message queue is full. Dropping frame.")
                    }
                    Err(TrySendError::Closed(_)) => {
                        panic!("Network actor channel closed!")
                    }
                };
            }
        }
    }
}

struct DeviceSelectorItem {
    device: cpal::Device,
    config: cpal::SupportedStreamConfig,
}

impl DeviceSelectorItem {
    fn new(device: cpal::Device, config: cpal::SupportedStreamConfig) -> Self {
        Self { device, config }
    }
}

impl Display for DeviceSelectorItem {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} - {:?}",
            self.device.description().map_err(|_| std::fmt::Error)?,
            self.config
        )
    }
}

fn select_supported_config(device: &cpal::Device) -> Option<cpal::SupportedStreamConfig> {
    let span =
        tracing::info_span!("select_supported_config", device = ?device.description().ok()?.name());
    let _guard = span.enter();
    for cr in device.supported_input_configs().ok()? {
        if cr.sample_format() == SampleFormat::F32
            && cr.channels() == 1
            && cr.max_sample_rate() >= 48_000
            && cr.min_sample_rate() <= 48_000
        {
            return Some(cr.with_sample_rate(48_000));
        } else {
            tracing::warn!(config = ?cr, "Incompatible config");
        }
    }
    None
}

pub async fn broadcast_loop() -> anyhow::Result<()> {
    let span = tracing::info_span!("broadcast_loop");
    let _guard = span.enter();

    // Create CPAL input device for reading microphone
    let host = cpal::default_host();

    let device_descriptions = host
        .input_devices()?
        .map(|d| d.description())
        .collect::<Result<Vec<_>, _>>();
    tracing::info!(available_input_devices = ?device_descriptions);

    let default_input =host.default_input_device().unwrap();
    tracing::info!(default_input_device = ?default_input.description()?);

    tracing::info!(default_input_config = ?default_input.default_input_config()?);

    // List input devices for user to choose
    // TODO: filter non compatible devices
    let device_descriptions = host
        .input_devices()?
        .filter_map(|d| match select_supported_config(&d) {
            Some(c) => Some(DeviceSelectorItem::new(d, c)),
            None => {
                tracing::warn!(device = ?d.description().unwrap(), "No compatible config found for device.");
                None
            }
        })
        .collect();

    let device_selector_item =
        inquire::Select::new("Choose an input device:", device_descriptions).prompt()?;

    let device = device_selector_item.device;
    let config = device_selector_item.config;
    println!("Using: {} with config {:?}", device.description()?, config);

    let sample_format = config.sample_format();

    let (audio_actor_tx, audio_actor_rx) = mpsc::channel::<AudioActorMsg>(32);

    let (mut pcm_buf_prod, pcm_buf_cons) = rtrb::RingBuffer::new(48000);

    let notification_sender = Arc::new(Notify::new());
    let notification_listener = Arc::clone(&notification_sender);

    // Setup the input stream with a callback that populates the shared ring buffer
    let stream = match sample_format {
        SampleFormat::F32 => device.build_input_stream(
            &config.clone().into(),
            move |data: &[f32], _info: &InputCallbackInfo| {
                let input_stream_span = tracing::info_span!("CPAL input stream callback");
                let _guard = input_stream_span.enter();
                let mut dropped = 0;
                for sample in data {
                    match pcm_buf_prod.push(*sample) {
                        Ok(_) => {}
                        Err(PushError::Full(_)) => {
                            dropped += 1;
                        }
                    };
                }

                let rms = if data.is_empty() {
                    0.0
                } else {
                    let sum_squares = data.iter().map(|s| s * s).sum::<f32>();
                    (sum_squares / data.len() as f32).sqrt()
                };
                tracing::info!("input rms: {rms}");

                tracing::info!(dropped_samples = %dropped, num_samples = %data.len(), "Processed PCM buffer");

                // TODO: Only notify when we have pushed enough framed to build one Opus frame
                // println!("sending notification to encoder");
                notification_sender.notify_one();
            },
            move |e| {
                let span = tracing::info_span!("CPAL input stream error");
                let _guard = span.enter();
                tracing::error!(error = ?e, "CPAL input stream callback error");
            },
            None,
        )?,
        _ => panic!("unsupported sample format"),
    };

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

    let audio_encoding_params = AudioEncodingParams {
        sample_format: config.sample_format().try_into()?,
        sample_rate: config.sample_rate(),
        channels: config.channels(),
        opus_frame_len: Duration::from_millis(OPUS_FRAME_LEN as u64),
    };
    let mut network_actor =
        network::NetworkActor::new(network_actor_rx, audio_encoding_params.clone());

    // Spawn a tokio task to process the network actor inbox
    tokio::spawn(async move {
        network_actor.process_msgs().await?;

        Ok::<(), error::Error>(())
    });

    // Spawn a task to encode frames from the shared ring buffer
    let tx = network_actor_tx.clone();
    let opus_encode_handle = tokio::spawn(async move {
        audio_actor::encode_opus_frames(
            pcm_buf_cons,
            tx,
            notification_listener,
            &audio_encoding_params,
        )
        .await?;

        Ok::<(), error::Error>(())
    });

    // Start listening to the CPAL input stream
    stream.play()?;

    match opus_encode_handle.await {
        Ok(Ok(())) => {}                           // task succeeded
        Ok(Err(e)) => println!("task error: {e}"), // task error
        Err(e) => println!("task panicked: {e}"),  // JoinError
    }

    tokio::signal::ctrl_c().await?;

    Ok(())
}
