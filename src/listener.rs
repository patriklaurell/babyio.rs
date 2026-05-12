use std::{cmp::Reverse, collections::BinaryHeap, pin::pin, thread, time::Duration};

use cpal::{
    OutputCallbackInfo, StreamConfig,
    traits::{DeviceTrait, HostTrait, StreamTrait},
};
use futures::{StreamExt, future::select, select};
use iroh::{Endpoint, endpoint::presets};
use iroh_tickets::{Ticket, endpoint::EndpointTicket};
use n0_future::Either;
use postcard::from_bytes;
use rtrb::{PopError, PushError};
use serde::de::DeserializeOwned;
use tokio_util::codec::{FramedRead, LinesCodec};

use crate::{
    ALPN,
    broadcaster::audio_actor::{AudioEncodingParams, AudioSampleFormat},
};

pub mod error {
    use cpal::{BuildStreamError, DefaultStreamConfigError, PlayStreamError};
    use iroh::endpoint::{BindError, ConnectError, ConnectionError};
    use iroh_tickets::ParseError;
    use thiserror::Error;
    use tokio_util::codec::LinesCodecError;

    #[derive(Debug, Error)]
    pub enum Error {
        #[error("LinesCodexError")]
        LinesCodecError(#[from] LinesCodecError),
        #[error("BindError")]
        BindError(#[from] BindError),
        #[error("ConnectionError")]
        ConnectionError(#[from] ConnectionError),
        #[error("TicketParseError")]
        TicketParseError(#[from] ParseError),
        #[error("ConnectError")]
        ConnectError(#[from] ConnectError),
        #[error("CPAL config error")]
        CpalConfigError(#[from] DefaultStreamConfigError),
        #[error("Build stream error")]
        BuildStreamError(#[from] BuildStreamError),
        #[error("Play stream error")]
        PlayStreamError(#[from] PlayStreamError),
        #[error("Opus error: {0}")]
        OpusError(#[from] opus::Error),
        #[error("Postcard error")]
        PostcardError(#[from] postcard::Error),
        #[error("Generic: {0}")]
        Generic(String),
    }
}
pub async fn listener_loop(talker_ticket: &str) -> Result<(), error::Error> {
    let span = tracing::info_span!("listener_loop");
    let _guard = span.enter();

    // Setup CPAL device for audio playback
    tracing::info!("setting up audio playback");
    let host = cpal::default_host();
    let device = host.default_output_device().expect("no output device");
    let supported_config = device.default_output_config()?;
    tracing::info!("supported_config = {:?}", supported_config);
    let sample_format = supported_config.sample_format();
    println!("sample format : {:?}", sample_format);

    // Setup iroh connection
    println!("Establishing connection to broadcaster...");
    let endpoint = Endpoint::bind(presets::N0).await?;
    tracing::info!(endpoint = ?endpoint, "");

    let ticket = EndpointTicket::deserialize(talker_ticket)?;
    tracing::info!("connecting to {:?}", ticket);

    let conn = endpoint
        .connect(ticket.endpoint_addr().clone(), ALPN)
        .await?;
    tracing::info!(connection = ?conn, "iroh connection established");
    println!("Connection established.");

    // Decode audio params
    let audio_encoding_bytes = conn.read_datagram().await?;
    let audio_encoding_params: AudioEncodingParams = from_bytes(&audio_encoding_bytes)?;
    println!("using audio encoding: {:?}", audio_encoding_params);
    let pcm_samples_per_frame = audio_encoding_params.pcm_samples_per_frame();
    let mut decoder =
        opus::Decoder::try_from(&audio_encoding_params).map_err(|e| error::Error::Generic(e))?;

    let mut jitter_buf = BinaryHeap::new();
    let (mut rtrb_prod, mut rtrb_cons) = rtrb::RingBuffer::new(48000);

    // Setup CPAL output stream
    let config = StreamConfig {
        channels: audio_encoding_params.channels,
        sample_rate: audio_encoding_params.sample_rate,
        buffer_size: cpal::BufferSize::Default,
    };
    let output_stream = device.build_output_stream(
        &config.into(),
        move |data: &mut [f32], _info: &OutputCallbackInfo| {
            for sample in data.iter_mut() {
                *sample = match rtrb_cons.pop() {
                    Ok(s) => s,
                    Err(PopError::Empty) => break,
                };
            }
        },
        |e| panic!("output stream error: {:?}", e),
        None,
    )?;
    output_stream.play()?;

    loop {
        match conn.read_datagram().await {
            Ok(packet) => {
                let seq_nr = u16::from_be_bytes([packet[0], packet[1]]);
                let opus_frame = packet.slice(2..);

                let span = tracing::info_span!(
                    "QUIC received datagram",
                    datagram_index = seq_nr,
                    num_bytes = opus_frame.len(),
                );
                let _guard = span.enter();

                // We use Reverse since BinaryHeap is a max-heap
                jitter_buf.push(Reverse((seq_nr, opus_frame)));

                if jitter_buf.len() > 4 {
                    // Unwrap is safe since jitter_buf.len() > 0
                    let Reverse((seq_nr, opus_frame)) = jitter_buf.pop().unwrap();

                    // Pre-alloacate vec for PCM samples
                    let mut pcm_samples = vec![0f32; pcm_samples_per_frame];

                    let n = if let AudioSampleFormat::F32 = audio_encoding_params.sample_format {
                        // TODO: implement FEC error correction
                        tracing::info!("Decoding frame");
                        decoder.decode_float(&opus_frame, pcm_samples.as_mut_slice(), false)?
                    } else {
                        // TODO: implement support for other sample formats
                        panic!("Only F32 sample format is supported");
                    };
                    tracing::info!(num_bytes = n, "Decoding succeeded");

                    let decoded_len = n * audio_encoding_params.channels as usize;
                    let decoded_samples = &pcm_samples[..decoded_len];
                    let rms = if decoded_samples.is_empty() {
                        0.0
                    } else {
                        let sum_squares = decoded_samples.iter().map(|s| s * s).sum::<f32>();
                        (sum_squares / decoded_samples.len() as f32).sqrt()
                    };
                    tracing::info!("decoded rms: {rms}");

                    // Push samples to ring buffer
                    for sample in decoded_samples {
                        match rtrb_prod.push(*sample) {
                            Ok(_) => {}
                            Err(PushError::Full(_)) => {
                                tracing::warn!("Ring buffer was full. Dropping samples.");
                                break;
                            } // drop samples if buffer is full
                        }
                    }
                }
            }
            Err(e) => {
                let span = tracing::error_span!("QUIC error");
                let _guard = span.enter();
                tracing::error!(error = ?e, "error receiving datagram");

                thread::sleep(Duration::from_secs(10));
            }
        }
    }
}
