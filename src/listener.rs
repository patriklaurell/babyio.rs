use cpal::traits::{DeviceTrait, HostTrait};
use futures::StreamExt;
use iroh::{Endpoint, endpoint::presets};
use iroh_tickets::{Ticket, endpoint::EndpointTicket};
use tokio_util::codec::{FramedRead, LinesCodec};

use crate::ALPN;

pub mod error {
    use cpal::DefaultStreamConfigError;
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
    }
}
pub async fn listener_loop(talker_ticket: &str) -> Result<(), error::Error> {
    println!("setting up audio playback");
    let host = cpal::default_host();
    let device = host.default_output_device().expect("no output device");
    let supported = device.default_output_config()?;
    let sample_format = supported.sample_format();
    println!("sample format : {:?}", sample_format);

    println!("Establishing connection to broadcaster...");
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
