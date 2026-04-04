use cpal::traits::HostTrait;
use futures::{SinkExt, StreamExt};
use iroh::{
    Endpoint,
    endpoint::{BindError, ConnectError, Connection, ConnectionError, WriteError, presets},
    protocol::{AcceptError, ProtocolHandler, Router},
};
use iroh_tickets::{ParseError, Ticket, endpoint::EndpointTicket};
use n0_error::{AnyError, Meta, Result};
use n0_future::boxed::BoxFuture;
use tokio::sync::mpsc::{self, error::SendError};
use tokio_util::codec::{FramedRead, FramedWrite, LinesCodec, LinesCodecError};
