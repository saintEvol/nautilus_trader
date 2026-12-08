//! Client negotiation and transport for Sockudo per-message compression.

use std::future::ready;

use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use sockudo_ws::{
    Config, DeflateConfig, deflate::parse_deflate_offer, error::Error as SockudoError,
    protocol::Message as SockudoMessage, stream::CompressedWebSocketStream,
};
use tokio::io::{AsyncRead, AsyncWrite};

use super::{BoxedWsTransport, Message, TransportError};

pub(crate) const EXTENSIONS_HEADER: &str = "sec-websocket-extensions";
pub(crate) const OFFER: &str = "permessage-deflate; client_max_window_bits";

pub(crate) fn is_offer(name: &str, value: &str) -> bool {
    name.eq_ignore_ascii_case(EXTENSIONS_HEADER) && value == OFFER
}

pub(crate) fn negotiated_config(
    headers: &[(String, String)],
    response: Option<&str>,
) -> Result<Option<DeflateConfig>, TransportError> {
    let Some(response) = response else {
        return Ok(None);
    };
    if !headers.iter().any(|(name, value)| is_offer(name, value)) {
        return Err(SockudoError::HandshakeFailed("unsolicited WebSocket extension").into());
    }
    let params = parse_deflate_offer(response).ok_or(SockudoError::HandshakeFailed(
        "invalid permessage-deflate response",
    ))?;
    if params
        .iter()
        .any(|&(name, value)| name == "client_max_window_bits" && value.is_none())
    {
        return Err(SockudoError::HandshakeFailed(
            "client_max_window_bits response requires a value",
        )
        .into());
    }
    Ok(Some(DeflateConfig::from_params(&params)?))
}

pub(crate) fn compressed_transport<S>(
    stream: S,
    config: Config,
    deflate: DeflateConfig,
    leftover: Option<Bytes>,
) -> BoxedWsTransport
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let ws = CompressedWebSocketStream::client_with_leftover(stream, config, deflate, leftover);
    Box::pin(
        ws.map(|message| message.map(Message::from).map_err(TransportError::from))
            .sink_map_err(TransportError::from)
            .with(|message: Message| ready(Ok::<_, TransportError>(SockudoMessage::from(message)))),
    )
}
