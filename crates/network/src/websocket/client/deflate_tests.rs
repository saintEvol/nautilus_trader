use bytes::Bytes;
use futures_util::StreamExt;
use sockudo_ws::{DeflateConfig, DeflateContext, handshake};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::{Duration, InboundConfig, SockudoTarget, WebSocketClientInner, WebSocketConfig};
use crate::transport::{Message, sockudo::validate_extra_headers, sockudo_deflate::OFFER};

async fn receive_first_message(negotiate: bool) {
    let url = "ws://market-data.example.test/stream";
    let (io, mut server_io) = tokio::io::duplex(16_384);
    let text = "BTCUSDT bid 87000.00 ask 87000.01 ".repeat(64);
    let payload = text.clone();
    let peer = tokio::spawn(async move {
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            request.push(server_io.read_u8().await.unwrap());
        }
        let (parsed, _) = handshake::parse_request(&request).unwrap().unwrap();
        assert_eq!(parsed.extensions, Some(OFFER));
        let accept = handshake::generate_accept_key(parsed.key);
        let mut response =
            handshake::build_response(&accept, None, negotiate.then_some("permessage-deflate"))
                .to_vec();
        let frame = if negotiate {
            let mut deflate = DeflateContext::server(DeflateConfig::default());
            deflate.compress(payload.as_bytes()).unwrap().unwrap()
        } else {
            Bytes::from(payload)
        };
        // The first frame can arrive in the same read as the upgrade
        response.push(if negotiate { 0xc1 } else { 0x81 });
        if frame.len() <= 125 {
            response.push(u8::try_from(frame.len()).unwrap());
        } else {
            response.push(126);
            response.extend(u16::try_from(frame.len()).unwrap().to_be_bytes());
        }
        response.extend_from_slice(&frame);
        server_io.write_all(&response).await.unwrap();
    });

    let mut config = WebSocketConfig::builder()
        .url(url.to_owned())
        .build()
        .unwrap();
    config.enable_permessage_deflate();
    validate_extra_headers(&config.headers).unwrap();
    let target = SockudoTarget::parse(url).unwrap();
    let (_writer, mut reader) = WebSocketClientInner::finish_sockudo_handshake(
        io,
        &target,
        &config.headers,
        InboundConfig::default(),
    )
    .await
    .unwrap();
    assert_eq!(reader.next().await.unwrap().unwrap(), Message::text(text));
    peer.await.unwrap();
}

#[tokio::test]
async fn websocket_permessage_deflate_decodes_compressed_first_frame() {
    tokio::time::timeout(Duration::from_secs(3), receive_first_message(true))
        .await
        .unwrap();
}

#[tokio::test]
async fn websocket_permessage_deflate_preserves_plain_stream_after_decline() {
    tokio::time::timeout(Duration::from_secs(3), receive_first_message(false))
        .await
        .unwrap();
}
