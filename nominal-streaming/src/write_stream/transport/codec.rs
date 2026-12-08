//! The codec of a `WriteStream` call.

use nominal_api::tonic::nominal::channel_writer::v2::WriteStreamResponse;
use prost::Message;
use tonic::codec::Codec;
use tonic::codec::DecodeBuf;
use tonic::codec::Decoder;
use tonic::codec::EncodeBuf;
use tonic::codec::Encoder;
use tonic::Status;

use crate::write_stream::OutboundMessage;

/// What the request stream hands to the encoder.
#[derive(Debug)]
pub(super) enum Outbound {
    Message(OutboundMessage),
    /// The caller gave up on the call. Encoding it fails on purpose: a failed request body is the
    /// only thing that makes hyper reset the stream instead of ending it normally.
    Abort,
}

/// Requests are written as the bytes they already are; responses are decoded with prost.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct WriteStreamCodec;

impl Codec for WriteStreamCodec {
    type Encode = Outbound;
    type Decode = WriteStreamResponse;
    type Encoder = RequestEncoder;
    type Decoder = ResponseDecoder;

    fn encoder(&mut self) -> Self::Encoder {
        RequestEncoder
    }

    fn decoder(&mut self) -> Self::Decoder {
        ResponseDecoder
    }
}

#[derive(Debug)]
pub(super) struct RequestEncoder;

impl Encoder for RequestEncoder {
    type Item = Outbound;
    type Error = Status;

    fn encode(&mut self, item: Self::Item, dst: &mut EncodeBuf<'_>) -> Result<(), Self::Error> {
        match item {
            Outbound::Message(message) => {
                // One exact allocation for a chunk, not repeated growth from tonic's 8 KiB.
                dst.reserve(message.encoded_len());
                message.encode(dst);
                Ok(())
            }
            Outbound::Abort => Err(Status::cancelled("the call was abandoned by the client")),
        }
    }
}

#[derive(Debug)]
pub(super) struct ResponseDecoder;

impl Decoder for ResponseDecoder {
    type Item = WriteStreamResponse;
    type Error = Status;

    fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<Self::Item>, Self::Error> {
        WriteStreamResponse::decode(src)
            .map(Some)
            .map_err(|e| Status::internal(format!("malformed WriteStreamResponse: {e}")))
    }
}
