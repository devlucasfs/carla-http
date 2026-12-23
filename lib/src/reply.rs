//! The body of a response: in memory, written little by little by a service, or a file.

use std::{io, pin::Pin, task::{Context, Poll}, sync::{Arc, atomic::{AtomicBool, Ordering}}};

use bytes::{Bytes, BytesMut};
use http_body_util::{BodyExt, StreamBody, combinators::UnsyncBoxBody};
use hyper::body::{Body, Frame, SizeHint};
use tokio::{io::AsyncReadExt, sync::mpsc};

const PIECE: usize = 64 * 1024;

pub enum Reply {
    Full(Bytes),
    /* `failed` tells a stream that was cut from one that ended */
    Stream { pieces: mpsc::Receiver<Bytes>, failed: Arc<AtomicBool> },
    File { file: tokio::fs::File, left: u64 },
}

impl Reply {
    pub fn size(&self) -> Option<u64> {
        match self {
            Self::Full(data) => Some(data.len() as u64),
            Self::Stream { .. } => None,
            Self::File { left, .. } => Some(*left),
        }
    }

    pub async fn next(&mut self) -> Option<io::Result<Bytes>> {
        match self {
            Self::Full(data) if data.is_empty() => None,
            Self::Full(data) => Some(Ok(std::mem::take(data))),
            Self::Stream { pieces, failed } => match pieces.recv().await {
                Some(piece) => Some(Ok(piece)),
                None if failed.swap(false, Ordering::SeqCst) =>
                    Some(Err(io::ErrorKind::TimedOut.into())),
                None => None,
            },
            Self::File { left: 0, .. } => None,
            Self::File { file, left } => {
                let mut piece = BytesMut::with_capacity(PIECE.min(*left as usize));
                match file.take(*left).read_buf(&mut piece).await {
                    // it got shorter after its size was sent
                    Ok(0) => { *left = 0; Some(Err(io::ErrorKind::UnexpectedEof.into())) }
                    Ok(size) => { *left -= size as u64; Some(Ok(piece.freeze())) }
                    Err(error) => { *left = 0; Some(Err(error)) }
                }
            }
        }
    }

    pub fn into_body(self) -> ReplyBody {
        match self {
            Self::File { .. } => ReplyBody::File(StreamBody::new(futures_util::stream::unfold(self, |mut reply| async {
                let piece = reply.next().await?;
                Some((piece.map(Frame::data), reply))
            })).boxed_unsync()),
            reply => ReplyBody::Memory(reply),
        }
    }
}

/// What hyper takes the body from. Only a file needs memory for that.
pub enum ReplyBody { Memory(Reply), File(UnsyncBoxBody<Bytes, io::Error>) }

impl Body for ReplyBody {
    type Data = Bytes;
    type Error = io::Error;

    fn poll_frame(self: Pin<&mut Self>, context: &mut Context) -> Poll<Option<io::Result<Frame<Bytes>>>> {
        match self.get_mut() {
            Self::File(body) => Pin::new(body).poll_frame(context),
            Self::Memory(reply) => match reply {
                Reply::Full(data) if data.is_empty() => Poll::Ready(None),
                Reply::Full(data) => Poll::Ready(Some(Ok(Frame::data(std::mem::take(data))))),
                Reply::Stream { pieces, failed } => pieces.poll_recv(context).map(|piece| match piece {
                    Some(piece) => Some(Ok(Frame::data(piece))),
                    None if failed.swap(false, Ordering::SeqCst) => Some(Err(io::ErrorKind::TimedOut.into())),
                    None => None,
                }),
                Reply::File { .. } => unreachable!("`into_body` puts it in the other one"),
            },
        }
    }

    fn is_end_stream(&self) -> bool { matches!(self, Self::Memory(Reply::Full(data)) if data.is_empty()) }

    fn size_hint(&self) -> SizeHint {
        match self {
            Self::Memory(Reply::Full(data)) => SizeHint::with_exact(data.len() as u64),
            _ => SizeHint::default(),
        }
    }
}
