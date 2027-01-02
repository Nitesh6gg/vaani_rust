//! Asterisk res_audiosocket wire protocol: `kind(1) | len(2, big-endian) | payload`.
//! Audio payload (kind 0x12 slin16; 0x10 slin at 8 kHz on a narrowband call) is little-endian by definition.
//!
//! INVARIANT #11: a frame goes out in ONE write. Asterisk allows only 5ms
//! between reading a frame's header and its payload before it hangs the
//! channel up, so header and payload must never be separate writes.

use super::g711::{NARROW_SIZE, NarrowFrame};
use super::{FRAME_SIZE, Frame};
use std::io;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub const KIND_HANGUP: u8 = 0x00;
/// slin at 8 kHz, what a narrowband call writes (`NARROWBAND=asterisk`, externalMedia `format: "slin"`).
pub const KIND_SLIN: u8 = 0x10;
pub const KIND_SLIN12: u8 = 0x11;
pub const KIND_SLIN16: u8 = 0x12;

pub const HEADER_SIZE: usize = 3;

// One frame per 20ms tick, moved by value: boxing it would put an allocation on the hot path.
#[allow(clippy::large_enum_variant)]
#[derive(Debug, PartialEq, Eq)]
pub enum Inbound {
    /// A full 640-byte slin16 frame.
    Audio(Frame),
    /// A full 320-byte frame of 8 kHz slin, on a narrowband call only.
    Audio8(NarrowFrame),
    /// Audio of any other size: counted and dropped by the caller.
    BadAudio(usize),
    Hangup,
    /// UUID/DTMF/error/unknown: control plane, not the media pipeline.
    Control(u8, Vec<u8>),
}

/// What a frame of `kind` and payload size `len` is, before its payload is read. A narrowband call tells audio apart by size,
/// not kind: Asterisk versions differ in which audio kind they send for `slin` (0x10 or 0x12), so any audio kind of 320 bytes
/// is 8 kHz and of 640 bytes 16 kHz. Without `narrow`, only kind 0x12 of 640 bytes is audio (320 bytes is `BadAudio`).
enum Shape {
    Wide,
    Narrow,
    Bad,
    Other,
}

fn shape(kind: u8, len: usize, narrow: bool) -> Shape {
    match (kind, len, narrow) {
        (KIND_SLIN16, FRAME_SIZE, _) | (KIND_SLIN | KIND_SLIN12, FRAME_SIZE, true) => Shape::Wide,
        (KIND_SLIN | KIND_SLIN12 | KIND_SLIN16, NARROW_SIZE, true) => Shape::Narrow,
        (KIND_SLIN16, _, _) | (KIND_SLIN | KIND_SLIN12, _, true) => Shape::Bad,
        _ => Shape::Other,
    }
}

/// Reads exactly one frame; blocks until header and payload have arrived. `narrow`: the call asked for 8 kHz (see `shape`).
pub async fn read_frame<R: AsyncRead + Unpin>(r: &mut R, narrow: bool) -> io::Result<Inbound> {
    let mut hdr = [0u8; HEADER_SIZE];
    r.read_exact(&mut hdr).await?;
    let (kind, len) = (hdr[0], usize::from(u16::from_be_bytes([hdr[1], hdr[2]])));

    match shape(kind, len, narrow) {
        Shape::Wide => {
            let mut f = [0u8; FRAME_SIZE];
            r.read_exact(&mut f).await?;
            return Ok(Inbound::Audio(f));
        }
        Shape::Narrow => {
            let mut f = [0u8; NARROW_SIZE];
            r.read_exact(&mut f).await?;
            return Ok(Inbound::Audio8(f));
        }
        Shape::Bad | Shape::Other => {}
    }

    let mut payload = vec![0u8; len];
    r.read_exact(&mut payload).await?;
    Ok(match shape(kind, len, narrow) {
        Shape::Bad => Inbound::BadAudio(len),
        _ if kind == KIND_HANGUP => Inbound::Hangup,
        _ => Inbound::Control(kind, payload),
    })
}

/// The first whole frame in `buf` and how many bytes it used; `None` while `buf` doesn't hold a whole frame yet. The same
/// header rules and kinds as `read_frame`, for a reader that has the bytes already (a shard reading the socket).
pub fn parse(buf: &[u8], narrow: bool) -> Option<(Inbound, usize)> {
    let hdr = buf.get(..HEADER_SIZE)?;
    let (kind, len) = (hdr[0], usize::from(u16::from_be_bytes([hdr[1], hdr[2]])));
    let payload = buf.get(HEADER_SIZE..HEADER_SIZE + len)?;
    let inbound = match shape(kind, len, narrow) {
        Shape::Wide => Inbound::Audio(payload.try_into().expect("FRAME_SIZE bytes")),
        Shape::Narrow => Inbound::Audio8(payload.try_into().expect("NARROW_SIZE bytes")),
        Shape::Bad => Inbound::BadAudio(len),
        Shape::Other if kind == KIND_HANGUP => Inbound::Hangup,
        Shape::Other => Inbound::Control(kind, payload.to_vec()),
    };
    Some((inbound, HEADER_SIZE + len))
}

/// Builds `kind | len | payload` into `buf` and returns the used prefix.
pub fn encode_into<'a>(buf: &'a mut [u8], kind: u8, payload: &[u8]) -> io::Result<&'a [u8]> {
    let n = HEADER_SIZE + payload.len();
    if payload.len() > usize::from(u16::MAX) || buf.len() < n {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "audiosocket payload too large"));
    }
    buf[0] = kind;
    buf[1..3].copy_from_slice(&(payload.len() as u16).to_be_bytes());
    buf[HEADER_SIZE..n].copy_from_slice(payload);
    Ok(&buf[..n])
}

/// One `write_all` of the whole frame. `buf` is caller-owned scratch so the
/// 20ms loop reuses it instead of allocating.
pub async fn write_frame<W: AsyncWrite + Unpin>(w: &mut W, buf: &mut [u8], kind: u8, payload: &[u8]) -> io::Result<()> {
    let framed = encode_into(buf, kind, payload)?;
    w.write_all(framed).await
}

#[cfg(test)]
mod tests {
    use super::*;
    const KIND_UUID: u8 = 0x01;

    #[tokio::test]
    async fn roundtrip_audio_and_control() {
        let mut scratch = [0u8; HEADER_SIZE + FRAME_SIZE];
        let mut wire = Vec::new();
        let mut f = [0u8; FRAME_SIZE];
        f[0] = 7;
        f[639] = 9;
        write_frame(&mut wire, &mut scratch, KIND_SLIN16, &f).await.unwrap();
        write_frame(&mut wire, &mut scratch, KIND_UUID, b"abc").await.unwrap();
        write_frame(&mut wire, &mut scratch, KIND_SLIN16, &[1, 2]).await.unwrap();
        write_frame(&mut wire, &mut scratch, KIND_HANGUP, &[]).await.unwrap();

        let mut r = &wire[..];
        assert_eq!(read_frame(&mut r, false).await.unwrap(), Inbound::Audio(f));
        assert_eq!(read_frame(&mut r, false).await.unwrap(), Inbound::Control(KIND_UUID, b"abc".to_vec()));
        assert_eq!(read_frame(&mut r, false).await.unwrap(), Inbound::BadAudio(2));
        assert_eq!(read_frame(&mut r, false).await.unwrap(), Inbound::Hangup);
        assert!(read_frame(&mut r, false).await.is_err()); // EOF
    }

    #[test]
    fn header_is_big_endian_length() {
        let mut b = [0u8; 8];
        let out = encode_into(&mut b, KIND_SLIN16, &[0u8; 640]).unwrap_err();
        assert_eq!(out.kind(), io::ErrorKind::InvalidInput); // scratch too small
        let mut b = [0u8; 643];
        let out = encode_into(&mut b, KIND_SLIN16, &[0u8; 640]).unwrap();
        assert_eq!(&out[..3], &[0x12, 0x02, 0x80]);
    }

    fn framed(kind: u8, payload: &[u8]) -> Vec<u8> {
        let mut b = vec![kind];
        b.extend_from_slice(&(payload.len() as u16).to_be_bytes());
        b.extend_from_slice(payload);
        b
    }

    #[test]
    fn narrow_calls_take_320_byte_audio_of_any_audio_kind() {
        for kind in [KIND_SLIN, KIND_SLIN12, KIND_SLIN16] {
            assert_eq!(parse(&framed(kind, &[7u8; 320]), true), Some((Inbound::Audio8([7u8; 320]), 323)), "kind {kind}");
        }
        assert_eq!(parse(&framed(KIND_SLIN, &[1u8; 640]), true).unwrap().0, Inbound::Audio([1u8; 640]));
        assert_eq!(parse(&framed(KIND_SLIN16, &[0u8; 500]), true).unwrap().0, Inbound::BadAudio(500));
        assert_eq!(parse(&framed(KIND_HANGUP, &[]), true).unwrap().0, Inbound::Hangup);
    }

    #[test]
    fn wide_calls_keep_todays_rules() {
        assert_eq!(parse(&framed(KIND_SLIN16, &[0u8; 320]), false).unwrap().0, Inbound::BadAudio(320));
        assert_eq!(parse(&framed(KIND_SLIN, &[0u8; 320]), false).unwrap().0, Inbound::Control(KIND_SLIN, vec![0u8; 320]));
    }

    #[tokio::test]
    async fn read_frame_follows_the_same_rules() {
        for kind in [KIND_SLIN, KIND_SLIN12, KIND_SLIN16] {
            assert_eq!(read_frame(&mut &framed(kind, &[7u8; 320])[..], true).await.unwrap(), Inbound::Audio8([7u8; 320]));
        }
        assert_eq!(read_frame(&mut &framed(KIND_SLIN, &[1u8; 640])[..], true).await.unwrap(), Inbound::Audio([1u8; 640]));
        assert_eq!(read_frame(&mut &framed(KIND_SLIN16, &[0u8; 500])[..], true).await.unwrap(), Inbound::BadAudio(500));
        assert_eq!(read_frame(&mut &framed(KIND_SLIN16, &[0u8; 320])[..], false).await.unwrap(), Inbound::BadAudio(320));
        assert_eq!(read_frame(&mut &framed(KIND_SLIN, &[0u8; 320])[..], false).await.unwrap(), Inbound::Control(KIND_SLIN, vec![0u8; 320]));
    }

    #[tokio::test]
    async fn a_narrow_write_is_one_323_byte_frame() {
        let mut wire = Vec::new();
        let mut scratch = [0u8; HEADER_SIZE + FRAME_SIZE];
        write_frame(&mut wire, &mut scratch, KIND_SLIN, &[3u8; 320]).await.unwrap();
        assert_eq!(wire.len(), 323);
        assert_eq!(&wire[..3], &[0x10, 0x01, 0x40]);
    }
}
