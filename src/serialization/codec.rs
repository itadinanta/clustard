//! Message serialization: the hand-rolled frame codec (DESIGN § 6,
//! `[proposed]`). **Crate-internal** — callers speak ask/tell, never
//! frames. No serde, ever, in this crate (R-CMP / ADR-0003 spirit).
//!
//! Framed binary over an abstract duplex byte stream (carrier-agnostic,
//! R-TRN-6 — v1's carrier is plain TCP):
//!
//! ```text
//! frame   := header body
//! header  := magic u32 (0x434C5354) | version u8 (=1) | msg_type u8
//!          | flags u16 (=0, reserved) | msg_id u64          -- 16 bytes
//! blob16  := len u16 | bytes        blob32 := len u32 | bytes
//! ```
//!
//! All integers big-endian. `msg_id` is chosen by the requester of the
//! exchange and echoed by Ack / Nack / Response; the variants below carry
//! it explicitly so the codec never needs out-of-band state.

use crate::{
    Config,
    core::{Error, Result, TargetId},
};

/// Wire magic: `0x434C5354` ("CLST") — same value as the placement hash
/// seed but an independent literal (header check, not a hash input).
pub(crate) const MAGIC: u32 = 0x43_4C_53_54;

/// Protocol version emitted by this crate (R-TRN-4: every frame carries
/// it; unknown versions are rejected at the frame level, never
/// misinterpreted).
pub(crate) const VERSION: u8 = 1;

/// Header size: magic u32 + version u8 + type u8 + flags u16 + msg_id u64.
pub(crate) const HEADER_LEN: usize = 16;

// `msg_type` codes (DESIGN § 6). New types append; never renumber.
const TYPE_HELLO: u8 = 1;
const TYPE_PING: u8 = 2;
const TYPE_PONG: u8 = 3;
const TYPE_ACK: u8 = 4;
const TYPE_NACK: u8 = 5;
const TYPE_TELL: u8 = 6;
const TYPE_ASK: u8 = 7;
const TYPE_RESPONSE: u8 = 8;

// `NackReason` codes. Unrecognized codes decode to [`NackReason::Unknown`].
const NACK_NOT_OWNER: u8 = 1;
const NACK_BUSY: u8 = 2;
const NACK_NOT_ACCEPTED: u8 = 3;

// `ResponseStatus` codes.
const RESP_OK: u8 = 0;
const RESP_ERROR: u8 = 1;

/// One decoded protocol frame. Routed variants (`Tell`, `Ask`,
/// `Response`) carry the `from` party and the target placement decides
/// on; the receiver applies the ownership check + discard rule (§ 7).
/// **Response is a routed frame**, not a connection-local reply —
/// R-MSG-3's "reply to the sender's target id" made literal (§ 6).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Frame {
    /// Connection preamble — must be the first frame on a connection
    /// (R-TRN-3). `msg_id` is 0.
    Hello {
        /// The dialer's node name.
        node_name: String,
        /// The dialer's boot id, 16 raw bytes (equality-only).
        boot_id: [u8; 16],
    },
    /// Keepalive (interval ≤ poll interval, § 8).
    Ping,
    Pong,
    /// Connection-local: Tell accepted — the application took
    /// responsibility (R-MSG-4). Echoes the request's `msg_id`.
    Ack {
        msg_id: u64,
    },
    /// Connection-local refusal. Echoes the request's `msg_id`.
    Nack {
        msg_id: u64,
        reason: NackReason,
        /// Believed owner node name for `NotOwner`; may be empty.
        hint: Option<String>,
    },
    /// One-way message to `target` from `from`.
    Tell {
        msg_id: u64,
        from: TargetId,
        target: TargetId,
        payload: Vec<u8>,
    },
    /// Request to `target` from `from`; `from` **is** the reply
    /// destination — no separate reply_to field (R-MSG-3, R-ID-4).
    Ask {
        msg_id: u64,
        from: TargetId,
        target: TargetId,
        payload: Vec<u8>,
    },
    /// Routed reply: `from` = the request's target, `target` = the
    /// request's `from`. Correlated by `(from target, msg_id)` on the
    /// node hosting the `from` id.
    Response {
        msg_id: u64,
        from: TargetId,
        target: TargetId,
        status: ResponseStatus,
        payload: Vec<u8>,
    },
}

impl Frame {
    /// The exchange id this frame carries or echoes (`0` for the
    /// connection-local `Hello`/`Ping`/`Pong`).
    pub(crate) fn msg_id(&self) -> u64 {
        match self {
            Frame::Hello { .. } | Frame::Ping | Frame::Pong => 0,
            Frame::Ack { msg_id }
            | Frame::Nack { msg_id, .. }
            | Frame::Tell { msg_id, .. }
            | Frame::Ask { msg_id, .. }
            | Frame::Response { msg_id, .. } => *msg_id,
        }
    }
}

/// Why a frame was refused (§ 6). `NotOwner` and `Busy` are retryable;
/// `NotAccepted` is **not** — the app refused, not the placement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NackReason {
    /// `view.owner(target) != self` on the receiver.
    NotOwner,
    /// Mailbox / pending slot full, or node over its caps.
    Busy,
    /// Shutdown, malformed, version, oversized, or activation refused.
    NotAccepted,
    /// Catch-all for an unrecognized reason code on the wire.
    Unknown,
}

impl NackReason {
    /// Whether the sender should refresh its view and retry (R-MSG-4/5).
    pub(crate) fn retryable(self) -> bool {
        matches!(self, NackReason::NotOwner | NackReason::Busy)
    }

    fn to_u8(self) -> u8 {
        match self {
            NackReason::NotOwner => NACK_NOT_OWNER,
            NackReason::Busy => NACK_BUSY,
            NackReason::NotAccepted => NACK_NOT_ACCEPTED,
            // Never emitted: a code we received as Unknown has no
            // stable code to echo; `NotAccepted` is the safe downgrade.
            NackReason::Unknown => NACK_NOT_ACCEPTED,
        }
    }

    fn from_u8(code: u8) -> Self {
        match code {
            NACK_NOT_OWNER => NackReason::NotOwner,
            NACK_BUSY => NackReason::Busy,
            NACK_NOT_ACCEPTED => NackReason::NotAccepted,
            _ => NackReason::Unknown,
        }
    }
}

/// Ask outcome (`Response.status`): the handler's `Ok`/`Err` mapped to
/// the wire; `Error`'s payload is diagnostic bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ResponseStatus {
    Ok,
    Error,
}

/// Encode `frame` into `out` (header + body, caps pre-checked by the
/// caller against the configured `max_*` sizes, R-TRN-5).
pub(crate) fn encode(frame: &Frame, out: &mut Vec<u8>) {
    let (ty, msg_id): (u8, u64) = match frame {
        Frame::Hello { .. } => (TYPE_HELLO, 0),
        Frame::Ping => (TYPE_PING, 0),
        Frame::Pong => (TYPE_PONG, 0),
        Frame::Ack { msg_id } => (TYPE_ACK, *msg_id),
        Frame::Nack { msg_id, .. } => (TYPE_NACK, *msg_id),
        Frame::Tell { msg_id, .. } => (TYPE_TELL, *msg_id),
        Frame::Ask { msg_id, .. } => (TYPE_ASK, *msg_id),
        Frame::Response { msg_id, .. } => (TYPE_RESPONSE, *msg_id),
    };
    out.extend_from_slice(&MAGIC.to_be_bytes());
    out.push(VERSION);
    out.push(ty);
    out.extend_from_slice(&0u16.to_be_bytes()); // reserved flags, § 6
    out.extend_from_slice(&msg_id.to_be_bytes());

    match frame {
        Frame::Hello { node_name, boot_id } => {
            write_blob16(out, node_name.as_bytes());
            out.extend_from_slice(boot_id);
        }
        Frame::Ping | Frame::Pong | Frame::Ack { .. } => {}
        Frame::Nack { reason, hint, .. } => {
            out.push(reason.to_u8());
            write_blob16(out, hint.as_deref().unwrap_or("").as_bytes());
        }
        Frame::Tell {
            from,
            target,
            payload,
            ..
        }
        | Frame::Ask {
            from,
            target,
            payload,
            ..
        } => {
            write_blob16(out, from.as_bytes());
            write_blob16(out, target.as_bytes());
            write_blob32(out, payload);
        }
        Frame::Response {
            from,
            target,
            status,
            payload,
            ..
        } => {
            write_blob16(out, from.as_bytes());
            write_blob16(out, target.as_bytes());
            out.push(match status {
                ResponseStatus::Ok => RESP_OK,
                ResponseStatus::Error => RESP_ERROR,
            });
            write_blob32(out, payload);
        }
    }
}

/// A cursor over a complete frame buffer. All errors are
/// [`Error::NotAccepted`]: a malformed frame is the app-protocol refusal
/// (§ 13), never a partial-parse success.
struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let end = self
            .pos
            .checked_add(n)
            .filter(|&end| end <= self.buf.len())
            .ok_or(Error::NotAccepted)?;
        let slice = &self.buf[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }

    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_be_bytes(
            self.take(8)?.try_into().expect("8 bytes"),
        ))
    }

    fn blob16(&mut self) -> Result<Vec<u8>> {
        let len = u16::from_be_bytes(self.take(2)?.try_into().expect("2 bytes")) as usize;
        Ok(self.take(len)?.to_vec())
    }

    fn blob32(&mut self) -> Result<Vec<u8>> {
        let len = u32::from_be_bytes(self.take(4)?.try_into().expect("4 bytes")) as usize;
        Ok(self.take(len)?.to_vec())
    }

    fn done(&self) -> bool {
        self.pos == self.buf.len()
    }
}

/// Decode one frame from a complete buffer (the transport owns framing:
/// it reads `header` then the declared body length, never delivering
/// partial frames, R-TRN-5).
pub(crate) fn decode(buf: &[u8]) -> Result<Frame> {
    if buf.len() < HEADER_LEN {
        return Err(Error::NotAccepted);
    }
    let mut head = Reader { buf, pos: 0 };
    let magic = u32::from_be_bytes(head.take(4)?.try_into().expect("4 bytes"));
    let version = head.u8()?;
    let ty = head.u8()?;
    let _flags = u16::from_be_bytes(head.take(2)?.try_into().expect("2 bytes"));
    let msg_id = head.u64()?;
    if magic != MAGIC || version != VERSION {
        // Header-level rejection (§ 6): never misinterpret another
        // protocol's bytes.
        return Err(Error::NotAccepted);
    }
    let mut r = Reader {
        buf,
        pos: HEADER_LEN,
    };
    let frame = match ty {
        TYPE_HELLO => Frame::Hello {
            node_name: String::from_utf8(r.blob16()?).map_err(|_| Error::NotAccepted)?,
            boot_id: r.take(16)?.try_into().expect("16 bytes"),
        },
        TYPE_PING => Frame::Ping,
        TYPE_PONG => Frame::Pong,
        TYPE_ACK => Frame::Ack { msg_id },
        TYPE_NACK => {
            let reason = NackReason::from_u8(r.u8()?);
            let hint_bytes = r.blob16()?;
            let hint = String::from_utf8(hint_bytes).map_err(|_| Error::NotAccepted)?;
            Frame::Nack {
                msg_id,
                reason,
                hint: (!hint.is_empty()).then_some(hint),
            }
        }
        TYPE_TELL => Frame::Tell {
            msg_id,
            from: TargetId::new(r.blob16()?),
            target: TargetId::new(r.blob16()?),
            payload: r.blob32()?,
        },
        TYPE_ASK => Frame::Ask {
            msg_id,
            from: TargetId::new(r.blob16()?),
            target: TargetId::new(r.blob16()?),
            payload: r.blob32()?,
        },
        TYPE_RESPONSE => {
            // Grammar order per § 6: from, target, status, payload.
            let from = TargetId::new(r.blob16()?);
            let target = TargetId::new(r.blob16()?);
            let status = match r.u8()? {
                RESP_OK => ResponseStatus::Ok,
                RESP_ERROR => ResponseStatus::Error,
                _ => return Err(Error::NotAccepted),
            };
            Frame::Response {
                msg_id,
                from,
                target,
                status,
                payload: r.blob32()?,
            }
        }
        // Unknown type: there is no body-length field to frame past, so
        // the stream cannot be resynchronized — the reader Nacks
        // `NotAccepted` and closes (examples/benchmark DESIGN deviation 4).
        _ => return Err(Error::NotAccepted),
    };
    // Trailing bytes after a complete frame mean a length lie upstream.
    if !r.done() {
        return Err(Error::NotAccepted);
    }
    Ok(frame)
}

/// Bytes the complete frame starting at `buf` occupies, or `Ok(None)`
/// while more bytes are needed. The header declares no body length, so
/// the blob length prefixes are scanned — and checked against the
/// configured caps as they are read (R-TRN-5): an oversized declared
/// length is refused without waiting for the bytes.
///
/// `Err(NotAccepted)` means the frame header or declared lengths are
/// malformed or over cap; the connection cannot be trusted further.
pub(crate) fn frame_len(buf: &[u8], config: &Config) -> Result<Option<usize>> {
    if buf.len() < HEADER_LEN {
        return Ok(None);
    }
    let magic = u32::from_be_bytes(buf[0..4].try_into().expect("4 bytes"));
    let version = buf[4];
    let ty = buf[5];
    if magic != MAGIC || version != VERSION {
        return Err(Error::NotAccepted);
    }
    if buf.len() > config.max_frame_len {
        return Err(Error::TooLong {
            field: "frame".into(),
            len: buf.len(),
        });
    }
    let mut r = Reader {
        buf,
        pos: HEADER_LEN,
    };
    let blob16 = |r: &mut Reader<'_>| -> Result<Option<()>> {
        if r.buf.len() - r.pos < 2 {
            return Ok(None);
        }
        let len = u16::from_be_bytes(r.take(2)?.try_into().expect("2 bytes")) as usize;
        if len > config.max_target_len {
            return Err(Error::TooLong {
                field: "target".into(),
                len,
            });
        }
        if r.buf.len() - r.pos < len {
            return Ok(None);
        }
        r.take(len)?;
        Ok(Some(()))
    };
    let blob32 = |r: &mut Reader<'_>| -> Result<Option<()>> {
        if r.buf.len() - r.pos < 4 {
            return Ok(None);
        }
        let len = u32::from_be_bytes(r.take(4)?.try_into().expect("4 bytes")) as usize;
        if len > config.max_payload_len {
            return Err(Error::TooLong {
                field: "payload".into(),
                len,
            });
        }
        if r.buf.len() - r.pos < len {
            return Ok(None);
        }
        r.take(len)?;
        Ok(Some(()))
    };
    let complete = match ty {
        TYPE_HELLO => blob16(&mut r)?.is_some() && r.buf.len() - r.pos >= 16 && r.take(16).is_ok(),
        TYPE_PING | TYPE_PONG | TYPE_ACK => true,
        TYPE_NACK => {
            if r.buf.len() - r.pos < 1 {
                false
            } else {
                r.take(1).is_ok() && blob16(&mut r)?.is_some()
            }
        }
        TYPE_TELL | TYPE_ASK => {
            blob16(&mut r)?.is_some() && blob16(&mut r)?.is_some() && blob32(&mut r)?.is_some()
        }
        TYPE_RESPONSE => {
            blob16(&mut r)?.is_some()
                && blob16(&mut r)?.is_some()
                && r.buf.len() - r.pos >= 1
                && r.take(1).is_ok()
                && blob32(&mut r)?.is_some()
        }
        // Unknown type: cannot be framed past (see `decode`).
        _ => return Err(Error::NotAccepted),
    };
    Ok(complete.then_some(r.pos))
}

/// Reject a frame whose fields exceed the configured caps before it goes
/// on the wire (R-TRN-5; the receive side enforces the same caps in
/// [`frame_len`]).
pub(crate) fn check_frame_caps(frame: &Frame, config: &Config) -> Result<()> {
    let check = |field: &str, len: usize, max: usize| -> Result<()> {
        if len > max {
            return Err(Error::TooLong {
                field: field.into(),
                len,
            });
        }
        Ok(())
    };
    match frame {
        Frame::Hello { node_name, .. } => check("node_name", node_name.len(), u16::MAX as usize),
        Frame::Ping | Frame::Pong | Frame::Ack { .. } => Ok(()),
        Frame::Nack { hint, .. } => check(
            "hint",
            hint.as_deref().map(str::len).unwrap_or_default(),
            u16::MAX as usize,
        ),
        Frame::Tell {
            from,
            target,
            payload,
            ..
        }
        | Frame::Ask {
            from,
            target,
            payload,
            ..
        } => {
            check("target", from.len(), config.max_target_len)?;
            check("target", target.len(), config.max_target_len)?;
            check("payload", payload.len(), config.max_payload_len)
        }
        Frame::Response {
            from,
            target,
            payload,
            ..
        } => {
            check("target", from.len(), config.max_target_len)?;
            check("target", target.len(), config.max_target_len)?;
            check("payload", payload.len(), config.max_payload_len)
        }
    }
}

fn write_blob16(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(&(bytes.len() as u16).to_be_bytes());
    out.extend_from_slice(bytes);
}

fn write_blob32(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
    out.extend_from_slice(bytes);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn target(text: &str) -> TargetId {
        TargetId::new(text.as_bytes().to_vec())
    }

    /// Every frame type: encode → `frame_len` agrees with the encoded
    /// length → decode yields the identical frame → re-encode is
    /// byte-identical (the grammar order must agree between the two
    /// halves — a mismatch desynchronizes the reader).
    #[test]
    fn round_trip_every_frame_type() {
        let boot = [7u8; 16];
        let frames = vec![
            Frame::Hello {
                node_name: "node-a".into(),
                boot_id: boot,
            },
            Frame::Ping,
            Frame::Pong,
            Frame::Ack { msg_id: 1 },
            Frame::Nack {
                msg_id: 2,
                reason: NackReason::NotOwner,
                hint: Some("node-b".into()),
            },
            Frame::Nack {
                msg_id: 3,
                reason: NackReason::NotAccepted,
                hint: None,
            },
            Frame::Tell {
                msg_id: 4,
                from: target("reply-src"),
                target: target("leaderboard:eu"),
                payload: b"payload-bytes".to_vec(),
            },
            Frame::Ask {
                msg_id: 5,
                from: target(""),
                target: target("ping0"),
                payload: Vec::new(),
            },
            Frame::Response {
                msg_id: 6,
                from: target("ping0"),
                target: target("reply-src"),
                status: ResponseStatus::Ok,
                payload: b"pong".to_vec(),
            },
            Frame::Response {
                msg_id: 7,
                from: target("t"),
                target: target("f"),
                status: ResponseStatus::Error,
                payload: b"diagnostic".to_vec(),
            },
        ];
        let config = Config::default();
        for frame in &frames {
            let mut wire = Vec::new();
            encode(frame, &mut wire);
            check_frame_caps(frame, &config).expect("caps fit defaults");
            assert_eq!(
                frame_len(&wire, &config).expect("well-formed"),
                Some(wire.len()),
                "frame_len disagrees for {frame:?}"
            );
            let decoded = decode(&wire).unwrap_or_else(|err| panic!("decode {frame:?}: {err}"));
            assert_eq!(&decoded, frame, "round trip changed {frame:?}");
            let mut again = Vec::new();
            encode(&decoded, &mut again);
            assert_eq!(again, wire, "re-encode differs for {frame:?}");
        }
    }

    /// `frame_len` reports `None` for every proper prefix and the exact
    /// length only once the last byte arrives (the transport's framing
    /// loop depends on this).
    #[test]
    fn frame_len_scans_incrementally() {
        let frame = Frame::Response {
            msg_id: 9,
            from: target("from-id"),
            target: target("target-id"),
            status: ResponseStatus::Ok,
            payload: (0u8..64).collect(),
        };
        let mut wire = Vec::new();
        encode(&frame, &mut wire);
        let config = Config::default();
        for prefix in 0..wire.len() {
            assert_eq!(
                frame_len(&wire[..prefix], &config).expect("prefix scans"),
                None,
                "prefix of {prefix} bytes declared complete"
            );
        }
        assert_eq!(frame_len(&wire, &config).unwrap(), Some(wire.len()));
    }

    #[test]
    fn header_rejections() {
        let mut wire = Vec::new();
        encode(&Frame::Ping, &mut wire);
        let config = Config::default();
        let mut bad_magic = wire.clone();
        bad_magic[0] ^= 0xff;
        assert!(decode(&bad_magic).is_err());
        assert!(frame_len(&bad_magic, &config).is_err());
        let mut bad_version = wire.clone();
        bad_version[4] = VERSION + 1;
        assert!(decode(&bad_version).is_err());
        assert!(frame_len(&bad_version, &config).is_err());
        let mut unknown_type = wire.clone();
        unknown_type[5] = 99;
        assert!(decode(&unknown_type).is_err());
        assert!(frame_len(&unknown_type, &config).is_err());
        // Trailing bytes after a complete frame: a length lie upstream.
        let mut trailing = wire.clone();
        trailing.extend_from_slice(&[0, 1, 2]);
        assert!(decode(&trailing).is_err());
        // Shorter than a header: undecodable, but not yet scannable.
        assert_eq!(frame_len(&wire[..HEADER_LEN - 1], &config).unwrap(), None);
        assert!(decode(&wire[..HEADER_LEN - 1]).is_err());
    }

    #[test]
    fn declared_lengths_beyond_caps_are_refused() {
        let config = Config {
            max_target_len: 8,
            max_payload_len: 16,
            ..Config::default()
        };
        let frame = Frame::Ask {
            msg_id: 1,
            from: target("a"),
            target: target("this target is longer than eight bytes"),
            payload: Vec::new(),
        };
        let mut wire = Vec::new();
        encode(&frame, &mut wire);
        assert!(matches!(
            frame_len(&wire, &config),
            Err(Error::TooLong { field, .. }) if field == "target"
        ));
        assert!(check_frame_caps(&frame, &config).is_err());

        let frame = Frame::Tell {
            msg_id: 2,
            from: target("a"),
            target: target("b"),
            payload: vec![0u8; 17],
        };
        let mut wire = Vec::new();
        encode(&frame, &mut wire);
        assert!(matches!(
            frame_len(&wire, &config),
            Err(Error::TooLong { field, .. }) if field == "payload"
        ));
        assert!(check_frame_caps(&frame, &config).is_err());
    }

    #[test]
    fn unknown_nack_reason_decodes_to_unknown_variant() {
        let mut wire = Vec::new();
        wire.extend_from_slice(&MAGIC.to_be_bytes());
        wire.push(VERSION);
        wire.push(TYPE_NACK);
        wire.extend_from_slice(&0u16.to_be_bytes());
        wire.extend_from_slice(&42u64.to_be_bytes());
        wire.push(200); // unrecognized reason code
        write_blob16(&mut wire, b"");
        match decode(&wire).unwrap() {
            Frame::Nack {
                msg_id,
                reason: NackReason::Unknown,
                hint,
            } => {
                assert_eq!(msg_id, 42);
                assert_eq!(hint, None);
            }
            other => panic!("expected Nack, got {other:?}"),
        }
    }
}
