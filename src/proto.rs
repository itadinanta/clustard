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

#![allow(dead_code)] // scaffold: the codec and its types gain users with the Stage 2 transport.

use crate::{error::Result, target::TargetId};

/// Wire magic: `0x434C5354` ("CLST") — same value as the placement hash
/// seed but an independent literal (header check, not a hash input).
pub(crate) const MAGIC: u32 = 0x43_4C_53_54;

/// Protocol version emitted by this crate (R-TRN-4: every frame carries
/// it; unknown versions are rejected at the frame level, never
/// misinterpreted).
pub(crate) const VERSION: u8 = 1;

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
        todo!() // Stage 2: NotOwner | Busy.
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
    let _ = (frame, out);
    todo!() // Stage 2: hand-rolled big-endian writer, golden-tested.
}

/// Decode one frame from a complete buffer (the transport owns framing:
/// it reads `header` then the declared body length, never delivering
/// partial frames, R-TRN-5).
pub(crate) fn decode(buf: &[u8]) -> Result<Frame> {
    let _ = buf;
    // Stage 2: version mismatch → `NotAccepted`-drop (§ 6); unknown
    // msg_type → NotAccepted Nack, connection kept.
    todo!()
}
