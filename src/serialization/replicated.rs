//! Wire grammar of the replicated backend (DESIGN § 21): the reserved
//! gossip target ids, the byte primitives, and the shared encodings —
//! the lease row, the lease-set digest, and the state exchange — used
//! by both the foca codec (`topology::replicated::swim`) and the lease
//! replica (`topology::replicated::state`).
//!
//! Hand-rolled, big-endian, length-prefixed, exactly like the frame
//! codec (§ 6): no serde. The blob *write* primitives are shared with
//! [`codec`](super::codec) so every clustard wire structure frames
//! bytes the same way; the read side pairs them here.

use std::hash::Hasher;
use std::time::Duration;

use twox_hash::XxHash64;

use super::codec::write_blob16;
use crate::core::{Error, Result};

/// Prefix marking every clustard-internal gossip target id. The leading
/// NUL byte makes the prefix impossible for application targets to
/// collide with by accident, and the router dispatches it **before**
/// the ownership check and activation machinery (§ 21.5): gossip frames
/// must be served even by a node that has no view yet.
pub(crate) const RESERVED_PREFIX: &[u8] = b"\x00clustard:";

/// Reserved target carrying foca SWIM envelopes as `Tell` + `Ack`
/// (§ 21.5). foca's own [`Send`] port is driven synchronously; the
/// Ack's success/failure is what drives the engine's transmission
/// accounting.
pub(crate) const SWIM_TARGET: &[u8] = b"\x00clustard:swim";

/// Reserved target carrying the lease-set digest exchange as
/// `Ask` → `Answer` (§ 21.4): requester sends its digest hash, the
/// responder replies with its hash; equal hashes exchange nothing,
/// differing hashes carry the responder's **full table** (entries are
/// LWW-merged, so the direction costs nothing). Answer correlation is
/// connection-local in the gossip service — the fabric client's pending
/// table has no place for reserved targets.
pub(crate) const STATE_TARGET: &[u8] = b"\x00clustard:state";

/// Fixed xxHash64 seed for the lease-set digest ("CLSD" in ASCII).
/// Deliberately **distinct** from the placement seed (`VIEW_HASH_SEED`):
/// digest equality is not placement-related, and a hash collision
/// between the two domains must not create correlated failures
/// (§ 21.4).
pub(crate) const DIGEST_SEED: u64 = 0x43_4C_53_44;

// ——— byte primitives (framing shared with the frame codec) ———

pub(crate) fn write_u8(out: &mut Vec<u8>, v: u8) {
    out.push(v);
}

pub(crate) fn write_i64(out: &mut Vec<u8>, v: i64) {
    out.extend_from_slice(&v.to_be_bytes());
}

pub(crate) fn write_u64(out: &mut Vec<u8>, v: u64) {
    out.extend_from_slice(&v.to_be_bytes());
}

pub(crate) fn write_socket(out: &mut Vec<u8>, addr: &std::net::SocketAddr) {
    match addr {
        std::net::SocketAddr::V4(v4) => {
            out.push(4);
            out.extend_from_slice(&v4.ip().octets());
        }
        std::net::SocketAddr::V6(v6) => {
            out.push(6);
            out.extend_from_slice(&v6.ip().octets());
        }
    }
    out.extend_from_slice(&addr.port().to_be_bytes());
}

pub(crate) fn read_u8(buf: &mut &[u8]) -> Result<u8> {
    if buf.is_empty() {
        return Err(truncated());
    }
    let v = buf[0];
    *buf = &buf[1..];
    Ok(v)
}

pub(crate) fn read_i64(buf: &mut &[u8]) -> Result<i64> {
    let bytes = take(buf, 8)?;
    Ok(i64::from_be_bytes(bytes.try_into().expect("8 bytes")))
}

pub(crate) fn read_u64(buf: &mut &[u8]) -> Result<u64> {
    let bytes = take(buf, 8)?;
    Ok(u64::from_be_bytes(bytes.try_into().expect("8 bytes")))
}

pub(crate) fn read_blob16<'a>(buf: &mut &'a [u8]) -> Result<&'a [u8]> {
    if buf.len() < 2 {
        return Err(truncated());
    }
    let len = u16::from_be_bytes([buf[0], buf[1]]) as usize;
    *buf = &buf[2..];
    take(buf, len)
}

pub(crate) fn read_socket(buf: &mut &[u8]) -> Result<std::net::SocketAddr> {
    let kind = read_u8(buf)?;
    let ip = match kind {
        4 => std::net::IpAddr::from(<[u8; 4]>::try_from(take(buf, 4)?).expect("4 bytes")),
        6 => std::net::IpAddr::from(<[u8; 16]>::try_from(take(buf, 16)?).expect("16 bytes")),
        other => {
            return Err(Error::Store(format!(
                "gossip wire: unknown address family {other}"
            )));
        }
    };
    let port = u16::from_be_bytes(take(buf, 2)?.try_into().expect("2 bytes"));
    Ok(std::net::SocketAddr::new(ip, port))
}

/// Consume exactly `n` bytes from the front of `buf`.
fn take<'a>(buf: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
    if buf.len() < n {
        return Err(truncated());
    }
    let (head, tail) = buf.split_at(n);
    *buf = tail;
    Ok(head)
}

/// One malformed-structure error shape; gossip payloads are internal,
/// a truncation is always a bug or a hostile peer, never recoverable.
fn truncated() -> Error {
    Error::Store("gossip wire: truncated structure".into())
}

// ——— remaining-time encoding (tokio-clock TTLs over the wire) ———

/// Encode a remaining duration as milliseconds, saturating at
/// [`u32::MAX`] (~49 days — far beyond any clustard lease TTL).
pub(crate) fn write_millis(out: &mut Vec<u8>, d: Duration) {
    let ms = d.as_millis().min(u128::from(u32::MAX)) as u32;
    out.extend_from_slice(&ms.to_be_bytes());
}

/// Decode a [`write_millis`] value (the u32 grammar, matching the
/// writer — not the generic u64).
pub(crate) fn read_millis(buf: &mut &[u8]) -> Result<Duration> {
    let ms = u32::from_be_bytes(take(buf, 4)?.try_into().expect("4 bytes"));
    Ok(Duration::from_millis(u64::from(ms)))
}

// ——— lease row ———

/// The wire form of one lease-table row (§ 21.2): everything the merge
/// needs. Deadlines ride as **remaining time**, never absolute stamps:
/// clocks differ across nodes and the row's authority is "no later than
/// this long from the wire moment" (§ 21.1's clock degeneracy).
pub(crate) const HOLDER_NONE: u8 = 0;
pub(crate) const HOLDER_LIVE: u8 = 1;
/// Tombstone: released-but-remembered, keyed by the incarnation that
/// released it. Encoded as a reserved holder kind with an empty holder.
pub(crate) const HOLDER_TOMBSTONE: u8 = 2;

/// One lease row as it goes over the wire (and, with the deadline
/// resolved to a `tokio::time::Instant`, as the replica stores it —
/// [`state`](crate::topology::replicated) owns the live form).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WireLeaseRow {
    pub(crate) target: Vec<u8>,
    /// 0 = unheld, 1 = held, 2 = tombstone (§ 21.2).
    pub(crate) holder_kind: u8,
    /// Empty unless [`HOLDER_LIVE`].
    pub(crate) holder_name: Vec<u8>,
    /// Empty unless [`HOLDER_LIVE`].
    pub(crate) holder_boot: [u8; 16],
    /// Lease epoch: the only ordered token (§ 2.3).
    pub(crate) epoch: i64,
    /// Issuance sequence of this row's mutation at its issuing replica
    /// (monotonic per replica, stamped on every store op that
    /// broadcasts). Identifies one mutation of `(epoch, holder)`
    /// uniquely across gossip re-transmissions: wire payloads survive
    /// foca's broadcast cache, so a row re-delivered after it expired
    /// locally must not re-extend it — only a strictly greater `seq`
    /// (a genuine renew) does (§ 21.6 deviation note).
    pub(crate) seq: u64,
    /// Time remaining until expiry (or, for a tombstone, until GC).
    pub(crate) remaining: Duration,
    /// Empty unless [`HOLDER_TOMBSTONE`]: incarnation that released,
    /// giving the tombstone its position in the boot_id order.
    pub(crate) tomb_boot: [u8; 16],
}

pub(crate) fn write_lease_row(out: &mut Vec<u8>, row: &WireLeaseRow) {
    write_blob16(out, &row.target);
    write_u8(out, row.holder_kind);
    match row.holder_kind {
        HOLDER_LIVE => {
            write_blob16(out, &row.holder_name);
            out.extend_from_slice(&row.holder_boot);
        }
        HOLDER_TOMBSTONE => out.extend_from_slice(&row.tomb_boot),
        _ => {}
    }
    write_i64(out, row.epoch);
    write_u64(out, row.seq);
    write_millis(out, row.remaining);
}

pub(crate) fn read_lease_row(buf: &mut &[u8]) -> Result<WireLeaseRow> {
    let target = read_blob16(buf)?.to_vec();
    let holder_kind = read_u8(buf)?;
    let (holder_name, holder_boot, tomb_boot) = match holder_kind {
        HOLDER_NONE => (Vec::new(), [0u8; 16], [0u8; 16]),
        HOLDER_LIVE => {
            let name = read_blob16(buf)?.to_vec();
            let boot: [u8; 16] = take(buf, 16)?.try_into().expect("16 bytes");
            (name, boot, [0u8; 16])
        }
        HOLDER_TOMBSTONE => {
            let boot: [u8; 16] = take(buf, 16)?.try_into().expect("16 bytes");
            (Vec::new(), [0u8; 16], boot)
        }
        other => {
            return Err(Error::Store(format!(
                "gossip wire: unknown lease holder kind {other}"
            )));
        }
    };
    let epoch = read_i64(buf)?;
    let seq = read_u64(buf)?;
    let remaining = read_millis(buf)?;
    Ok(WireLeaseRow {
        target,
        holder_kind,
        holder_name,
        holder_boot,
        epoch,
        seq,
        remaining,
        tomb_boot,
    })
}

// ——— lease-set digest ———

/// Content hash of a lease table: sorted full-row grammars fed through
/// one `XxHash64` with [`DIGEST_SEED`], each length-prefixed with its
/// u64-LE byte length exactly like the view hash's field framing. Two
/// replicas with equal hashes need exchange nothing (R-LSE-8); the sort
/// makes the hash order-free, and hashing the **full row** (holder,
/// epoch, remaining, tombstone) means any divergence changes the
/// digest. Remaining time differs across nodes by transit delay, so
/// two replicas that agree on content but differ on milliseconds will
/// exchange tables — the LWW merge resolves that idempotently.
pub(crate) fn lease_digest(rows: &[WireLeaseRow]) -> u64 {
    let mut sorted: Vec<&WireLeaseRow> = rows.iter().collect();
    sorted.sort_unstable_by(|a, b| {
        a.target
            .cmp(&b.target)
            .then_with(|| a.epoch.cmp(&b.epoch))
            .then_with(|| a.holder_kind.cmp(&b.holder_kind))
    });
    let mut hasher = XxHash64::with_seed(DIGEST_SEED);
    for row in sorted {
        let mut row_bytes = Vec::with_capacity(row.target.len() + 40);
        write_lease_row(&mut row_bytes, row);
        hasher.write(&(row_bytes.len() as u64).to_le_bytes());
        hasher.write(&row_bytes);
    }
    hasher.finish()
}

// ——— state exchange (the `:state` ask payload and answer) ———

/// `hash ‖ count ‖ rows*`. A differing hash answers with the **full
/// table**; an equal hash (or a poll that needs nothing) answers with
/// the hash and zero rows.
pub(crate) fn write_state_exchange(out: &mut Vec<u8>, hash: u64, rows: &[WireLeaseRow]) {
    write_u64(out, hash);
    write_u64(out, rows.len() as u64);
    for row in rows {
        write_lease_row(out, row);
    }
}

pub(crate) fn read_state_exchange(buf: &mut &[u8]) -> Result<(u64, Vec<WireLeaseRow>)> {
    let hash = read_u64(buf)?;
    let count = read_u64(buf)?;
    // Trust but cap: the count is bounded by what the buffer could hold.
    if count as usize > buf.len() {
        return Err(Error::Store(format!(
            "gossip wire: state exchange claims {count} rows in {} bytes",
            buf.len()
        )));
    }
    let mut rows = Vec::new();
    while !buf.is_empty() {
        rows.push(read_lease_row(buf)?);
    }
    Ok((hash, rows))
}
