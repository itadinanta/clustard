//! Pure placement: the rendezvous (HRW) owner of a target over the live
//! member set, and the content-hashed cluster view. Ported from rnkr-rs
//! `rnkr-cluster/src/view.rs` with one change: keys are **bytes**, not
//! strings (DESIGN § 4, `[verified-in-rnkr]`; R-PLC-3/4).
//!
//! Hashing is **xxHash64 with an explicit fixed seed** over
//! length-prefixed fields, never `std`'s `DefaultHasher` (whose algorithm
//! and key are unspecified). The seed and the field framing are pinned by
//! golden-vector tests (R-TST-1): changing either changes every owner
//! assignment and every view hash across the cluster, so a deliberate
//! change is a coordinated rollout event, not a silent one.

use std::hash::Hasher;

use twox_hash::XxHash64;

use crate::core::TargetId;
use crate::topology::Member;

/// Fixed xxHash64 seed for placement scores and view hashes ("CLST" in
/// ASCII; DESIGN § 4). Part of the wire-stable protocol: never change
/// without updating the golden vectors **and** a cluster-wide coordinated
/// rollout. clustard is its own protocol — the seed deliberately differs
/// from rnkr-rs's (`R-CMP-3`: one-time reshuffle at adoption).
const HASH_SEED: u64 = 0x43_4C_53_54;

/// One length-prefixed field into the hash stream, so field boundaries
/// cannot shift the digest (`[b"ab"]` and `[b"a", b"b"]` hash
/// differently). Framing: 8-byte LE length, then the bytes — rnkr-rs
/// framing, generalized from `&str` to bytes.
fn write_field(hasher: &mut XxHash64, field: &[u8]) {
    hasher.write(&(field.len() as u64).to_le_bytes());
    hasher.write(field);
}

/// HRW score of member `name` for `target`:
/// `xxh64(seed, field(name) ‖ target bytes)` — the target enters as raw
/// bytes (its framing is the app's business, § 3). The owner is the
/// `argmax` over the live members: deterministic on every node that sees
/// the same live set.
fn score(name: &str, target: &TargetId) -> u64 {
    let mut hasher = XxHash64::with_seed(HASH_SEED);
    write_field(&mut hasher, name.as_bytes());
    hasher.write(target.as_bytes());
    hasher.finish()
}

/// A snapshot of the live member set with its identity: the rows sorted
/// by `(node_id, boot_id, address)` hashed to one `u64`
/// ([`content_hash`](Self::content_hash)). Change detection is a hash
/// comparison; two nodes that see the same live set always compute the
/// same hash, regardless of row order or TTL expiry timing — there is no
/// stored generation (ADR-0001 D1 refinement, R-MEM-4).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterView {
    /// Live members, sorted by `(node_id, boot_id, address)`.
    members: Vec<Member>,
    hash: u64,
}

impl ClusterView {
    /// View over `members`: sorted, then content-hashed. Duplicate
    /// `node_id`s are not deduplicated (the table's primary key
    /// guarantees them away; the stub returns at most one row).
    pub fn new(mut members: Vec<Member>) -> Self {
        members.sort();
        let hash = Self::content_hash_of(&members);
        Self { members, hash }
    }

    fn content_hash_of(members: &[Member]) -> u64 {
        let mut hasher = XxHash64::with_seed(HASH_SEED);
        for member in members {
            write_field(&mut hasher, member.node_id.as_bytes());
            write_field(&mut hasher, member.boot_id.as_bytes());
            write_field(&mut hasher, member.address.as_bytes());
        }
        hasher.finish()
    }

    /// The live members, sorted.
    pub fn members(&self) -> &[Member] {
        &self.members
    }

    /// Identity of the member set: equal iff the sorted rows are equal.
    /// The only change signal the poll loop acts on (R-MEM-4).
    pub fn content_hash(&self) -> u64 {
        self.hash
    }

    /// Number of live members.
    pub fn len(&self) -> usize {
        self.members.len()
    }

    /// Whether the view is empty (no live member owns anything).
    pub fn is_empty(&self) -> bool {
        self.members.is_empty()
    }

    /// The HRW owner of `target`: the live member whose `score` is
    /// highest; ties break to the lexicographically smallest `node_id`
    /// (members are sorted and the comparison is strict, so the first
    /// maximum wins). `None` only for an empty view.
    ///
    /// **Subset property** (R-TST-5, basis of reply routing under churn):
    /// a target owned by X under view V stays owned by X under every
    /// subset view V′ ⊆ V containing X.
    pub fn owner(&self, target: &TargetId) -> Option<&Member> {
        let mut best: Option<(&Member, u64)> = None;
        for member in &self.members {
            let score = score(&member.node_id, target);
            if best.is_none_or(|(_, best)| score > best) {
                best = Some((member, score));
            }
        }
        best.map(|(member, _)| member)
    }
}
