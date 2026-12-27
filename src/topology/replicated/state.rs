//! The **lease replica**: every node keeps a full copy of the target
//! lease table, mutated locally under the placement gate and converged
//! by LWW merge over gossip (§ 21.2/§ 21.4, DESIGN § 21).
//!
//! Expiry math is the **tokio clock** (like [`MemoryStore`], which this
//! mirrors statement-for-statement where the replicated semantics allow
//! it): absent → epoch 1; a release expires the row and leaves a
//! **tombstone** keyed by the releasing incarnation so a stale gossip
//! copy of the live row can never resurrect it (the memory store needs
//! no tombstones — its expiry is shared and authoritative; a replica's
//! is not). Two recorded deviations from the store semantics, both
//! forced by the tombstone: the epoch bumps whenever the re-acquirer is
//! **not the live holder of its own row** (after a release the epoch
//! advances even for the same boot id — a same-epoch re-grant would
//! lose every merge against its own tombstone, § 21.6 deviation note),
//! and tombstones **GC to an epoch-only row** (`Gone`) instead of being
//! deleted — the epoch floor is what lineage needs to survive (§ 21.3).
//!
//! LWW means last-write-wins **over the ordered tokens, not wall
//! time**: epoch first; within an epoch, state priority (tombstone >
//! live), then holder deadline. Two concurrent grants of the same epoch
//! (split views) diverge only in holder identity and resolve
//! deterministically to the greater boot id, with a warning — the
//! accepted § 21.1 double-grant window.

use std::{collections::HashMap, time::Duration};

use tokio::time::Instant;

use crate::{
    core::{NodeIdentity, TargetId},
    mapping::Epoch,
    serialization::replicated::{
        HOLDER_LIVE, HOLDER_NONE, HOLDER_TOMBSTONE, WireLeaseRow, lease_digest, read_lease_row,
    },
};

/// One replica row. `epoch` is kept even for expired and gone rows —
/// the epoch lineage is monotonic per target (parent ADR-0001 D4), so
/// the row outlives every lease it has hosted.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Row {
    /// The epoch this lineage is at (never decremented, never deleted).
    epoch: Epoch,
    /// The issuance sequence carried by the row's current state (see
    /// [`WireLeaseRow::seq`]): stamped by every local store op, carried
    /// by every wire row, compared by the same-holder merge rule.
    seq: u64,
    /// Current state.
    kind: RowKind,
    /// Live deadline (for `Held`) or tombstone GC deadline (for
    /// `Released`); meaningless for `Gone`.
    deadline: Instant,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum RowKind {
    /// Held by this incarnation. `deadline > now` ⇒ effective lease.
    Held { name: Vec<u8>, boot: [u8; 16] },
    /// Released by this incarnation (tombstone). Blocks same-epoch live
    /// copies; a newer epoch overwrites it regardless. GCs to `Gone`
    /// after its TTL.
    Released { boot: [u8; 16] },
    /// Tombstone past its GC deadline: the holder info is forgotten, the
    /// **epoch floor stays** — rows are never deleted, so the lineage is
    /// memory-of-any-survivor (§ 21.1) as long as one replica holds it.
    Gone,
}

/// The full-table lease replica. All operations are synchronous pure
/// computation over the tokio clock — callers hold a std mutex across
/// them (never an await inside the lock), which is what lets the foca
/// broadcast handler (a sync callback) merge directly.
#[derive(Default, Debug)]
pub(crate) struct LeaseReplica {
    rows: HashMap<Vec<u8>, Row>,
    /// Per-replica issuance counter (see [`WireLeaseRow::seq`]): one
    /// tick per broadcast-carrying mutation. Process-local like the
    /// boot id — a restart mints a new incarnation, so a fresh counter
    /// never collides with its own past.
    next_seq: u64,
}

impl LeaseReplica {
    /// Stamp one issuance sequence.
    fn stamp(&mut self) -> u64 {
        self.next_seq += 1;
        self.next_seq
    }

    /// Local acquire, mirroring `lease_try_acquire` (memory store):
    /// absent → epoch 1; a live foreign incarnation matches nothing.
    /// Epoch bump rule: keep the epoch only when re-acquiring **one's
    /// own** (name+boot pair) row — expired or live; anything else
    /// (foreign expired row, tombstone, `Gone` floor) bumps. The store
    /// keeps the epoch when the same incarnation re-acquires after its
    /// own plain release; a replica cannot, because the same-epoch
    /// grant would lose every merge against that release's tombstone
    /// (recorded deviation, DESIGN § 21.6). Placement gating happened
    /// at the store boundary; this is the CAS itself. Returns the epoch
    /// with the broadcast-ready wire row.
    pub(crate) fn try_acquire(
        &mut self,
        target: &[u8],
        me: &NodeIdentity,
        ttl: Duration,
        now: Instant,
    ) -> Option<(Epoch, WireLeaseRow)> {
        let name = me.node_id().as_bytes().to_vec();
        let boot: [u8; 16] = *me.boot_id().as_bytes();
        // Stamped up front: the row borrow below lives across the
        // mutation, and a skipped stamp (foreign-live refusal) is just
        // a gap in the issuance sequence — it never revives or stalls.
        let seq = self.stamp();
        match self.rows.get_mut(target) {
            Some(row) => {
                let foreign_live = matches!(&row.kind, RowKind::Held { name: h, boot: b } if (*b != boot || *h != name) && row.deadline > now);
                if foreign_live {
                    return None;
                }
                let own_row = matches!(&row.kind, RowKind::Held { name: h, boot: b } if *b == boot && *h == name);
                if !own_row {
                    row.epoch += 1;
                }
                row.kind = RowKind::Held { name, boot };
                row.deadline = now + ttl;
                row.seq = seq;
                Some((row.epoch, wire_of(target, row, now)))
            }
            None => {
                let row = Row {
                    epoch: 1,
                    seq,
                    kind: RowKind::Held { name, boot },
                    deadline: now + ttl,
                };
                let wire = wire_of(target, &row, now);
                self.rows.insert(target.to_vec(), row);
                Some((1, wire))
            }
        }
    }

    /// Local batch renew, mirroring `lease_renew`: holder-pair match,
    /// **no expiry guard** (an expired-but-not-stolen row revives
    /// without an epoch bump); returns the held subset in caller order.
    pub(crate) fn renew(
        &mut self,
        me: &NodeIdentity,
        targets: &[TargetId],
        ttl: Duration,
        now: Instant,
    ) -> (Vec<TargetId>, Vec<WireLeaseRow>) {
        let name = me.node_id().as_bytes();
        let boot: [u8; 16] = *me.boot_id().as_bytes();
        let mut held = Vec::new();
        let mut rows = Vec::new();
        for target in targets {
            let key = target.as_bytes();
            // Stamped per candidate; only rows that actually renew
            // broadcast it — gaps are harmless (see `try_acquire`).
            let seq = self.stamp();
            if let Some(row) = self.rows.get_mut(key)
                && let RowKind::Held {
                    name: holder,
                    boot: hboot,
                } = &row.kind
                && holder.as_slice() == name
                && *hboot == boot
            {
                row.deadline = now + ttl;
                row.seq = seq;
                held.push(target.clone());
                rows.push(wire_of(key, row, now));
            }
        }
        (held, rows)
    }

    /// Local release, mirroring `lease_release` (expire, keep the row)
    /// **plus the tombstone**: the released incarnation is remembered
    /// so a stale gossip copy of the live row — same epoch, same holder
    /// — loses the merge instead of silently re-activating the lease.
    /// `tomb_ttl` (the store passes the SWIM suspicion window) bounds
    /// how long the holder info is kept before the row degrades to an
    /// epoch-only floor; gossip transit is assumed far shorter (the
    /// § 21 convergence assumption).
    pub(crate) fn release(
        &mut self,
        target: &[u8],
        me: &NodeIdentity,
        tomb_ttl: Duration,
        now: Instant,
    ) -> Option<WireLeaseRow> {
        let name = me.node_id().as_bytes();
        let boot: [u8; 16] = *me.boot_id().as_bytes();
        let seq = self.stamp();
        let row = self.rows.get_mut(target)?;
        if !matches!(&row.kind, RowKind::Held { name: h, boot: b } if h.as_slice() == name && *b == boot)
        {
            return None;
        }
        row.kind = RowKind::Released { boot };
        row.deadline = now + tomb_ttl;
        row.seq = seq;
        Some(wire_of(target, row, now))
    }

    /// Release every row held by `me` (graceful shutdown sweep); each
    /// becomes a tombstone, same semantics as [`release`](Self::release).
    pub(crate) fn release_all(
        &mut self,
        me: &NodeIdentity,
        tomb_ttl: Duration,
        now: Instant,
    ) -> Vec<WireLeaseRow> {
        let name = me.node_id().as_bytes();
        let boot: [u8; 16] = *me.boot_id().as_bytes();
        // Two passes: the held set first (the iteration borrow must
        // end before per-row stamping).
        let mine: Vec<Vec<u8>> = self
            .rows
            .iter()
            .filter(|(_, row)| {
                matches!(&row.kind, RowKind::Held { name: h, boot: b } if h.as_slice() == name && *b == boot)
            })
            .map(|(target, _)| target.clone())
            .collect();
        let mut released = Vec::with_capacity(mine.len());
        for target in mine {
            let seq = self.stamp();
            let row = self.rows.get_mut(&target).expect("row present");
            row.kind = RowKind::Released { boot };
            row.deadline = now + tomb_ttl;
            row.seq = seq;
            released.push(wire_of(&target, row, now));
        }
        released
    }

    /// The LWW merge of one received row. Returns `true` when the
    /// replica changed — the foca broadcast handler re-disseminates
    /// exactly when the answer is yes (R-LSE-8's convergence rule).
    ///
    /// Order of authority: **epoch** (higher wins); equal epoch:
    /// tombstone beats live (a release is terminal within its epoch),
    /// live beats nothing; live vs live with the same holder the
    /// **strictly newer issuance sequence** wins (a renew) — stale
    /// re-transmissions of the same issued state (equal seq) never
    /// re-extend, which is what keeps an expired lease from being
    /// resurrected by foca's broadcast cache (§ 21.6 deviation note);
    /// live vs live with **different** holders at the same epoch is the
    /// split-view double-grant — resolved to the greater boot id with a
    /// warning (§ 21.1, accepted).
    pub(crate) fn merge(&mut self, incoming: &WireLeaseRow, now: Instant) -> bool {
        // Decide against a shared borrow, then apply under a fresh
        // mutable one — the arms read `current` while deciding.
        enum Action {
            Replace,
            Extend,
            Keep,
        }
        let action = {
            let Some(current) = self.rows.get(&incoming.target) else {
                if incoming.holder_kind != HOLDER_NONE {
                    self.rows
                        .insert(incoming.target.clone(), from_wire(incoming, now));
                    return true;
                }
                return false;
            };
            if incoming.epoch > current.epoch {
                Action::Replace
            } else if incoming.epoch < current.epoch {
                Action::Keep
            } else {
                // Equal epoch.
                match (&current.kind, incoming.holder_kind) {
                    // A live row met by a tombstone (or GC'd floor):
                    // a release is terminal at its epoch, and the bump
                    // rule means any legitimate re-grant arrives at a
                    // strictly higher epoch.
                    (RowKind::Held { .. }, HOLDER_TOMBSTONE | HOLDER_NONE) => Action::Replace,
                    (RowKind::Released { .. } | RowKind::Gone, _) => Action::Keep,
                    (RowKind::Held { name, boot }, HOLDER_LIVE) => {
                        let same_holder = name.as_slice() == incoming.holder_name.as_slice()
                            && *boot == incoming.holder_boot;
                        if same_holder {
                            if incoming.seq > current.seq {
                                Action::Extend
                            } else {
                                Action::Keep
                            }
                        } else {
                            // Split-view double grant: deterministic tie-break.
                            let incoming_wins = incoming.holder_boot > *boot;
                            tracing::warn!(
                                target = %String::from_utf8_lossy(&incoming.target),
                                "lease replica: concurrent grant at epoch {} (holders {}@{} vs {}@{}), keeping {}",
                                incoming.epoch,
                                String::from_utf8_lossy(&incoming.holder_name),
                                uuid::Uuid::from_bytes(incoming.holder_boot),
                                String::from_utf8_lossy(name),
                                uuid::Uuid::from_bytes(*boot),
                                if incoming_wins { "incoming" } else { "current" },
                            );
                            if incoming_wins {
                                Action::Replace
                            } else {
                                Action::Keep
                            }
                        }
                    }
                    _ => Action::Keep,
                }
            }
        };
        match action {
            Action::Keep => false,
            Action::Replace => {
                *self.rows.get_mut(&incoming.target).expect("row present") =
                    from_wire(incoming, now);
                true
            }
            Action::Extend => {
                let row = self.rows.get_mut(&incoming.target).expect("row present");
                row.deadline = now + incoming.remaining;
                row.seq = incoming.seq;
                true
            }
        }
    }

    /// Every row as wire rows (deadlines as remaining time, floored at
    /// zero) — the `:state` digest input and the differing-hash answer.
    /// Doubles as the tombstone GC pass: a `Released` row whose GC
    /// deadline passed degrades to `Gone` (epoch floor kept, holder
    /// forgotten) before it is serialized into the digest.
    pub(crate) fn snapshot(&mut self, now: Instant) -> Vec<WireLeaseRow> {
        for row in self.rows.values_mut() {
            if matches!(row.kind, RowKind::Released { .. }) && row.deadline <= now {
                row.kind = RowKind::Gone;
            }
        }
        self.rows
            .iter()
            .map(|(target, row)| wire_of(target, row, now))
            .collect()
    }

    /// Content hash over [`snapshot`](Self::snapshot) (R-LSE-8).
    pub(crate) fn digest(&mut self, now: Instant) -> (u64, Vec<WireLeaseRow>) {
        let rows = self.snapshot(now);
        let hash = lease_digest(&rows);
        (hash, rows)
    }
}

/// Resolve a row's remaining time and encode it.
fn wire_of(target: &[u8], row: &Row, now: Instant) -> WireLeaseRow {
    let remaining = row.deadline.saturating_duration_since(now);
    let (holder_kind, holder_name, holder_boot, tomb_boot) = match &row.kind {
        RowKind::Held { name, boot } => (HOLDER_LIVE, name.clone(), *boot, [0u8; 16]),
        RowKind::Released { boot } => (HOLDER_TOMBSTONE, Vec::new(), [0u8; 16], *boot),
        RowKind::Gone => (HOLDER_NONE, Vec::new(), [0u8; 16], [0u8; 16]),
    };
    WireLeaseRow {
        target: target.to_vec(),
        holder_kind,
        holder_name,
        holder_boot,
        epoch: row.epoch,
        seq: row.seq,
        remaining,
        tomb_boot,
    }
}

/// Materialize a wire row against the local clock. A tombstone that
/// arrives with zero remaining is already GC'd — stored as `Gone` (the
/// boot info has expired its purpose, the epoch floor has not).
fn from_wire(row: &WireLeaseRow, now: Instant) -> Row {
    let kind = match row.holder_kind {
        HOLDER_LIVE => RowKind::Held {
            name: row.holder_name.clone(),
            boot: row.holder_boot,
        },
        HOLDER_TOMBSTONE if row.remaining > Duration::ZERO => RowKind::Released {
            boot: row.tomb_boot,
        },
        _ => RowKind::Gone,
    };
    Row {
        epoch: row.epoch,
        seq: row.seq,
        kind,
        deadline: now + row.remaining,
    }
}

/// Decode a broadcast payload into a wire row (the `:state` answer and
/// the foca broadcast tail share this grammar).
pub(crate) fn decode_row(bytes: &[u8]) -> crate::core::Result<WireLeaseRow> {
    let mut cur = bytes;
    read_lease_row(&mut cur)
}
