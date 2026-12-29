# 2. Placement algorithm: stay with rendezvous (HRW); ring consistent hashing recorded for later evaluation

Date: 2026-12-29

## Status

Proposed (2026-12-29, owner: "HRW is plenty [for now]" — recorded **for
later evaluation**, no adoption decision taken). Placement stays
rendezvous/HRW (DESIGN § 4; inherited from parent ADR-0001 D2-c, which this
ADR does not re-litigate). This ADR proposes the ring alternative as a
future option, not an immediate change: advance it to evaluation when any of
these triggers fires —

1. **Scale**: the live member set grows into the hundreds and profiling
   shows the O(N)-per-owner scoring a measurable cost (placement runs per
   message in the send pre-flight, the receive ownership check, and the
   hosts/owned-set recomputation on every view change).
2. **Range structure**: a real requirement emerges for ring interval
   semantics (e.g. range queries over hash-adjacent target ids). Note both
   algorithms deliberately destroy *application-key* locality; this trigger
   needs an actual range-shaped feature, not a vague affinity wish.
3. **Interop**: an external ring-based system forces mapping compatibility.
4. **Capacity weighting**: heterogeneous-capacity placement arrives and
   HRW's multiplicity trick proves too coarse (see the virtual-identifier
   variant in US9571570B1 — weighting over HRW exists; evaluate that before
   switching algorithms).

## Context

clustard places each target by HRW: `owner = argmax_nodes
xxh64(seed CLST, len8(name) ‖ name ‖ target_bytes)`
(`src/mapping/view.rs`); seed and field framing are pinned by golden vectors
(R-TST-1, R-CMP-3) and the subset property by unit tests (R-TST-5).
Placement is a pure function of `(view, target)` (R-PLC-4), computed
independently by every node from its content-hashed membership rows;
send pre-flight, activation gating, lease gating and ephemeral allocation
(nonce search) all sit on it. Design posture is cluster scale — tens of
members, not DHT scale.

2026-12-29 owner request: record the ring alternative with pros/cons for
later evaluation. A real-values worked example (clustard's exact hash) was
computed 2026-12-28: 10 targets × {alpha, beta, gamma}, then delta joining —
2 of 10 targets moved, all `existing → delta`, subset property held with 0
violations; the 7/2/1 three-node load illustrates that HRW balance is
per-key probabilistic (ordinary variance at 10 keys). Demo:
`target/claude/workspace/20261228_235315_000/hrw_demo/`.

## Considered options

### a. Stay with rendezvous (HRW) — chosen

- **Pros** (2026-12-29 discussion unless marked):
  - Scores depend only on the `(node, target)` pair — no shared geometry;
    any node derives owners from its own view rows (R-PLC-4), byte-identical
    regardless of which other members the node has seen.
  - Balance needs no machinery: an orphaned target re-picks independently
    across the survivors, so a dead node's targets spread evenly (a
    no-vnode ring hands the whole arc to one neighbour).
  - The score ordering *is* a top-k preference list (runner-up = failover
    order); capacity weighting is node multiplicity (the 1996 paper).
  - The subset property (R-TST-5) directly underpins reply routing under
    churn and monotone ephemeral-allocation behavior.
  - Ephemeral allocation is a trivial nonce search against the argmax.
- **Cons** (2026-12-29 discussion unless marked):
  - O(N) hashes per owner lookup vs the ring's O(log V); irrelevant at tens
    of nodes (xxHash64 is nanoseconds), a real cost only at large N.
  - Small target counts *look* unbalanced (7/2/1 in the 10-key demo);
    balance is asymptotic-per-key, not a distribution guarantee. *(added at
    drafting: also visible in the demo)*

### b. Switch to ring consistent hashing (the proposed alternative)

Hash nodes and targets onto a circle; owner = first node at/after the
target's position (Karger et al., STOC '97; the vnode variant behind
Chord/CFS, Dynamo/Cassandra, Riak).

- **Pros** (2026-12-29 discussion unless marked):
  - O(log V) owner lookup once the ring is built — wins only if trigger 1
    fires and placement cost shows in profiles.
  - Same minimal-disruption churn guarantee as HRW: only keys in the
    joined/leaving node's arcs move (the "very similar properties" intuition
    is correct).
  - Long implementation lineage to borrow from. *(added at drafting; note it
    is lineage, not a fit — clustard's constraints are its own)*
- **Cons** (2026-12-29 discussion unless marked):
  - Balance requires virtual nodes with an empirically tuned count; even at
    ~100 vnodes/node, a failure's keys spread unevenly over survivors where
    HRW spreads them uniformly.
  - Introduces shared per-view geometry to build and keep consistent —
    more moving structure than "recompute argmax over the rows you have",
    and every geometry parameter (node-point hash, vnode count, vnode naming)
    becomes a new wire-stable protocol surface beside today's seed/framing.
  - The cutover is a one-time global reshuffle: every target's owner changes
    at once. Coordinated rollout per the § 16 / R-CMP-3 discipline; golden
    vectors (R-TST-1) replaced by ring-geometry vectors; ephemeral
    allocation re-derived against the ring; a double-acceptance window at
    cutover must be fenced by the lease epoch (leases are target-scoped, so
    the epoch lineage itself survives). *(added at drafting)*
  - Top-k/failover preference becomes a ring walk across vnodes rather than
    a clean score ranking; capacity weighting moves into vnode counts
    (reintroducing the tuning knob). *(preference-list point from the
    discussion; vnode-count weighting added at drafting)*

## Decision

No adoption decision (2026-12-29, owner: "HRW is plenty [for now]"): the
ring switch stays **Proposed**; placement keeps rendezvous (HRW) as the
status quo inherited from parent ADR-0001 D2-c. This record is the starting
point for the evaluation if any Status trigger fires.

## Consequences

If adopted: full placement cutover (see Consequences). Until then the
status quo is unchanged — no code, test, or wire change; golden vectors and
the pinned seed remain the placement contract.

If a future evaluation adopts the ring instead (recorded now for that day):
a user-visible placement change under the 0.x convention — MINOR bump plus
coordinated rollout (DESIGN § 16 posture); R-PLC-1..4 and R-TST-1/5
rewritten around ring geometry; ephemeral allocation and the send/receive
ownership checks re-derived; a migration story for the reshuffle required
(see Open questions).

## Open questions (resolve before any adoption)

- **Measure, don't guess**: at what N does O(N) owner scoring actually cost
  anything, given placement also runs on every view-change recompute?
- Vnode count per node for tolerable imbalance *and* failure-recovery
  distribution (empirical, target-mix dependent).
- Online cutover mechanics: dual-placement window vs stop-the-world, and the
  interaction with activation single-flight and lease fencing during the
  overlap.
- Ring hash space: reuse the xxh64 "CLST" framing for node/target points or
  a separate seed (any choice becomes part of the wire-stable surface).

## References

- `docs/DESIGN.md` § 4 (ClusterView and placement), § 16 (seed/framing as
  the adoption/reshuffle surface); REQUIREMENTS R-PLC-3/4, R-TST-1, R-TST-5,
  R-CMP-3; code `src/mapping/view.rs` (`HASH_SEED`, `score`, `owner`).
- Parent ADR `../../../rnkr-rs/docs/adr/0001-cluster-architecture.md`
  (D2-c chose HRW there); clustard ADR-0001 (same discipline: strict path
  stays, alternatives recorded).
- Thaler & Ravishankar, *A Name-Based Mapping Scheme for Rendezvous*, Univ.
  of Michigan TR CSE-TR-316-96 (1996); *Using Name-Based Mappings to
  Increase Hit Rates*, IEEE/ACM ToN 6(1), Feb 1998 (HRW; adopted by PIMv2
  and CBTv2; weighting by scaling/multiplicity).
- Karger, Lehman, Leighton, Panigrahy, Levine, Lewin, *Consistent Hashing
  and Random Trees*, STOC '97, pp. 654–663 (the ring).
- Weighting over HRW via virtual identifiers: US9571570B1 (Juniper/HPE,
  priority 2014-09-24) — relevant to trigger 4.
- Real-values demo: `target/claude/workspace/20261228_235315_000/hrw_demo/`.
