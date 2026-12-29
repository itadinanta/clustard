# G1 / Stage 4 — wire `Ownership::Exclusive` (clustard-side breakdown)

Prepared 2026-12-29. Source plan: `../../rnkr-rs/docs/plans/2026-12-28-clustard-g1-exclusive-lease-gate-plan.md`
(parent G1 plan; its § 1–5 are the requirement, this file is the execution
breakdown **inside clustard**). Design rationale is not repeated here — read
the source plan plus `docs/DESIGN.md` § 9.1 / § 10 / § 11 and
`docs/REQUIREMENTS.md` R-LSE-*.

Scope: the exclusive-lease gate, poll-loop renewal, loss halt, move-out +
panic release, epoch stamping, tests, docs, gates, 0.6.0.
Out of scope: G2 (Postgres store TLS), the rnkr-rs flip (source plan § 6 —
a separate session after 0.6.0 publishes), any public API change
(migration-plan D5: no API reshaping).

## 1. Execution base

- Repo HEAD `4a51680` (0.5.2), clean tree. The source plan cites **v0.5.1
  (`aec996a`)** as base; the three commits since (docs tidy, a
  placement-algorithm ADR, topology INFO node-count logging) touch none of
  the lease-gate paths, but they shift line anchors — re-located below.
- All mechanics the plan depends on are verified present at this HEAD:
  `LeaseStore` CAS trait (`mapping/lease.rs`), `Config.ownership` +
  `lease_ttl`/`lease_renew` validation (`core/config.rs`), receive-path
  ownership check before dispatch (`transport/connection.rs:77`),
  `NotAccepted` non-retryable + `Nack(Busy)` retryable (`api/client.rs`
  header), `release_all` on shutdown (`api/node.rs:307`), panic
  halt-unload (`registry.rs` `spawn_mailbox`), the three Stage-4 stubs
  (`registry.rs` dispatch + `apply_view`, `node.rs` `spawn_poll_loop`).

### Corrections to the source plan (verified 2026-12-29)

1. **`Busy` Nack mapping already exists.** Source § 3.2 says "add `Busy`
   to the reason mapping so the transport Nacks `Busy`" —
   `transport/connection.rs:245` (`nack_reason`) already maps
   `Error::Busy → NackReason::Busy`, and the client already treats
   `Nack(Busy)` as retryable. Task reduced to *verify, no code*.
2. **Source § 4 test 6 (move-out via peer stop) is impossible under HRW.**
   The subset property means removing members never takes ownership away
   from the current owner (owner = argmax over live members; drop a loser,
   the winner still wins). A target moves off a node only when the view
   **grows** (a new member outscores it) or a peer's boot id rehashes.
   Test redesigned: grow-view move-out (see T6).
3. **Source § 4 case 2 (store policy) is already covered.**
   `tests/memory_store.rs` has: same-incarnation re-acquire + live-foreign
   refusal (`acquire_cas_holds_epoch_for_self_and_refuses_live_foreigners`),
   epoch bump on steal (`expiry_steal_bumps_the_epoch`), expired
   re-acquire keeps lineage
   (`expired_lease_reacquired_by_its_incarnation_keeps_the_epoch`),
   renew revives expired-unstolen (`renew_revives_an_expired_but_unstolen_lease`).
   T2 reduced to *confirm, extend only if a case is found missing*.
4. Anchor shifts at this HEAD: `api/client.rs` `epoch: None` at 379 (was
   376); `transport/connection.rs` sites at 135/173 (were 132/170);
   `node.rs` `registry.apply_view` call at 436 (was 433).
5. Gates: clustard is a single crate, not a workspace — the repo gate is
   `cargo clippy --all-targets` (AGENTS.md), not `--workspace`.

## 2. Work breakdown

Phases run in order; every task ends with `cargo test` + `cargo clippy
--all-targets` + `cargo fmt --check` green (existing suite must not change
behavior until its turn). Phases A/B are one reviewable unit; tasks list
their own verification.

### Phase A — registry (gate core, inert until B1)

**A1 — epoch in the live entry + registry lease handle.**
- `routing/registry.rs`: `Mailbox` gains `epoch: Option<Epoch>`
  (source § 3.1); `Registry` gains `leases: Option<Arc<dyn LeaseStore>>`;
  `Registry::new` gains the parameter (pass `None` at the single call site
  in `api/node.rs` for now — B1 makes it conditional).
- Add `held_targets(&self) -> Vec<TargetId>` — live ∧ `Some(epoch)`
  snapshot under the `live` lock, renewal enumerates this.
- Stamp in `dispatch` before `tx.try_send`: `envelope.ctx.epoch =
  mailbox.epoch` (source § 3.3; covers fresh + live paths, local bypass +
  wire, since both enter through `dispatch`). Sender-side construction in
  `api/client.rs:379` and receive-side initial construction in
  `transport/connection.rs:135,173` stay `None` — refresh their Stage-4
  comments to "epoch stamped by `Registry::dispatch`".
- Verification: `cargo test` — every existing suite green unchanged
  (`Mailbox.epoch` is always `None` so nothing else can observe it).

**A2 — the gate in `dispatch`.** Source § 3.2.
- In the activation arm, after the `max_live_targets` / permit checks and
  **before** `factory.activate`, under `if let Some(leases)`:
  `leases.try_acquire(&target, &self.me, self.config.lease_ttl).await`:
  - `Some(epoch)` → activate → `Mailbox { epoch: Some(epoch), .. }`;
  - `None` → `Err(Error::NotAccepted)` (non-retryable, same posture as a
    factory refusal; wire `Nack(NotAccepted)` already correct);
  - store `Err` → `Err(Error::Busy)` (retryable — a store outage is not an
    ownership answer). **No transport change** (correction 1).
- Runs inside the existing coarse `live`-lock single-flight — accepted:
  it widens an already-serialized critical section by one store RTT
  (per-target flights are the recorded refinement).
- Store-Err mid-activation must not poison anything: no mailbox is
  inserted, no side effect to unwind.
- **D-b (decision, § 4):** skip the gate when `self.is_ephemeral(&target)`
  so the library itself enforces R-PLC-10 (ephemeral ids never touch the
  lease table) regardless of what the factory accepts; such a mailbox
  keeps `epoch: None`.
- Verification: `cargo test` green (with `leases = None` everywhere the
  gate is still inert); unit tests T1 (needs B1 only for the wiring
  assertion, the gate logic itself is directly dispatchable in-crate).

**A3 — `halt` releases the lease.** Source § 3.7.
- `halt(&target)`: after removing the entry, under `if let Some(leases)`:
  `leases.release(&target, &self.me).await`; release `Err` →
  `tracing::warn!`, the unload already happened.
- This single site covers all three loss paths:
  - panic (`spawn_mailbox` → `halt`) — the § 10 clarification the source
    plan records: halt-on-panic also releases, so takeover needs no TTL wait;
  - lease loss (§ B2) — release matches nothing (row holds the thief's
    `(name, boot_id)` pair), a provable no-op per the store's holder guard;
  - move-out (§ A4) — **do not** also release at the call site (source
    § 3.6 lists `release` + `halt`; folding it into `halt` avoids the
    double call. **D-a, § 4**).
- `shutdown()` keeps draining directly (no per-target release) —
  `release_all` in `ClusterNode::shutdown` already covers it.
- Verification: `cargo test` green (panic path unchanged under `None`).

**A4 — move-out release + unload in `Registry::apply_view`.** Source § 3.6.
- Under `if let Some(leases)`: scan **live** entries; targets the new view
  no longer places here → `halt(t)` (releases via A3) + INFO log naming
  target and new owner. Release failure warns inside `halt`; the unload
  stands (a node that no longer owns must not serve even if the release
  RPC failed — the store TTL cleans up).
- Ephemeral scan stays as-is; live scan is additive, after the ephemeral
  scan, still before the view swap (`node.rs:436` call order preserved —
  handlers racing on the old view cannot re-register).
- Verification: `cargo test` green (inert under `None`).

### Phase B — node wiring (activates the policy)

**B1 — conditional store handle at start.** Source § 3.4.
- `api/node.rs` `ClusterNodeBuilder::start`: pass
  `Some(Arc::clone(&leases))` to `Registry::new` iff
  `config.ownership == Ownership::Exclusive`, else `None`. The `Option`
  encodes the invariant — gate, renewal, move-out and panic release are
  all inert under `View`; `ClusterNode`'s own `leases` field (shutdown
  `release_all`) stays unconditional.
- Verification: `cargo test` — existing suites pin `View` behavior
  unchanged (default config ⇒ `None` ⇒ byte-identical behavior).

**B2 — poll-loop renewal.** Source § 3.5.
- `spawn_poll_loop` gains the `leases` clone (`Option`; `Some` only under
  `Exclusive`). Dedicated `tokio::time::interval(config.lease_renew)`
  with `MissedTickBehavior::Skip` as a third `select!` arm — its own
  cadence, decoupled from the poll ticker; fully inert under `View` (no
  armed timer, no extra wakeups).
- Per due tick: `held = registry.held_targets().await` (empty → skip);
  `leases.renew(&me, &held, config.lease_ttl)`.
  `lost = held \ returned` → per target `tracing::warn!` +
  `registry.halt(t)`. Renew `Err` → warn and keep serving (transient
  store flakiness must not halt live boards; the steal itself happens
  store-side once the TTL lapses).
- Snapshot-vs-halt races are benign (target halts between snapshot and
  renew ⇒ renew either still returns it — harmless, next round omits it —
  or reports it lost ⇒ second `halt` is a no-op). Note it in the code.
- Idle boards are renewed too — this is precisely the lapse the rnkr D6
  stand-in accepts; comment it.
- Verification: `cargo test` + the new tests T4/T5 (Phase C).

### Phase C — tests

T1/T2 first (they pin the store contract the gate leans on), then the
fabric cases. New always-running suites stay always-running; the live-PG
case rides the existing `CLUSTARD_POSTGRES_TEST=1` gate. Clock convention:
in-crate unit tests on `#[tokio::test(start_paused = true)]`
(`MemoryStore` runs on the tokio clock — deterministic TTLs); fabric
suites follow their existing real-clock style with generous budgets
(`tests/common/mod.rs::test_config`, poll 200 ms).

**T1 — gate unit, in-crate** (`src/routing/registry.rs` `#[cfg(test)]`,
gated `feature = "test-util"`): two `Registry`s sharing one `MemoryStore`,
`Exclusive` (pass `Some(leases)` straight to `Registry::new`), direct
`dispatch` calls (bypasses transport — ownership check isn't the subject):
- same target to both → first `Ok`, second `Err(NotAccepted)`;
- counting factory: zero activations for the loser;
- handler sees `ctx.epoch == Some(1)` (fresh table ⇒ epoch 1);
- re-dispatch to the winner stays `Some(1)` (live path stamps from the
  mailbox, never re-acquires);
- `View` variant (`leases = None`): both dispatch `Ok` (dual activation
  is View's accepted posture), `ctx.epoch == None`, and a fresh
  third-identity `try_acquire` returns `Some(1)` (no gate ever wrote a
  row — a live row would answer `None`).

**T2 — store policy coverage** (`tests/memory_store.rs`): confirm the four
gate-dependency cases exist (they do — correction 3); extend only if
implementation finds a gap.

**T3 — split-view exclusion** (`tests/fabric_memory.rs` + helper in
`tests/common/mod.rs`): `SplitStore { membership: per-partition
MemoryStore, leases: shared MemoryStore }` implementing both traits
(`build_node`'s `S: MembershipStore + LeaseStore` bound accepts it). Two
nodes, each sees only itself ⇒ both place T locally. Send ask to A first
(acquires epoch 1, activates, answers), then to B ⇒ gate `None` ⇒
`Err(NotAccepted)` (non-retryable — surfaces straight to the caller,
client.rs), B's factory never activated T. This is the plan's headline
"winner writes, loser `NotAccepted`" case.

**T4 — idle renewal** (`tests/fabric_memory.rs`): `Exclusive`,
`lease_ttl` ≈ 600 ms, `lease_renew` ≈ 200 ms (validate: renew ≤ ttl). One
message activates T on its owner, go idle > 2×TTL, assert the lease is
still the owner's (fresh-incarnation `try_acquire` on the shared store →
`None`; the probe runs last so its destructive acquire is harmless) and T
still serves without re-activation.

**T5 — loss halt** (**implemented as the paused-clock unit test**,
`registry.rs::renew_loss_halts_and_the_next_grant_bumps`): the
fabric variant drafted here (steal the lease from the test process via
`try_acquire` while the victim renews) is **impossible by store
semantics** — `renew` is holder-matched and a live renewer keeps its
row, so a foreign `try_acquire` can only succeed after expiry, and a
running poll loop never lets its own row expire. The unit test owns the
renewal timing (renewals only run when the test calls `renew_held()`),
so it realizes the loss path exactly: renew inside the TTL keeps the
mailbox ⇒ expiry + thief `try_acquire` between renew rounds (epoch 2) ⇒
next `renew_held` returns the row missing ⇒ halt (mailbox dropped) ⇒
subsequent asks `NotAccepted` while the thief holds ⇒ after the thief's
own expiry the re-grant bumps to epoch 3.

**T6 — move-out release** (`tests/fabric_memory.rs`, **redesigned** per
correction 2): start A alone on the shared store; activate T on A
(A is sole member ⇒ owns everything); pick T from candidates such that
with A+B both live, `view.owner(T) == B` (probe a started B's
`ClusterView::owner` over candidate names at setup — `ClusterView::new`
and `owner` are public). Start B ⇒ both views grow ⇒ A's `apply_view`
releases + unloads. Assert a fresh-incarnation `try_acquire` succeeds
**immediately** (row expired by the release, epoch bumped) with
`lease_ttl` set far longer than the test — the no-TTL-wait property is the
point. Optionally assert B now serves T.

**T7 — epoch stamping** (`tests/local_bypass.rs`, StubStore single node,
plus a `fabric_memory.rs` variant if the two-node wire case needs its own
pin): a factory that records `ctx.epoch` per exchange.
- `Exclusive` (`StubStore` epoch-1 grants): every recorded epoch
  `Some(≥ 1)` — with `local_bypass: true` **and** `false` (self-addressed
  traffic rides the wire path; both stamp in `dispatch`);
- `View`: all `None` (guards A1's stamp against leaking).

**T8 — live PG** (`tests/fabric_postgres.rs`): T3 with the lease side
being the real `PostgresStore` (`SplitStore { membership: partitioned
MemoryStore, leases: PostgresStore }`) and T4 against live PG with
second-scale TTLs and generous budgets (existing live-suite timing
convention). Env-gated as today.

### Phase D — docs

**D1 — `docs/DESIGN.md` § 10:** drop the `[proposed]` policy marker;
describe the wired policy as verified (gate posture incl. `Busy` on store
error; renewal on its own ticker; loss halt; panic release; move-out
release + unload; buffered-envelope caveat — a halted target still drains
what it buffered, running with the entry's possibly-stale epoch, app-side
fence is the backstop; the replicated advisory caveat cross-referencing
§ 21.4/R-LSE-7 unchanged; the ephemeral skip per D-b). Mark `[verified
2026-12-29]` with the test names.
**D2 — `docs/DESIGN.md` header deviations list (lines 46–48):** remove the
"§ 10 lease acquire/renew is not wired" entry; § 11: the batch-renew
clause is no longer a deviation; § 18 Stage 4 line: gate/renewal/loss-halt
done with date (metrics pass and the rnkr-rs adoption spike remain open).
**D3 — `examples/benchmark/DESIGN.md`:** update the note the poll-loop
comment cites (the ~line 147 "lease-gated `Exclusive`" not-yet-tested
mention) and remove the `node.rs` poll-loop stub comment referencing it.
**D4 — rustdoc:** `config.rs` `Ownership::Exclusive` doc becomes a true
statement (keep the replicated caveat verbatim); refresh the remaining
Stage-4 comments (`registry.rs` dispatch + `apply_view` doc comments).
**D5 — status docs:** `AGENTS.md` Status section (Stage 4 gate wired,
`MsgCtx.epoch` no longer always `None`; Q9(e) advisory-Exclusive item
unchanged); check `README.md` / `docs/QuickStart.md` for stale
"`epoch` is always `None`" claims and correct if present (QuickStart line
68's replicated sentence stays).

### Phase E — gates + release

**E1 — gates:** `cargo test` (default features **and**
`--no-default-features`), `cargo clippy --all-targets`,
`cargo fmt --check`, `RUSTDOCFLAGS="-D warnings" cargo doc`. Live suites:
`CLUSTARD_POSTGRES_TEST=1 cargo test` (T8) against the dev PG 19.
**E2 — version:** `[package].version` 0.5.2 → **0.6.0** (0.x MINOR per
AGENTS.md: user-visible behavior newly wired — `Exclusive` now enforces —
public API unchanged). Report old → new + justification; owner commits and
publishes (migration-plan D3: rnkr stages take releases from crates.io).
**E3 — report** the published version back for the rnkr-rs follow-up
checklist (source plan § 6 — explicitly not this session).

## 3. Dependency graph

```
A1 ──► A2 ──► A3 ──► A4          (registry; inert throughout)
                │
                ▼
              B1 ──► B2          (policy live)
                │
                ▼
   T1 T2 (parallel, with A2) ─► T3 T4 T5 T6 T7 ─► T8 (live PG)
                │
                ▼
        D1..D5 ─► E1 ─► E2 ─► E3
```

## 4. Decisions — owner-approved 2026-12-29

- **D-a [approved] — fold the move-out/loss release into `halt()`** (one
  release site, three callers; provably no-op on a stolen row) instead of
  the source plan's explicit `release` + `halt` at the move-out site. Same
  observable semantics, less code, no double release.
- **D-b [approved] — gate skips ids in the ephemeral registry**
  (`is_ephemeral`): the source plan gates every activation; the skip makes
  R-PLC-10 ("never leased", owner ruling 2026-12-22) true library-side
  instead of relying on the factory refusing ephemeral shapes.
  Foreign-shaped stale ephemeral ids stay indistinguishable (opaque
  bytes) — the factory remains the designated shape gatekeeper for those.
- **D-c [approved] — move-out test redesigned to grow-view** (correction
  2) — required, not stylistic: the source scenario cannot flip placement.
  Test additions/rewrites at the implementer's discretion within the
  T1–T8 matrix.
- **D-d [approved] — clock convention:** synthetic (paused tokio) clock
  for the in-crate unit test, real clock with the established fabric
  budgets for T3–T7 and the live suites (determinism where it's free,
  suite-consistency where it isn't).

## 5. Definition of done

- [x] Gate, stamping, renewal, loss halt, move-out release, panic release
      wired; `None` lease handle ⇒ every mechanism inert (default `View`
      byte-identical to 0.5.2 behavior).
- [x] T1–T7 green in the always-running suites; T2 confirmed; T8 green
      under `CLUSTARD_POSTGRES_TEST=1`.
- [x] Split-view: loser `NotAccepted` with zero loser activations (T3).
- [x] Idle lease survives > 2×TTL (T4); steal ⇒ halt within one renew
      window ⇒ subsequent asks `NotAccepted` (T5).
- [x] Move-out ⇒ release without TTL wait (T6).
- [x] `ctx.epoch` `Some(≥1)` under `Exclusive` (bypass + wire), `None`
      under `View` (T7).
- [x] DESIGN § 10/§ 11/§ 18 + header deviations + benchmark DESIGN +
      rustdoc + AGENTS.md updated; no `Stage 4` stub comments left on the
      wired paths.
- [x] All four quality gates green (default + no-default features);
      0.5.2 → 0.6.0 reported to the owner with justification.

## 6. Completion notes (2026-12-29)

- **D-e (implementer decision, reported):** the first move-out design
  (scan before the view swap) left an indefinite-wrong-pin race — a
  dispatch that pre-flighted on the stale view could re-acquire the just
  released row and nothing would self-heal it. Fix: `LeaseGate` carries
  the node's live view; the dispatch gate re-checks placement under the
  `live` lock (moved-away → terminal `NotAccepted`), and the node runs
  `registry.apply_view` (ephemeral) → view swap → `registry.move_out_leased()`
  (leased halt + release, one `live` guard). Lock order `live → view(read)`
  everywhere. Record: DESIGN § 10 "Move-out ordering" + the
  `move_out_halts_and_releases_before_the_ttl` unit test.
- **Transport fix found by T8 (pre-existing bug, not gate-specific):**
  a graceful shutdown keeps the TCP listener bound until the node handle
  drops, so a stale-view dial to the dead node *connected* and the
  unbounded `Hello` read hung the ask past its deadline. Fixed: the
  ensure-and-write step rides the remaining send budget (R-MSG-8,
  `client.rs::run_exchange`) and the dial-side handshake read is bounded
  by `connect_timeout` (`connection.rs::PeerConn::dial`). Recorded in
  DESIGN § 7 send step 2.
- Tests as landed: `registry.rs::exclusive_tests` (5, paused clock: T1
  grant/stamp/refuse/takeover, T5 renewal-loss halt, T6 unit + re-check
  refusal, Busy mapping, ephemeral skip), `fabric_memory.rs`
  (`exclusive_lease_refuses_a_second_live_holder` +
  `grow_view_move_out_releases_the_lease`), `local_bypass.rs`
  (`exclusive_stamps_the_stub_epoch_both_modes`), `fabric_postgres.rs`
  (`exclusive_lease_epoch_lineage`, live PG). T1's `View`-variant unit
  leg was not added — `gate: None` is inert by construction and T7 + the
  untouched default suites cover the posture.
- Gates: `cargo test` (26 lib + all fabric/store suites),
  `--no-default-features`, `clippy --all-targets --all-features`,
  `fmt --check`, rustdoc `-D warnings` green; live suites green:
  `CLUSTARD_POSTGRES_TEST=1`, `CLUSTARD_CASSANDRA_TEST=1`,
  `CLUSTARD_REDIS_TEST=1`.
- Version: 0.5.2 → **0.6.0** (0.x MINOR for the user-visible activation
  of `Ownership::Exclusive` + `MsgCtx.epoch` stamping + the send-budget
  semantics).
