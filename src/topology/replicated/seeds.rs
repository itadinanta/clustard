//! Seed resolution and the join loop (§ 21.5).
//!
//! Seeds are explicit `host:port` strings, resolved at the **join
//! loop's** pace (never at store construction): a name that does not
//! resolve yet is retried, so a k8s headless Service whose endpoint
//! list is still filling converges without any restart — every
//! resolved address is an individual seed candidate (§ 21.5, owner
//! ruling 2026-12-28). The loop announces fabricated seed identities
//! ([`seed_identity`]) into foca; the peer's `Feed` replaces the
//! placeholders with the real member set. Once joined the loop
//! suspends on the joined watch; a later `Idle` (isolation — e.g.
//! every known pod replaced behind the Service) wakes it and
//! re-resolves. An empty, self-only or unresolvable answer set is
//! **not** a switch into a single-node mode: the loop keeps polling
//! (seed A records may not exist yet) and the gossip listener stays
//! open, so peers can onboard this node at any time.

use std::{
    future::Future,
    net::SocketAddr,
    pin::Pin,
    sync::Arc,
    time::{Duration, Instant},
};

use tokio::sync::mpsc;

use crate::{
    core::{Error, ReplicatedConfig, Result},
    topology::replicated::swim::{SwimEvent, SwimShared, seed_identity},
};

/// The name-resolution seam of the seed loop (§ 21.5: "resolved at
/// startup" relaxed to "resolved per retry" so a not-yet-published
/// headless Service converges). Injectable for tests: hand it a fixed
/// address list and the loop runs without DNS.
pub trait SeedResolver: Send + Sync + 'static {
    /// Resolve one `host:port` seed to all its socket addresses.
    fn resolve(
        &self,
        seed: &str,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<SocketAddr>>> + Send + 'static>>;
}

/// The default resolver: `getaddrinfo` on a blocking thread (the join
/// loop must never stall the async runtime on DNS), bounded by the
/// caller's timeout.
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemSeedResolver;

impl SeedResolver for SystemSeedResolver {
    fn resolve(
        &self,
        seed: &str,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<SocketAddr>>> + Send + 'static>> {
        let seed = seed.to_string();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                use std::net::ToSocketAddrs as _;
                let addrs: Vec<SocketAddr> = (&seed as &str)
                    .to_socket_addrs()
                    .map_err(|e| Error::Unreachable(format!("seed {seed}: {e}")))?
                    .collect();
                if addrs.is_empty() {
                    return Err(Error::Unreachable(format!("seed {seed}: no addresses")));
                }
                Ok(addrs)
            })
            .await
            .map_err(|e| Error::Unreachable(format!("seed resolve join: {e}")))?
        })
    }
}

/// True when `addr` is this node's own gossip listener: exact identity
/// (R-SED-5) plus one fallback — a same-port match where **either side
/// is the unspecified address** (a `0.0.0.0`/`::` bind surfaces as the
/// fabric host at startup, and a seed spelled `0.0.0.0:port` names
/// this host's port). Loopback is deliberately *not* a same-host
/// token: a loopback bind must not swallow the non-self A records of a
/// multi-address seed name — every resolved address is an individual
/// seed candidate (owner ruling 2026-12-28). The NAT caveat recorded
/// in § 21.5 (filter misses, SWIM tolerates the self-probe) stands for
/// the rest.
pub(crate) fn is_self(addr: SocketAddr, own: SocketAddr) -> bool {
    addr == own
        || (addr.port() == own.port() && (addr.ip().is_unspecified() || own.ip().is_unspecified()))
}

/// The join loop task (§ 21.5): retry-forever announce against the
/// seeds while not joined, exponential backoff capped at
/// `seed_backoff_max`, suspend on the joined watch, resume on `Idle`.
/// Exits when the node removes itself (Defunct) or the store drops
/// (channel closed).
pub(crate) async fn join_loop(
    seeds: Vec<String>,
    resolver: Arc<dyn SeedResolver>,
    shared: Arc<SwimShared>,
    swim: mpsc::Sender<SwimEvent>,
    cfg: ReplicatedConfig,
) {
    let mut joined = shared.watch_joined();
    let mut backoff = cfg.seed_backoff;
    // Rate-limits the "no usable seeds" debug to once per backoff round.
    let mut last_round: Option<Instant> = None;

    loop {
        if shared.is_left() || swim.is_closed() {
            return;
        }
        // Suspended while joined; a flip back to Idle (isolation, e.g.
        // headless-Service pod replacement) re-enters the loop below
        // with a fresh backoff.
        if *joined.borrow_and_update() {
            backoff = cfg.seed_backoff;
            while joined.changed().await.is_ok() {
                if !*joined.borrow_and_update() {
                    break;
                }
            }
            continue;
        }

        let own = shared.self_gossip();
        let mut announced = 0usize;
        let mut self_dropped = 0usize;
        for seed in &seeds {
            match tokio::time::timeout(Duration::from_secs(5), resolver.resolve(seed)).await {
                Ok(Ok(addrs)) => {
                    for addr in addrs {
                        if own.is_some_and(|own| is_self(addr, own)) {
                            self_dropped += 1;
                            continue;
                        }
                        // Announce is fire-and-forget: foca owns the
                        // retry/transmissions of the join itself; the
                        // loop re-announces every backoff round while
                        // not joined (a dead seed must not starve the
                        // others).
                        if swim
                            .send(SwimEvent::Announce(seed_identity(addr)))
                            .await
                            .is_err()
                        {
                            return;
                        }
                        announced += 1;
                    }
                }
                Ok(Err(err)) => {
                    tracing::debug!(%err, %seed, "seed resolution failed; will retry");
                }
                Err(_) => {
                    tracing::debug!(%seed, "seed resolution timed out; will retry");
                }
            }
        }
        if announced == 0 && last_round.is_none_or(|t| t.elapsed() >= backoff) {
            last_round = Some(Instant::now());
            if self_dropped > 0 {
                tracing::debug!(
                    "every seed entry resolved to this node; keep polling — the \
                     answer set may still be filling (§ 21.5)"
                );
            } else if seeds.is_empty() {
                tracing::debug!("no seeds configured; alone for now, discoverable (§ 21.5)");
            }
        }
        backoff = (backoff * 2).min(cfg.seed_backoff_max);
        tokio::select! {
            _ = tokio::time::sleep(backoff) => {}
            // Join can happen mid-backoff (a peer found us first):
            // re-evaluate immediately, don't sleep out the round.
            changed = joined.changed() => {
                if changed.is_err() { return; }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::is_self;
    use std::net::SocketAddr;

    fn addr(s: &str) -> SocketAddr {
        s.parse().expect("test address")
    }

    #[test]
    fn is_self_is_exact_identity_plus_unspecified_same_port() {
        let own = addr("10.42.0.7:7946");
        assert!(is_self(addr("10.42.0.7:7946"), own));
        assert!(
            !is_self(addr("10.42.0.8:7946"), own),
            "a peer's same-port A record is not self"
        );
        assert!(
            !is_self(addr("10.42.0.7:7947"), own),
            "port is part of identity"
        );

        // The fixed over-filter: a loopback bind used to treat every
        // same-port address as self, swallowing the other A records of
        // a multi-address seed name.
        let own_loop = addr("127.0.0.1:7946");
        assert!(is_self(addr("127.0.0.1:7946"), own_loop));
        assert!(
            !is_self(addr("10.42.0.7:7946"), own_loop),
            "loopback bind must not filter remote candidates"
        );
        assert!(
            !is_self(addr("127.0.0.2:7946"), own_loop),
            "another listener's same-port loopback address is not self"
        );

        // Unspecified side: a `0.0.0.0:port` seed names this host's
        // port; a `0.0.0.0` bind (fabric host unresolved, degenerate)
        // claims the whole port conservatively.
        assert!(is_self(addr("0.0.0.0:7946"), own));
        assert!(is_self(addr("10.42.0.7:7946"), addr("0.0.0.0:7946")));
    }
}
