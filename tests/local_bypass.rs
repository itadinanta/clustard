//! `Config::local_bypass` (DESIGN § 7): a self-owned message must behave
//! identically whether the envelope goes straight to the local registry
//! (default) or over the node's own peer connection — ask round-trip,
//! tell ack, terminal refusal — and the bypass's retryable `Busy` path
//! (mailbox saturation) must self-heal into success. Also the § 10
//! epoch stamping on the single-node stub: `Exclusive` grants and stamps
//! `MsgCtx.epoch` on either carrier, `View` leaves it `None`.

use std::{sync::Arc, time::Duration};

use clustard::{
    ClusterNode, Config, Error, Factory, LeaseStore, MembershipStore, MsgCtx, NodeIdentity,
    Ownership, StubStore, Target, TargetId,
};
use common::{EpochFactory, epoch_target};

mod common;

/// The ask payload/answer and tell body shared by the tests.
const MSG: &[u8] = b"msg";

fn tid(id: &str) -> TargetId {
    TargetId::new(id.as_bytes().to_vec())
}

/// Echo target: asks get the payload back; tells are forwarded to the
/// test over an unbounded channel. `gate`, when present, blocks every
/// ask until the test adds permits (drives the `Busy` retry test).
struct Echo {
    told: tokio::sync::mpsc::UnboundedSender<Vec<u8>>,
    gate: Option<Arc<tokio::sync::Semaphore>>,
}

#[async_trait::async_trait]
impl Target for Echo {
    async fn tell(self: Arc<Self>, _ctx: MsgCtx, payload: Vec<u8>) {
        let _ = self.told.send(payload);
    }

    async fn ask(self: Arc<Self>, _ctx: MsgCtx, payload: Vec<u8>) -> Result<Vec<u8>, Vec<u8>> {
        if let Some(gate) = &self.gate {
            // Block until the test adds permits; `forget` so the acquired
            // permit never returns to the gate.
            gate.acquire().await.expect("gate closed").forget();
        }
        Ok(payload)
    }
}

struct EchoFactory {
    refuse: bool,
    gate: Option<Arc<tokio::sync::Semaphore>>,
}

#[async_trait::async_trait]
impl Factory for EchoFactory {
    async fn activate(&self, _target: TargetId) -> Option<Arc<dyn Target>> {
        if self.refuse {
            return None;
        }
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
        Some(Arc::new(Echo {
            told: tx,
            gate: self.gate.clone(),
        }))
    }
}

async fn start(config: Config, factory: Arc<dyn Factory>) -> Arc<ClusterNode> {
    let store = Arc::new(StubStore::new("test"));
    let membership: Arc<dyn MembershipStore> = store.clone();
    let leases: Arc<dyn LeaseStore> = store;
    ClusterNode::builder()
        .identity(NodeIdentity::new("test-node"))
        .advertise_addr("test")
        .stores(membership, leases)
        .factory(factory)
        .loopback_transport()
        .config(config)
        .start()
        .await
        .expect("node start")
}

/// Config-level default: bypass is on.
#[test]
fn bypass_is_the_default() {
    assert!(Config::default().local_bypass);
}

/// Ask round-trip on a self-owned target, both carriers.
#[tokio::test]
async fn ask_round_trip_both_modes() {
    for bypass in [true, false] {
        let node = start(
            Config {
                ask_timeout: Duration::from_secs(2),
                activation_timeout: Duration::from_secs(1),
                local_bypass: bypass,
                ..Config::default()
            },
            Arc::new(EchoFactory {
                refuse: false,
                gate: None,
            }),
        )
        .await;
        let reply = node
            .client()
            .ask(&tid("caller"), tid("echo"), MSG.to_vec())
            .await
            .unwrap_or_else(|err| panic!("ask failed (bypass={bypass}): {err}"));
        assert_eq!(reply, MSG, "round trip (bypass={bypass})");
        // The ephemeral-`from` variant rides the same send path.
        let anon = node
            .client()
            .ask_anon(tid("echo"), MSG.to_vec())
            .await
            .unwrap_or_else(|err| panic!("ask_anon failed (bypass={bypass}): {err}"));
        assert_eq!(anon, MSG, "anon round trip (bypass={bypass})");
        node.shutdown().await;
    }
}

/// An app refusal (`None` from the factory) is terminal in both modes
/// (R-PLC-12): no retry, no hang.
#[tokio::test]
async fn refusal_is_terminal_both_modes() {
    for bypass in [true, false] {
        let node = start(
            Config {
                ask_timeout: Duration::from_secs(2),
                activation_timeout: Duration::from_secs(1),
                local_bypass: bypass,
                ..Config::default()
            },
            Arc::new(EchoFactory {
                refuse: true,
                gate: None,
            }),
        )
        .await;
        let err = node
            .client()
            .ask(&tid("caller"), tid("echo"), MSG.to_vec())
            .await
            .expect_err("refusal must not resolve Ok");
        assert!(
            matches!(err, Error::NotAccepted),
            "expected NotAccepted (bypass={bypass}), got {err:?}"
        );
        node.shutdown().await;
    }
}

/// Mailbox saturation under bypass: the first ask activates the target
/// and blocks on the gate; further asks overflow the 1-slot mailbox and
/// must ride the `Busy` retry path (`send_attempts` × short backoff)
/// into success once the gate opens — never a spurious terminal error.
#[tokio::test]
async fn busy_retries_into_success_under_bypass() {
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let node = start(
        Config {
            ask_timeout: Duration::from_secs(5),
            activation_timeout: Duration::from_secs(1),
            mailbox_capacity: 1,
            send_attempts: 50,
            view_refresh_backoff: Duration::from_millis(5),
            local_bypass: true,
            ..Config::default()
        },
        Arc::new(EchoFactory {
            refuse: false,
            gate: Some(Arc::clone(&gate)),
        }),
    )
    .await;
    let client = node.client();
    let mut asks = tokio::task::JoinSet::new();
    for i in 0..4u8 {
        let client = Arc::clone(&client);
        asks.spawn(async move {
            client
                .ask(&tid("caller"), tid("echo"), vec![i])
                .await
                .map_err(|err| format!("ask {i}: {err}"))
        });
    }
    // Give the first ask time to activate and park on the gate (and the
    // rest to start cycling Busy retries), then release every handler.
    tokio::time::sleep(Duration::from_millis(50)).await;
    gate.add_permits(4);
    while let Some(joined) = asks.join_next().await {
        let outcome = joined
            .expect("ask task")
            .expect("all asks must succeed via Busy retry");
        assert_eq!(outcome.len(), 1);
    }
    node.shutdown().await;
}

/// § 10 on the single-node stub: `Ownership::Exclusive` acquires the
/// stub's epoch-1 grant and the owner stamps it into `MsgCtx.epoch` on
/// every delivery; the default `View` policy never touches the lease
/// table and the handler sees no epoch (marker `0`). Both markers hold
/// on either carrier (bypass and self-conn).
#[tokio::test]
async fn exclusive_stamps_the_stub_epoch_both_modes() {
    for bypass in [true, false] {
        let exclusive = start(
            Config {
                ownership: Ownership::Exclusive,
                ask_timeout: Duration::from_secs(2),
                activation_timeout: Duration::from_secs(1),
                local_bypass: bypass,
                ..Config::default()
            },
            Arc::new(EpochFactory),
        )
        .await;
        let answer = exclusive
            .client()
            .ask_anon(epoch_target("solo"), Vec::new())
            .await
            .unwrap_or_else(|err| panic!("exclusive ask failed (bypass={bypass}): {err}"));
        assert_eq!(
            answer.last(),
            Some(&1),
            "the stub grant is stamped as epoch 1 (bypass={bypass})"
        );
        exclusive.shutdown().await;

        let view = start(
            Config {
                ask_timeout: Duration::from_secs(2),
                activation_timeout: Duration::from_secs(1),
                local_bypass: bypass,
                ..Config::default()
            },
            Arc::new(EpochFactory),
        )
        .await;
        let answer = view
            .client()
            .ask_anon(epoch_target("solo"), Vec::new())
            .await
            .unwrap_or_else(|err| panic!("view ask failed (bypass={bypass}): {err}"));
        assert_eq!(
            answer.last(),
            Some(&0),
            "`View` mode stamps no epoch (bypass={bypass})"
        );
        view.shutdown().await;
    }
}
