//! Common basics shared by every layer: identity tokens, the target
//! party, the error surface and the config (DESIGN § 2, § 3, § 12, § 13).

mod config;
mod error;
mod identity;
mod target;

#[cfg(feature = "replicated")]
pub use config::ReplicatedConfig;
pub use config::{Config, HandshakePolicy, Ownership};
pub use error::{Error, Result};
pub use identity::NodeIdentity;
pub use target::TargetId;
