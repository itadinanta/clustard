//! Target → node mapping: pure rendezvous (HRW) placement over the live
//! member set ([`ClusterView`]), plus the **target lease table**
//! ([`LeaseStore`], [`Epoch`]) for non-ephemeral targets under
//! `Ownership::Exclusive` (DESIGN § 4, § 10).

mod lease;
mod view;

pub use lease::{Epoch, LeaseStore};
pub use view::ClusterView;
