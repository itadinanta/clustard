//! Message serialization: the hand-rolled frame codec (DESIGN § 6).
//! Crate-internal — callers speak ask/tell, never frames.

mod codec;

// Stage 2 re-adds `NackReason`, `ResponseStatus`, `encode` and `decode`
// here once the transport and client speak the codec.
pub(crate) use codec::Frame;
