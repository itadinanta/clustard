//! Message serialization: the hand-rolled frame codec (DESIGN § 6).
//! Crate-internal — callers speak ask/tell, never frames.

mod codec;

#[cfg(feature = "replicated")]
pub(crate) mod replicated;

pub(crate) use codec::{
    AnswerStatus, Frame, HEADER_LEN, NackReason, check_frame_caps, decode, encode, frame_len,
};
