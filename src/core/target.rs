//! [`TargetId`] — the **party** of messaging (DESIGN § 3): an opaque
//! binary blob, capped by config. Apps that compose structured keys
//! (e.g. `(partition, id)`) do so with their own framing *before*
//! handing bytes over, so placement stays a pure function of bytes
//! (§ 4, R-TGT-1/2).

/// An opaque target id: the unit of placement, hosting and addressing.
///
/// `Clone + Eq + Hash + Ord`, cheap (`Vec<u8>` under the hood), `Debug`
/// as escaped hex. The shape carries no meaning to clustard — except
/// that apps **should** frame domain targets with a distinguishing prefix
/// or tag byte so the factory can refuse foreign-shaped ids: stale or
/// spoofed ephemeral ids (DESIGN § 3.1) and future framings must not be
/// mistaken for domain state.
#[derive(Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TargetId(Vec<u8>);

impl TargetId {
    /// Wrap `bytes` as a target id. Length is validated against the
    /// configured max-target cap at the send/activate boundary
    /// (`Error::TooLong`, R-TRN-5), not here.
    pub fn new(bytes: Vec<u8>) -> Self {
        Self(bytes)
    }

    /// The target's bytes.
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    /// Byte length of the id.
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether the id is the empty blob (a legal — if degenerate — id).
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl std::fmt::Debug for TargetId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Printable ASCII shows as `"name"`; anything else as `hex:…`, so
        // ephemeral ids stay recognizable in logs without hiding that
        // they are binary.
        match std::str::from_utf8(&self.0) {
            Ok(text) if !text.is_empty() && text.chars().all(|c| c.is_ascii_graphic()) => {
                write!(f, "TargetId({text:?})")
            }
            _ => {
                f.write_str("TargetId(hex:")?;
                for byte in &self.0 {
                    write!(f, "{byte:02x}")?;
                }
                f.write_str(")")
            }
        }
    }
}
