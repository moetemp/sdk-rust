//! The digest of a read page's Records.
//!
//! A `core_stream_read` marker holds a digest of the Records instead of the Records, so replay
//! reads them from the Store again and compares digests to catch Records that changed or are gone.
//!
//! The digest covers every part of a Record that Workflow code sees: its offset, Producer and body.
//! History keeps digests, so a version's encoding must never change.

/// The number of hash bytes in a digest, after its version byte.
const DIGEST_LEN: usize = 16;

/// The first byte of a digest. A change to the encoding needs a new version, so replay can still
/// check the digests already in History.
const VERSION: u8 = 1;

/// A digest of the version that this Core writes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Digest([u8; DIGEST_LEN]);

/// The bytes of a digest in a format that this Core doesn't know.
#[derive(Debug, PartialEq)]
pub(crate) struct UnknownDigestFormat;

impl TryFrom<&[u8]> for Digest {
    type Error = UnknownDigestFormat;

    fn try_from(bytes: &[u8]) -> Result<Self, Self::Error> {
        match bytes.split_first() {
            Some((&VERSION, hash)) => hash.try_into().map(Self).map_err(|_| UnknownDigestFormat),
            _ => Err(UnknownDigestFormat),
        }
    }
}

impl From<Digest> for Vec<u8> {
    fn from(digest: Digest) -> Self {
        [&[VERSION][..], &digest.0].concat()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // History keeps a digest as bytes, so only the bytes of this version read back as a digest.
    #[test]
    fn a_digest_is_a_version_byte_and_16_hash_bytes() {
        for version in 0..=3 {
            for len in 0..=40 {
                let mut bytes = vec![0xab; len];
                if let Some(first) = bytes.first_mut() {
                    *first = version;
                }
                let known = version == VERSION && len == DIGEST_LEN + 1;
                match Digest::try_from(&bytes[..]) {
                    Ok(digest) => {
                        assert!(known, "{bytes:?}");
                        assert_eq!(Vec::from(digest), bytes);
                    }
                    Err(UnknownDigestFormat) => assert!(!known, "{bytes:?}"),
                }
            }
        }
    }
}
