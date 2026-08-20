//! A Bloom filter per table - the thing lab 2 was missing.
//!
//! Lab 2's worst case was a read for a key that is not there: the reader had to
//! walk every segment, do a sparse-index lookup in each, scan, and come up empty
//! every time. Read amplification equal to the number of segments, for an answer
//! of "no".
//!
//! A Bloom filter is a small bit array that answers *"is this key definitely
//! absent?"* without touching the file. It is allowed to say "maybe present"
//! about a key it has never seen (a false positive, which costs one wasted
//! lookup), but it is **never** allowed to say "absent" about a key it holds -
//! a false negative would be a lost value, and the whole read path would be
//! wrong. That asymmetry is the entire contract, and it is why the empty filter
//! below answers "maybe" rather than "no".
//!
//! With 10 bits per key and 7 hash functions the false-positive rate is about
//! 1%, so 99 absent-key reads in 100 stop at the filter, in RAM, having read
//! nothing at all.
//!
//! # Why one hash function is enough
//!
//! Textbook Bloom filters want *k* independent hash functions. Computing seven
//! real hashes per lookup would cost more than the disk read we are trying to
//! avoid. Kirsch and Mitzenmacher showed that `h_i = h1 + i * h2` - two hashes
//! stretched into k - has asymptotically the same false-positive rate. We take
//! it one step further, as LevelDB does: one 64-bit hash, split into a starting
//! point and a stride. One pass over the key, k cheap additions after it.

/// The bit positions a key touches, given the filter's size and hash count.
struct Probes {
    hash: u64,
    delta: u64,
    bits: u64,
}

impl Probes {
    fn new(key: &[u8], bits: u64) -> Self {
        let hash = hash_key(key);
        // A rotation, not a shift: every bit of the original hash still
        // contributes to the stride, so keys that agree in their low bits still
        // walk different paths through the array.
        Probes { hash, delta: hash.rotate_right(17), bits }
    }

    fn next(&mut self) -> u64 {
        let position = self.hash % self.bits;
        self.hash = self.hash.wrapping_add(self.delta);
        position
    }
}

/// FNV-1a, 64-bit. Not cryptographic and not trying to be - a Bloom filter needs
/// avalanche, not resistance to an adversary. What it does need is to be cheap,
/// because it runs on every read of every table.
pub(crate) fn hash_key(key: &[u8]) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for &byte in key {
        hash ^= byte as u64;
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

pub struct Bloom {
    bits: Vec<u8>,
    /// How many positions each key sets. Zero means "no filter" - see `may_contain`.
    hashes: u32,
}

impl Bloom {
    /// Build a filter over keys already reduced to hashes.
    ///
    /// The writer accumulates 8 bytes per key rather than the keys themselves,
    /// because a table's key count is not known until the last record is written
    /// and the filter cannot be sized before then.
    pub fn build(key_hashes: &[u64], bits_per_key: usize) -> Bloom {
        if bits_per_key == 0 || key_hashes.is_empty() {
            return Bloom { bits: Vec::new(), hashes: 0 };
        }

        // 0.69 is ln 2: the k that minimises false positives for a given
        // bits-per-key is `bits_per_key * ln 2`. Clamped because a very large k
        // costs more probes than it saves.
        let hashes = ((bits_per_key as f64 * 0.69) as u32).clamp(1, 30);

        // A tiny filter is nearly all-ones and answers "maybe" to everything, so
        // hold a floor of 64 bits - the memory is irrelevant, the wasted reads
        // are not.
        let bit_count = (key_hashes.len() * bits_per_key).max(64);
        let byte_count = bit_count.div_ceil(8);
        let mut bits = vec![0u8; byte_count];
        let total_bits = (byte_count * 8) as u64;

        for &hash in key_hashes {
            let mut probes = Probes { hash, delta: hash.rotate_right(17), bits: total_bits };
            for _ in 0..hashes {
                let position = probes.next();
                bits[(position / 8) as usize] |= 1 << (position % 8);
            }
        }

        Bloom { bits, hashes }
    }

    /// `false` means **definitely absent** - skip the file entirely.
    /// `true` means "maybe", which is all a Bloom filter ever promises.
    pub fn may_contain(&self, key: &[u8]) -> bool {
        // An absent or disabled filter has to answer "maybe". Answering "no"
        // here would turn a missing filter into a missing value.
        if self.hashes == 0 || self.bits.is_empty() {
            return true;
        }

        let mut probes = Probes::new(key, (self.bits.len() * 8) as u64);
        for _ in 0..self.hashes {
            let position = probes.next();
            if self.bits[(position / 8) as usize] & (1 << (position % 8)) == 0 {
                // One clear bit is proof: this key was never added.
                return false;
            }
        }
        true
    }

    /// Serialised form: the bit array, then `hashes` as a trailing byte.
    ///
    /// Storing k *in* the filter rather than in the footer means a table written
    /// under one `bits_per_key` setting still reads correctly after the setting
    /// changes. The filter describes itself.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = self.bits.clone();
        out.push(self.hashes as u8);
        out
    }

    pub fn decode(mut bytes: Vec<u8>) -> Bloom {
        match bytes.pop() {
            Some(hashes) => Bloom { bits: bytes, hashes: hashes as u32 },
            // No trailing byte at all: an empty filter, which answers "maybe".
            None => Bloom { bits: Vec::new(), hashes: 0 },
        }
    }

    /// Bytes of RAM this filter costs while the table is open.
    pub fn heap_bytes(&self) -> usize {
        self.bits.len()
    }
}

#[cfg(test)]
mod tests {
    use super::{Bloom, hash_key};

    fn build(keys: &[&[u8]], bits_per_key: usize) -> Bloom {
        let hashes: Vec<u64> = keys.iter().map(|k| hash_key(k)).collect();
        Bloom::build(&hashes, bits_per_key)
    }

    /// The one property that must never break: no false negatives.
    #[test]
    fn never_denies_a_key_it_holds() {
        let keys: Vec<Vec<u8>> = (0..2000u32).map(|i| format!("key{i}").into_bytes()).collect();
        let refs: Vec<&[u8]> = keys.iter().map(|k| k.as_slice()).collect();
        let filter = build(&refs, 10);
        for key in &keys {
            assert!(filter.may_contain(key), "false negative on {key:?} - a lost value");
        }
    }

    #[test]
    fn rejects_most_absent_keys() {
        let keys: Vec<Vec<u8>> = (0..2000u32).map(|i| format!("key{i}").into_bytes()).collect();
        let refs: Vec<&[u8]> = keys.iter().map(|k| k.as_slice()).collect();
        let filter = build(&refs, 10);

        let mut positives = 0;
        for i in 0..2000u32 {
            if filter.may_contain(format!("absent{i}").as_bytes()) {
                positives += 1;
            }
        }
        // 10 bits/key predicts ~1%. Allow generous slack; the point is that it
        // is a small fraction, not that it hits a particular number.
        assert!(positives < 100, "false-positive rate too high: {positives}/2000");
    }

    #[test]
    fn survives_a_round_trip() {
        let filter = build(&[b"a", b"b", b"c"], 10);
        let decoded = Bloom::decode(filter.encode());
        assert!(decoded.may_contain(b"a"));
        assert!(decoded.may_contain(b"b"));
        assert!(!decoded.may_contain(b"zzzz"));
    }

    #[test]
    fn a_disabled_filter_says_maybe_to_everything() {
        let filter = build(&[b"a"], 0);
        assert!(filter.may_contain(b"a"));
        assert!(filter.may_contain(b"anything at all"));
    }
}
