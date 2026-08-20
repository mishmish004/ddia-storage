//! CRC-32 (IEEE 802.3), carried over from lab 3 unchanged.
//!
//! Lab 3 used it per record; here it guards each write-ahead log record, and so
//! each **page image** inside one. The job is the same and the stakes are a
//! little higher: a torn log record that replayed anyway would write a
//! half-formed page over a perfectly good one, turning a recoverable crash into
//! a corrupt tree.
//!
//! A checksum on the *log* is enough because the log is the thing being read
//! during recovery. The pages themselves carry no checksum - see `decision.md`
//! §13 for why that is a gap rather than a decision.
//!
//! The polynomial is the reversed IEEE one, `0xEDB88320`, which is what the rest
//! of the world calls "CRC-32". A table-driven byte-at-a-time loop is roughly
//! 300 MB/s - fast enough that it disappears next to the disk, which is exactly
//! why every serious storage engine pays it.

/// One entry per possible byte: the CRC of that byte on its own. Built at
/// compile time, so it costs no startup work and lives in `.rodata`.
const TABLE: [u32; 256] = build_table();

const fn build_table() -> [u32; 256] {
    let mut table = [0u32; 256];
    let mut i = 0usize;
    while i < 256 {
        let mut crc = i as u32;
        let mut bit = 0;
        while bit < 8 {
            // Shift out the low bit; if it was set, fold the polynomial back in.
            crc = if crc & 1 == 1 { (crc >> 1) ^ 0xEDB8_8320 } else { crc >> 1 };
            bit += 1;
        }
        table[i] = crc;
        i += 1;
    }
    table
}

/// One-shot checksum of a contiguous buffer.
pub fn crc32(bytes: &[u8]) -> u32 {
    let mut crc = Crc32::new();
    crc.update(bytes);
    crc.finish()
}

/// An incremental checksum, so a record can be summed across its header, key and
/// value without first gluing them into one allocation.
pub struct Crc32(u32);

impl Crc32 {
    pub fn new() -> Self {
        // The all-ones seed is what makes leading zero bytes count; without it a
        // record that began with a run of NULs would checksum the same as one
        // that did not.
        Crc32(0xFFFF_FFFF)
    }

    pub fn update(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            self.0 = TABLE[((self.0 ^ byte as u32) & 0xFF) as usize] ^ (self.0 >> 8);
        }
    }

    pub fn finish(self) -> u32 {
        self.0 ^ 0xFFFF_FFFF
    }
}

impl Default for Crc32 {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::crc32;

    /// The standard check value: the CRC-32 of "123456789".
    #[test]
    fn matches_the_published_check_value() {
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
    }

    #[test]
    fn empty_input_is_zero() {
        assert_eq!(crc32(b""), 0);
    }

    #[test]
    fn a_single_flipped_bit_changes_it() {
        assert_ne!(crc32(&[0b0000_0001]), crc32(&[0b0000_0011]));
    }
}
