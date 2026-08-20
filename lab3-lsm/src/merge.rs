//! The k-way merge - lab 2's outstanding debt, paid.
//!
//! Lab 2's `compact` built the merged view in a `BTreeMap` first, then wrote it
//! out. That works until the store is bigger than RAM, which is the exact
//! condition a storage engine exists to handle. Its README named the fix: *"a
//! real LSM streams a k-way merge across segment iterators, never holding more
//! than one record per segment - that is lab 3's problem."*
//!
//! This is that. A binary heap holds one record from each input; popping the
//! smallest and refilling from the input it came from produces the whole merged
//! stream in sorted order, in `O(log k)` per record, with memory proportional to
//! the number of inputs rather than the number of records.
//!
//! # Which duplicate wins
//!
//! Inputs are handed in **newest first**. When several inputs carry the same
//! key, the heap orders equal keys by input index, so the newest is popped
//! first; the rest are pulled and discarded. That single rule is what makes an
//! overwrite an overwrite and a delete a delete - get the precedence backwards
//! and compaction resurrects everything the store ever deleted.
//!
//! Tombstones are passed through, not dropped. Whether a tombstone may be
//! dropped depends on what lies *below* the merge, which is the caller's
//! knowledge, not the iterator's.

use crate::table::{Record, TableIter};
use std::cmp::{Ordering, Reverse};
use std::collections::BinaryHeap;
use std::io;

/// One record, tagged with the input it came from.
struct Head {
    key: Vec<u8>,
    value: Option<Vec<u8>>,
    /// Index into `inputs`; lower means newer.
    source: usize,
}

impl Ord for Head {
    fn cmp(&self, other: &Self) -> Ordering {
        // Key ascending, then source ascending. Wrapped in `Reverse` at the heap,
        // so the smallest key pops first and, among equal keys, the newest input.
        self.key.cmp(&other.key).then(self.source.cmp(&other.source))
    }
}

impl PartialOrd for Head {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for Head {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key && self.source == other.source
    }
}

impl Eq for Head {}

pub struct MergeIter<'a> {
    inputs: Vec<TableIter<'a>>,
    heap: BinaryHeap<Reverse<Head>>,
    /// Records read from the inputs, including the ones shadowed away.
    consumed: u64,
}

impl<'a> MergeIter<'a> {
    /// `inputs` must be ordered newest-first. Every input is primed immediately,
    /// so the heap holds at most one record per input from here on.
    pub fn new(inputs: Vec<TableIter<'a>>) -> io::Result<Self> {
        let mut merge = MergeIter { inputs, heap: BinaryHeap::new(), consumed: 0 };
        for source in 0..merge.inputs.len() {
            merge.pull(source)?;
        }
        Ok(merge)
    }

    /// The next key in the merged stream, with the winning version of its value.
    pub fn next_record(&mut self) -> io::Result<Option<Record>> {
        let Some(Reverse(winner)) = self.heap.pop() else {
            return Ok(None);
        };
        self.pull(winner.source)?;

        // Everything else with this key is older by construction. Drain it.
        while let Some(Reverse(next)) = self.heap.peek() {
            if next.key != winner.key {
                break;
            }
            let source = next.source;
            self.heap.pop();
            self.pull(source)?;
        }

        Ok(Some((winner.key, winner.value)))
    }

    /// Records pulled off the inputs so far - the merge's read amplification,
    /// as opposed to the records it emitted.
    pub fn consumed(&self) -> u64 {
        self.consumed
    }

    fn pull(&mut self, source: usize) -> io::Result<()> {
        if let Some((key, value)) = self.inputs[source].next_record()? {
            self.consumed += 1;
            self.heap.push(Reverse(Head { key, value, source }));
        }
        Ok(())
    }
}
