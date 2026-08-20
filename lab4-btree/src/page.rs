//! The page: fixed size, the unit of everything.
//!
//! This is where lab 4 parts company with labs 1-3. Those engines wrote
//! *records* - variable length, appended, immutable once written. A B-tree
//! writes **pages**: fixed-size blocks, each one read and written whole, and
//! updated **in place**.
//!
//! That single choice is the fork in the road DDIA draws in Chapter 3. A
//! log-structured engine never overwrites a byte, so it needs compaction to
//! reclaim space and a merge to answer a read. A B-tree overwrites the page, so
//! a read is one traversal and there is nothing to compact - and in exchange,
//! every write has to rewrite a whole page, and a crash in the middle of that
//! rewrite leaves a page that is neither the old one nor the new one. Lab 3
//! could never be *torn* mid-record in a way that mattered; this one can, which
//! is why `wal.rs` logs whole page images.
//!
//! # Layout
//!
//! ```text
//! byte 0        node type: 1 = leaf, 2 = internal
//! bytes 4..8    entry count (u32 le)
//! bytes 8..16   leaf: the next leaf's page id | internal: the leftmost child
//! bytes 16..    entries
//!
//!   leaf entry:      | klen u32 | vlen u32 | key | value |
//!   internal entry:  | klen u32 | key | child u64 |
//! ```
//!
//! An internal node with *n* keys has *n + 1* children: the leftmost lives in
//! the header, and each key carries the child to its **right**. Key `i`
//! separates child `i` from child `i + 1` - everything less than it goes left.
//!
//! The 8-byte slot at `8..16` does double duty, and that is not a trick for its
//! own sake: it means both node types have the same 16-byte header, so a page
//! can be identified and bounds-checked before anything decides what it is.
//!
//! # The leaf chain
//!
//! Leaves carry the page id of the next leaf, so a range scan walks them
//! left to right without going back up through the parents. Lab 3 needed a
//! k-way merge across levels to produce sorted output; here the tree *is*
//! sorted, and ordered iteration is a pointer chase. That is the B-tree's
//! quiet advantage, and it is why every SQL database's index is one.

use std::io;

pub type PageId = u64;

/// Page 0 is the meta page, so 0 is never a valid child or sibling - which lets
/// it double as "no such page" without a sentinel of its own.
pub const NO_PAGE: PageId = 0;

/// Node type, then count, then the dual-purpose 8-byte slot.
pub const HEADER: usize = 16;

pub const LEAF: u8 = 1;
pub const INTERNAL: u8 = 2;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Node {
    Leaf(Leaf),
    Internal(Internal),
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Leaf {
    /// Sorted by key, strictly ascending. Every lookup and every split
    /// depends on it.
    pub entries: Vec<(Vec<u8>, Vec<u8>)>,
    pub next: PageId,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Internal {
    /// `keys.len() + 1 == children.len()`, always.
    pub keys: Vec<Vec<u8>>,
    pub children: Vec<PageId>,
}

impl Leaf {
    /// Position of `key`, or where it would go.
    pub fn search(&self, key: &[u8]) -> Result<usize, usize> {
        self.entries.binary_search_by(|(k, _)| k.as_slice().cmp(key))
    }

    pub fn get(&self, key: &[u8]) -> Option<&[u8]> {
        self.search(key).ok().map(|i| self.entries[i].1.as_slice())
    }

    /// Insert or overwrite. Returns whether the key was already there, which is
    /// how the tree keeps an exact live-key count without ever scanning.
    pub fn insert(&mut self, key: &[u8], value: &[u8]) -> bool {
        match self.search(key) {
            // Update in place. This is the whole difference from an LSM: no new
            // record, no tombstone, no shadowing. The old value is simply gone.
            Ok(i) => {
                self.entries[i].1 = value.to_vec();
                true
            }
            Err(i) => {
                self.entries.insert(i, (key.to_vec(), value.to_vec()));
                false
            }
        }
    }

    pub fn remove(&mut self, key: &[u8]) -> bool {
        match self.search(key) {
            Ok(i) => {
                self.entries.remove(i);
                true
            }
            Err(_) => false,
        }
    }

    pub fn encoded_len(&self) -> usize {
        HEADER + self.entries.iter().map(|(k, v)| 8 + k.len() + v.len()).sum::<usize>()
    }
}

impl Internal {
    /// The child that would hold `key`.
    ///
    /// `partition_point` gives the number of separators `<= key`, which is
    /// exactly the index of the child to descend into: separator `i` is the
    /// *first* key of child `i + 1`, so a key equal to it belongs on the right.
    pub fn child_for(&self, key: &[u8]) -> PageId {
        self.children[self.keys.partition_point(|k| k.as_slice() <= key)]
    }

    /// Take a `(separator, right page)` pair from a child that split.
    pub fn insert_separator(&mut self, separator: Vec<u8>, right: PageId) {
        let at = self.keys.partition_point(|k| k.as_slice() <= separator.as_slice());
        self.keys.insert(at, separator);
        self.children.insert(at + 1, right);
    }

    pub fn encoded_len(&self) -> usize {
        HEADER + self.keys.iter().map(|k| 4 + k.len() + 8).sum::<usize>()
    }
}

impl Node {
    pub fn encoded_len(&self) -> usize {
        match self {
            Node::Leaf(leaf) => leaf.encoded_len(),
            Node::Internal(internal) => internal.encoded_len(),
        }
    }

    pub fn is_leaf(&self) -> bool {
        matches!(self, Node::Leaf(_))
    }

    /// Entries for a leaf, separators for an internal node.
    pub fn len(&self) -> usize {
        match self {
            Node::Leaf(leaf) => leaf.entries.len(),
            Node::Internal(internal) => internal.keys.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn as_leaf(&self) -> io::Result<&Leaf> {
        match self {
            Node::Leaf(leaf) => Ok(leaf),
            Node::Internal(_) => Err(wrong_type("expected a leaf, found an internal node")),
        }
    }

    pub fn as_leaf_mut(&mut self) -> io::Result<&mut Leaf> {
        match self {
            Node::Leaf(leaf) => Ok(leaf),
            Node::Internal(_) => Err(wrong_type("expected a leaf, found an internal node")),
        }
    }

    pub fn as_internal_mut(&mut self) -> io::Result<&mut Internal> {
        match self {
            Node::Internal(internal) => Ok(internal),
            Node::Leaf(_) => Err(wrong_type("expected an internal node, found a leaf")),
        }
    }

    /// Write the node into a full page-sized buffer.
    ///
    /// The buffer is always exactly `page_size`, zero-padded. Real engines call
    /// the slack "free space" and track it in the header; here the encoder just
    /// recomputes it, because a page is decoded in full anyway.
    pub fn encode(&self, page_size: usize) -> io::Result<Vec<u8>> {
        let len = self.encoded_len();
        if len > page_size {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("node needs {len} bytes, a page is {page_size}"),
            ));
        }

        let mut page = vec![0u8; page_size];
        match self {
            Node::Leaf(leaf) => {
                page[0] = LEAF;
                page[4..8].copy_from_slice(&(leaf.entries.len() as u32).to_le_bytes());
                page[8..16].copy_from_slice(&leaf.next.to_le_bytes());
                let mut at = HEADER;
                for (key, value) in &leaf.entries {
                    page[at..at + 4].copy_from_slice(&(key.len() as u32).to_le_bytes());
                    page[at + 4..at + 8].copy_from_slice(&(value.len() as u32).to_le_bytes());
                    at += 8;
                    page[at..at + key.len()].copy_from_slice(key);
                    at += key.len();
                    page[at..at + value.len()].copy_from_slice(value);
                    at += value.len();
                }
            }
            Node::Internal(internal) => {
                debug_assert_eq!(internal.keys.len() + 1, internal.children.len());
                page[0] = INTERNAL;
                page[4..8].copy_from_slice(&(internal.keys.len() as u32).to_le_bytes());
                page[8..16].copy_from_slice(&internal.children[0].to_le_bytes());
                let mut at = HEADER;
                for (i, key) in internal.keys.iter().enumerate() {
                    page[at..at + 4].copy_from_slice(&(key.len() as u32).to_le_bytes());
                    at += 4;
                    page[at..at + key.len()].copy_from_slice(key);
                    at += key.len();
                    page[at..at + 8].copy_from_slice(&internal.children[i + 1].to_le_bytes());
                    at += 8;
                }
            }
        }
        Ok(page)
    }

    /// Read a node back out of a page.
    ///
    /// Every length is checked against the page before it is trusted. A page is
    /// the one thing here that can be corrupt in a *plausible* way - a torn
    /// write leaves half of one page and half of another, and both halves look
    /// like real bytes.
    pub fn decode(page: &[u8]) -> io::Result<Node> {
        if page.len() < HEADER {
            return Err(bad("page is shorter than its header"));
        }
        let count = u32::from_le_bytes(page[4..8].try_into().unwrap()) as usize;
        let slot = u64::from_le_bytes(page[8..16].try_into().unwrap());
        let mut at = HEADER;

        match page[0] {
            LEAF => {
                let mut entries = Vec::with_capacity(count);
                for _ in 0..count {
                    if at + 8 > page.len() {
                        return Err(bad("leaf entry header runs past the page"));
                    }
                    let key_len =
                        u32::from_le_bytes(page[at..at + 4].try_into().unwrap()) as usize;
                    let value_len =
                        u32::from_le_bytes(page[at + 4..at + 8].try_into().unwrap()) as usize;
                    at += 8;
                    if at + key_len + value_len > page.len() {
                        return Err(bad("leaf entry runs past the page"));
                    }
                    let key = page[at..at + key_len].to_vec();
                    at += key_len;
                    let value = page[at..at + value_len].to_vec();
                    at += value_len;
                    entries.push((key, value));
                }
                Ok(Node::Leaf(Leaf { entries, next: slot }))
            }
            INTERNAL => {
                let mut keys = Vec::with_capacity(count);
                let mut children = Vec::with_capacity(count + 1);
                children.push(slot);
                for _ in 0..count {
                    if at + 4 > page.len() {
                        return Err(bad("separator header runs past the page"));
                    }
                    let key_len =
                        u32::from_le_bytes(page[at..at + 4].try_into().unwrap()) as usize;
                    at += 4;
                    if at + key_len + 8 > page.len() {
                        return Err(bad("separator runs past the page"));
                    }
                    keys.push(page[at..at + key_len].to_vec());
                    at += key_len;
                    children.push(u64::from_le_bytes(page[at..at + 8].try_into().unwrap()));
                    at += 8;
                }
                Ok(Node::Internal(Internal { keys, children }))
            }
            other => Err(bad(&format!("unknown node type {other}"))),
        }
    }

    /// Split an over-full node in half by **bytes**, not by entry count.
    ///
    /// Halving by count would leave one side over the page limit whenever the
    /// entries are unevenly sized - which is the normal case, since keys and
    /// values are arbitrary bytes. Returns the separator to push up to the
    /// parent and the right-hand node.
    ///
    /// The separator differs by node type, and the difference is easy to get
    /// wrong. A **leaf** *copies* its first key up: the leaf still holds that
    /// key, and the parent needs it to route. An **internal** node *moves* its
    /// middle key up: it stops being a separator here and becomes one a level
    /// higher. Copy where a leaf should move and every key on the boundary
    /// becomes unreachable.
    pub fn split(&mut self) -> (Vec<u8>, Node) {
        match self {
            Node::Leaf(leaf) => {
                let at = halfway(leaf.entries.iter().map(|(k, v)| 8 + k.len() + v.len()));
                let right_entries = leaf.entries.split_off(at);
                let separator = right_entries[0].0.clone();
                let right = Leaf { entries: right_entries, next: leaf.next };
                (separator, Node::Leaf(right))
            }
            Node::Internal(internal) => {
                let at = halfway(internal.keys.iter().map(|k| 4 + k.len() + 8)).max(1);
                let mut right_keys = internal.keys.split_off(at);
                // The first key of the right half is the separator, and it does
                // not stay in either child.
                let separator = right_keys.remove(0);
                let right_children = internal.children.split_off(at + 1);
                let right = Internal { keys: right_keys, children: right_children };
                (separator, Node::Internal(right))
            }
        }
    }
}

/// The index at which the cumulative size passes half the total, clamped so
/// neither side can come out empty.
fn halfway(sizes: impl Iterator<Item = usize> + Clone) -> usize {
    let total: usize = sizes.clone().sum();
    let mut running = 0;
    let mut at = 0;
    let count = sizes.clone().count();
    for (i, size) in sizes.enumerate() {
        if running >= total / 2 {
            at = i;
            break;
        }
        running += size;
        at = i + 1;
    }
    at.clamp(1, count.saturating_sub(1).max(1))
}

fn bad(what: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, what.to_string())
}

fn wrong_type(what: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, what.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_leaf_round_trips() {
        let mut leaf = Leaf::default();
        leaf.insert(b"b", b"2");
        leaf.insert(b"a", b"1");
        leaf.insert(b"c", b"3");
        leaf.next = 42;
        let node = Node::Leaf(leaf.clone());

        let decoded = Node::decode(&node.encode(4096).unwrap()).unwrap();
        assert_eq!(decoded, node);
        // Insertion order does not matter; a leaf is always sorted.
        assert_eq!(decoded.as_leaf().unwrap().entries[0].0, b"a".to_vec());
    }

    #[test]
    fn an_internal_node_round_trips() {
        let internal = Internal { keys: vec![b"m".to_vec()], children: vec![7, 9] };
        let node = Node::Internal(internal);
        assert_eq!(Node::decode(&node.encode(4096).unwrap()).unwrap(), node);
    }

    #[test]
    fn child_for_sends_an_equal_key_right() {
        let internal = Internal { keys: vec![b"m".to_vec()], children: vec![7, 9] };
        assert_eq!(internal.child_for(b"a"), 7);
        // "m" is the first key of the right child, so it must go right.
        assert_eq!(internal.child_for(b"m"), 9);
        assert_eq!(internal.child_for(b"z"), 9);
    }

    #[test]
    fn a_leaf_split_copies_its_separator_up() {
        let mut leaf = Leaf::default();
        for i in 0..10u8 {
            leaf.insert(&[b'a' + i], b"value");
        }
        let mut node = Node::Leaf(leaf);
        let (separator, right) = node.split();
        // The separator is still present in the right leaf - a leaf copies.
        assert_eq!(right.as_leaf().unwrap().entries[0].0, separator);
        assert_eq!(node.len() + right.len(), 10);
    }

    #[test]
    fn an_internal_split_moves_its_separator_up() {
        let internal = Internal {
            keys: (0..9u8).map(|i| vec![b'a' + i]).collect(),
            children: (0..10).collect(),
        };
        let mut node = Node::Internal(internal);
        let (separator, right) = node.split();
        // The separator is in neither child now - an internal node moves.
        assert!(!right.as_internal_keys().contains(&separator));
        assert!(!node.as_internal_keys().contains(&separator));
        assert_eq!(node.len() + right.len() + 1, 9);
    }

    impl Node {
        fn as_internal_keys(&self) -> Vec<Vec<u8>> {
            match self {
                Node::Internal(i) => i.keys.clone(),
                Node::Leaf(_) => Vec::new(),
            }
        }
    }
}
