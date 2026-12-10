// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Key-stable arena with deterministic key allocation. Replaces `slab::Slab`
//! for the catalogs whose keys are committed state.
//!
//! `Slab` recycles keys LIFO from a free list no snapshot carries and it
//! exposes no way to restore, rebuilding it by ascending scan. The next key
//! therefore depended on local delete order, so a replica restored from a
//! snapshot assigned a different key than a live one for the same log entry.
//! Stream and topic keys pack into the consensus group id, making that a
//! different shard owner, consensus group, directory and authorization scope:
//! a silent permanent fork.
//!
//! [`IdSlab::vacant_key`] is the lowest unoccupied key, a pure function of the
//! occupied set, which is exactly what a snapshot carries. Restored and live
//! arenas agree by construction.

use crate::stm::walk::Directed;
use std::collections::BTreeSet;
use std::ops::{Index, IndexMut};
use std::sync::Arc;

/// Arena addressed by stable `usize` keys, allocating the lowest free key.
#[derive(Debug, Clone)]
pub struct IdSlab<T> {
    /// Dense by key; `None` is an unoccupied slot below the high-water mark.
    entries: Vec<Option<T>>,
    len: usize,
    /// Unoccupied keys below `entries.len()`, ascending. A memo so allocation
    /// stays O(log n) instead of scanning. Always derived from `entries`, never
    /// serialized: that is what keeps a restored arena identical to a live one.
    free: BTreeSet<usize>,
}

impl<T> IdSlab<T> {
    #[must_use]
    pub(crate) const fn new() -> Self {
        Self {
            entries: Vec::new(),
            len: 0,
            free: BTreeSet::new(),
        }
    }

    /// How many keys are occupied.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.len
    }

    /// Whether no key is occupied.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Key the next [`Self::insert`] will use: the lowest unoccupied one.
    /// Depends only on the occupied set, so it survives a snapshot round trip.
    /// Callers stamp it into committed state before inserting, which is only
    /// sound because of that.
    #[must_use]
    pub fn vacant_key(&self) -> usize {
        self.free.first().copied().unwrap_or(self.entries.len())
    }

    /// Inserts at [`Self::vacant_key`] and returns that key.
    pub fn insert(&mut self, value: T) -> usize {
        self.len += 1;
        if let Some(key) = self.free.pop_first() {
            self.entries[key] = Some(value);
            return key;
        }
        self.entries.push(Some(value));
        self.entries.len() - 1
    }

    /// Inserts at `key` instead of [`Self::vacant_key`], and returns `false`
    /// without inserting when `key` is occupied. The keys it passes over
    /// above the high-water mark become free, as a rebuild from the same
    /// pairs makes them, so the arena stays a function of its occupied set.
    pub fn insert_at(&mut self, key: usize, value: T) -> bool {
        if self.contains(key) {
            return false;
        }
        if key >= self.entries.len() {
            self.free.extend(self.entries.len()..key);
            self.entries.resize_with(key + 1, || None);
        } else {
            let _: bool = self.free.remove(&key);
        }
        self.entries[key] = Some(value);
        self.len += 1;
        true
    }

    /// Whether `key` is occupied.
    #[must_use]
    pub fn contains(&self, key: usize) -> bool {
        self.get(key).is_some()
    }

    /// The value at `key`, `None` when `key` is unoccupied.
    #[must_use]
    pub fn get(&self, key: usize) -> Option<&T> {
        self.entries.get(key)?.as_ref()
    }

    /// The value at `key` for writing, `None` when `key` is unoccupied.
    pub fn get_mut(&mut self, key: usize) -> Option<&mut T> {
        self.entries.get_mut(key)?.as_mut()
    }

    /// Removes `key`, returning its value, or `None` if it was unoccupied.
    ///
    /// A trailing removal is not truncated: the slot stays in `free` for a later
    /// insert. Truncating would make the high-water mark depend on removal
    /// order, the divergence this type exists to remove.
    pub fn try_remove(&mut self, key: usize) -> Option<T> {
        let value = self.entries.get_mut(key)?.take()?;
        self.len -= 1;
        let _: bool = self.free.insert(key);
        Some(value)
    }

    /// # Panics
    /// If `key` is unoccupied. Mirrors `Slab::remove`.
    #[expect(
        clippy::panic,
        reason = "a caller that removes a key it did not check is a bug, and like `Slab::remove` \
                  this stops the replica before its catalog loses track of a key, while \
                  `try_remove` serves a key that may be free"
    )]
    pub fn remove(&mut self, key: usize) -> T {
        self.try_remove(key)
            .unwrap_or_else(|| panic!("no entry at key {key}"))
    }

    /// Ascending by key.
    #[must_use]
    pub fn iter(&self) -> Iter<'_, T> {
        Iter {
            inner: self.entries.iter().enumerate(),
        }
    }

    /// Ascending by key, from `key` on. The seek costs no scan.
    #[must_use]
    pub fn iter_from(&self, key: usize) -> Iter<'_, T> {
        let mut inner = self.entries.iter().enumerate();
        if let Some(skipped) = key.checked_sub(1) {
            let _: Option<(usize, &Option<T>)> = inner.nth(skipped);
        }
        Iter { inner }
    }

    /// Every slot from `key` on, ascending by key, `None` for an unoccupied
    /// one. A walk that must bound the slots it reads uses this:
    /// [`Self::iter_from`] passes any run of unoccupied slots in one step.
    pub fn slots_from(&self, key: usize) -> impl Iterator<Item = (usize, Option<&T>)> {
        self.entries
            .iter()
            .enumerate()
            .skip(key)
            .map(|(key, slot)| (key, slot.as_ref()))
    }

    /// Occupied keys below `key`, ascending; `.rev()` walks them descending.
    #[must_use]
    pub fn iter_before(&self, key: usize) -> Iter<'_, T> {
        Iter {
            inner: self.entries[..key.min(self.entries.len())]
                .iter()
                .enumerate(),
        }
    }

    /// Occupied entries after `after` in one direction. An id page walks this.
    #[must_use]
    pub fn walk(&self, after: Option<usize>, descending: bool) -> Directed<Iter<'_, T>> {
        let iter = match after {
            None => self.iter(),
            Some(key) if descending => self.iter_before(key),
            Some(key) => self.iter_from(key.saturating_add(1)),
        };
        Directed::new(iter, descending)
    }

    /// Ascending by key.
    pub fn iter_mut(&mut self) -> IterMut<'_, T> {
        IterMut {
            inner: self.entries.iter_mut().enumerate(),
        }
    }
}

impl<T: Clone> IdSlab<Arc<T>> {
    /// The value at `key` for writing, copied first when another holder, such
    /// as a checkpoint capture, shares it. Call it only once the write is
    /// certain: a write that changes nothing still pays the copy.
    pub fn make_mut(&mut self, key: usize) -> Option<&mut T> {
        self.get_mut(key).map(Arc::make_mut)
    }
}

/// Named rather than `impl Iterator` so `IntoIterator` can name it without
/// boxing. These run on per-request metadata reads.
pub struct Iter<'a, T> {
    inner: std::iter::Enumerate<std::slice::Iter<'a, Option<T>>>,
}

impl<'a, T> Iterator for Iter<'a, T> {
    type Item = (usize, &'a T);

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let (key, slot) = self.inner.next()?;
            if let Some(value) = slot {
                return Some((key, value));
            }
        }
    }
}

impl<T> DoubleEndedIterator for Iter<'_, T> {
    fn next_back(&mut self) -> Option<Self::Item> {
        loop {
            let (key, slot) = self.inner.next_back()?;
            if let Some(value) = slot {
                return Some((key, value));
            }
        }
    }
}

/// Occupied entries for writing, ascending by key. Named for the same reason
/// as [`Iter`].
pub struct IterMut<'a, T> {
    inner: std::iter::Enumerate<std::slice::IterMut<'a, Option<T>>>,
}

impl<'a, T> Iterator for IterMut<'a, T> {
    type Item = (usize, &'a mut T);

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let (key, slot) = self.inner.next()?;
            if let Some(value) = slot {
                return Some((key, value));
            }
        }
    }
}

/// Owned occupied entries, ascending by key. Named for the same reason as
/// [`Iter`].
pub struct IntoIter<T> {
    inner: std::iter::Enumerate<std::vec::IntoIter<Option<T>>>,
}

impl<T> Iterator for IntoIter<T> {
    type Item = (usize, T);

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let (key, slot) = self.inner.next()?;
            if let Some(value) = slot {
                return Some((key, value));
            }
        }
    }
}

impl<T> Default for IdSlab<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> Index<usize> for IdSlab<T> {
    type Output = T;

    #[expect(
        clippy::panic,
        reason = "`Index` cannot report a miss, so like `Vec` and `Slab` it panics on a key \
                  the caller did not check, while `get` serves a key that may be free"
    )]
    fn index(&self, key: usize) -> &Self::Output {
        self.get(key)
            .unwrap_or_else(|| panic!("no entry at key {key}"))
    }
}

impl<T> IndexMut<usize> for IdSlab<T> {
    #[expect(
        clippy::panic,
        reason = "`IndexMut` cannot report a miss, so like `Vec` and `Slab` it panics on a key \
                  the caller did not check, while `get_mut` serves a key that may be free"
    )]
    fn index_mut(&mut self, key: usize) -> &mut Self::Output {
        self.get_mut(key)
            .unwrap_or_else(|| panic!("no entry at key {key}"))
    }
}

/// Rebuilds from `(key, value)` pairs, the shape every snapshot stores.
///
/// The high-water mark becomes one past the largest key, and every gap below it
/// becomes free. Both derive from the pairs alone, so the same pairs always
/// yield the same [`IdSlab::vacant_key`]. Duplicate keys keep the last value.
impl<T> FromIterator<(usize, T)> for IdSlab<T> {
    fn from_iter<I: IntoIterator<Item = (usize, T)>>(iter: I) -> Self {
        let mut slab = Self::new();
        for (key, value) in iter {
            if key >= slab.entries.len() {
                slab.entries.resize_with(key + 1, || None);
            }
            if slab.entries[key].replace(value).is_none() {
                slab.len += 1;
            }
        }
        slab.free = (0..slab.entries.len())
            .filter(|&key| slab.entries[key].is_none())
            .collect();
        slab
    }
}

impl<'a, T> IntoIterator for &'a IdSlab<T> {
    type Item = (usize, &'a T);
    type IntoIter = Iter<'a, T>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

impl<'a, T> IntoIterator for &'a mut IdSlab<T> {
    type Item = (usize, &'a mut T);
    type IntoIter = IterMut<'a, T>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter_mut()
    }
}

impl<T> IntoIterator for IdSlab<T> {
    type Item = (usize, T);
    type IntoIter = IntoIter<T>;

    fn into_iter(self) -> Self::IntoIter {
        IntoIter {
            inner: self.entries.into_iter().enumerate(),
        }
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    reason = "test code discards the results that it does not assert on"
)]
mod tests {
    use super::IdSlab;

    #[test]
    fn given_gaps_when_iterating_from_a_key_should_yield_occupied_keys_from_it() {
        let mut slab: IdSlab<char> = IdSlab::new();
        for value in ['a', 'b', 'c', 'd'] {
            slab.insert(value);
        }
        slab.remove(2);

        let keys = |from| slab.iter_from(from).map(|(key, _)| key).collect::<Vec<_>>();

        assert_eq!(keys(0), [0, 1, 3]);
        assert_eq!(keys(2), [3]);
        assert_eq!(keys(3), [3]);
        assert_eq!(keys(4), [] as [usize; 0]);
        assert_eq!(keys(usize::MAX), [] as [usize; 0]);
    }

    #[test]
    fn given_gaps_when_reading_slots_from_a_key_should_yield_unoccupied_slots_too() {
        let mut slab: IdSlab<char> = IdSlab::new();
        for value in ['a', 'b', 'c', 'd'] {
            slab.insert(value);
        }
        slab.remove(1);
        slab.remove(3);

        let slots = |from| {
            slab.slots_from(from)
                .map(|(key, slot)| (key, slot.copied()))
                .collect::<Vec<_>>()
        };

        assert_eq!(
            slots(0),
            [(0, Some('a')), (1, None), (2, Some('c')), (3, None)]
        );
        assert_eq!(slots(3), [(3, None)]);
        assert_eq!(slots(4), []);
        assert_eq!(slots(usize::MAX), []);
    }

    #[test]
    fn given_gaps_when_walking_after_a_key_should_yield_occupied_keys_past_it_in_both_directions() {
        let mut slab: IdSlab<char> = IdSlab::new();
        for value in ['a', 'b', 'c', 'd', 'e', 'f'] {
            slab.insert(value);
        }
        slab.remove(0);
        slab.remove(3);

        let walk = |after, descending| {
            slab.walk(after, descending)
                .map(|(key, _)| key)
                .collect::<Vec<_>>()
        };

        assert_eq!(walk(None, false), [1, 2, 4, 5]);
        assert_eq!(walk(None, true), [5, 4, 2, 1]);
        assert_eq!(walk(Some(3), false), [4, 5], "a vacant key still splits");
        assert_eq!(walk(Some(3), true), [2, 1]);
        assert_eq!(walk(Some(1), true), [] as [usize; 0]);
        assert_eq!(walk(Some(5), false), [] as [usize; 0]);
        assert_eq!(walk(Some(usize::MAX), false), [] as [usize; 0]);
        assert_eq!(walk(Some(usize::MAX), true), [5, 4, 2, 1]);
        for after in 0..8 {
            let mut ascending = walk(Some(after), false);
            ascending.extend(walk(Some(after), true));
            ascending.extend(slab.get(after).map(|_| after));
            ascending.sort_unstable();
            assert_eq!(ascending, walk(None, false), "after {after}");
        }
    }

    /// The property the type exists for. `Slab` fails it: LIFO reuse makes the
    /// head depend on delete order while a rebuild scans ascending, so
    /// descending deletes diverge.
    #[test]
    fn given_any_delete_order_when_rebuilding_should_keep_vacant_key() {
        for order in [[1, 0], [0, 1]] {
            let mut slab: IdSlab<char> = IdSlab::new();
            for value in ['a', 'b', 'c'] {
                slab.insert(value);
            }
            for key in order {
                slab.remove(key);
            }
            let before = slab.vacant_key();

            let rebuilt: IdSlab<char> = slab
                .iter()
                .map(|(key, value)| (key, *value))
                .collect::<Vec<_>>()
                .into_iter()
                .collect();

            assert_eq!(
                rebuilt.vacant_key(),
                before,
                "delete order {order:?} must not survive a rebuild"
            );
        }
    }

    #[test]
    fn given_a_hole_when_inserting_should_take_the_lowest_key() {
        let mut slab: IdSlab<char> = IdSlab::new();
        for value in ['a', 'b', 'c'] {
            slab.insert(value);
        }
        slab.remove(2);
        slab.remove(0);

        assert_eq!(slab.vacant_key(), 0);
        assert_eq!(slab.insert('d'), 0);
        assert_eq!(slab.insert('e'), 2);
        assert_eq!(slab.insert('f'), 3, "then extends past the high-water mark");
        assert_eq!(slab.len(), 4);
    }

    /// A trailing removal must not shrink the high-water mark, or it would
    /// again depend on removal order.
    #[test]
    fn given_a_trailing_removal_when_inserting_should_refill_the_slot() {
        let mut slab: IdSlab<char> = IdSlab::new();
        for value in ['a', 'b'] {
            slab.insert(value);
        }
        slab.remove(1);

        assert_eq!(slab.vacant_key(), 1);
        assert_eq!(slab.insert('c'), 1);
    }

    #[test]
    fn given_a_chosen_key_when_inserting_at_it_should_match_a_rebuild_of_the_same_pairs() {
        let mut slab: IdSlab<char> = IdSlab::new();
        slab.insert('a');

        assert!(slab.insert_at(4, 'e'));
        assert!(slab.insert_at(2, 'c'));
        assert!(!slab.insert_at(4, 'x'), "an occupied key is refused");

        let rebuilt: IdSlab<char> = [(0, 'a'), (2, 'c'), (4, 'e')].into_iter().collect();
        assert_eq!(slab.len(), rebuilt.len());
        assert_eq!(slab.get(4), Some(&'e'));
        assert_eq!(slab.vacant_key(), rebuilt.vacant_key());
        assert_eq!(slab.insert('b'), 1);
        assert_eq!(slab.insert('d'), 3);
        assert_eq!(slab.insert('f'), 5);
    }

    #[test]
    fn given_removed_keys_when_reading_should_report_absent() {
        let mut slab: IdSlab<char> = IdSlab::new();
        let key = slab.insert('a');
        assert_eq!(slab.get(key), Some(&'a'));

        assert_eq!(slab.remove(key), 'a');
        assert!(!slab.contains(key));
        assert_eq!(slab.get(key), None);
        assert_eq!(slab.try_remove(key), None);
        assert!(slab.is_empty());
    }

    #[test]
    fn given_holes_when_iterating_should_yield_ascending_occupied_keys() {
        let mut slab: IdSlab<char> = IdSlab::new();
        for value in ['a', 'b', 'c', 'd'] {
            slab.insert(value);
        }
        slab.remove(2);
        slab.remove(0);

        let seen: Vec<(usize, char)> = slab.iter().map(|(key, value)| (key, *value)).collect();
        assert_eq!(seen, vec![(1, 'b'), (3, 'd')]);
        assert_eq!(
            slab.into_iter().collect::<Vec<_>>(),
            [(1, 'b'), (3, 'd')],
            "an owned walk must yield the same entries"
        );
    }
}
