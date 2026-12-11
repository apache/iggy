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

//! The stream arena, with the metadata op of the last write to each key.
//!
//! A checkpoint writes only the streams written after the checkpoint before
//! it, and the stamps are how it finds them. A stamp is the op of the commit
//! that wrote the key, so both copies of the state of one node hold the same
//! stamps. A key that a snapshot restored has none, so the stamps of two
//! replicas differ, and nothing compares them across replicas.
//!
//! No commit has op 0. Only a seed or a test writes with op 0. Such a write
//! gets the highest stamp, so every checkpoint writes its key.

use crate::stm::id_slab::{IdSlab, Iter};
use std::ops::Deref;
use std::sync::Arc;

/// The op of a write that no commit makes. No commit has op 0, so only a seed
/// or a test passes it.
pub const WITHOUT_OP: u64 = 0;

/// The stamp of a write that carries op 0. It is above every floor, so every
/// checkpoint writes the key until a commit with a real op writes it again.
const WRITTEN_WITHOUT_OP: u64 = u64::MAX;

/// An [`IdSlab`] of shared values whose every write records its metadata op.
/// A write that carries op 0 records the highest stamp in its place.
///
/// Reads go through `Deref`. There is no `DerefMut` on purpose: the four write
/// methods here are the only way to change a key, so no write can skip its
/// stamp, and a checkpoint that trusts the stamps misses no change.
#[derive(Debug, Clone)]
pub struct StampedSlab<T> {
    slab: IdSlab<Arc<T>>,
    /// The stamp of the last write to each key, kept for a key that is free
    /// now so that a checkpoint sees the removal. A key past the end, like a
    /// key at 0, was not written since the slab was built. No write leaves 0.
    written_at: Vec<u64>,
}

impl<T> StampedSlab<T> {
    #[must_use]
    pub(crate) const fn new() -> Self {
        Self {
            slab: IdSlab::new(),
            written_at: Vec::new(),
        }
    }

    /// `Deref` is not callable in a `const fn`, and a `const` caller counts the
    /// streams.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.slab.len()
    }

    /// Whether no key is occupied.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.slab.is_empty()
    }

    /// [`IdSlab::insert`], stamped with `op`.
    pub fn insert(&mut self, value: Arc<T>, op: u64) -> usize {
        let key = self.slab.insert(value);
        self.stamp(key, op);
        key
    }

    /// [`IdSlab::insert_at`], stamped with `op` when it inserts.
    pub fn insert_at(&mut self, key: usize, value: Arc<T>, op: u64) -> bool {
        let inserted = self.slab.insert_at(key, value);
        if inserted {
            self.stamp(key, op);
        }
        inserted
    }

    /// [`IdSlab::remove`], stamped with `op`.
    ///
    /// # Panics
    /// If `key` is unoccupied.
    pub fn remove(&mut self, key: usize, op: u64) -> Arc<T> {
        let removed = self.slab.remove(key);
        self.stamp(key, op);
        removed
    }

    /// Every key written after `floor`, ascending, with `None` for a key that
    /// is free now.
    pub fn written_after(&self, floor: u64) -> impl Iterator<Item = (usize, Option<&Arc<T>>)> {
        self.written_at
            .iter()
            .enumerate()
            .filter(move |&(_, &op)| op > floor)
            .map(|(key, _)| (key, self.slab.get(key)))
    }

    fn stamp(&mut self, key: usize, op: u64) {
        if key >= self.written_at.len() {
            self.written_at.resize(key + 1, 0);
        }
        self.written_at[key] = if op == WITHOUT_OP {
            WRITTEN_WITHOUT_OP
        } else {
            op
        };
    }
}

impl<T: Clone> StampedSlab<T> {
    /// [`IdSlab::make_mut`], stamped with `op` when `key` is occupied.
    pub fn make_mut(&mut self, key: usize, op: u64) -> Option<&mut T> {
        if self.slab.contains(key) {
            self.stamp(key, op);
        }
        self.slab.make_mut(key)
    }
}

impl<T> Default for StampedSlab<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> Deref for StampedSlab<T> {
    type Target = IdSlab<Arc<T>>;

    fn deref(&self) -> &Self::Target {
        &self.slab
    }
}

/// Rebuilds from the pairs of a snapshot. No key carries a stamp: the snapshot
/// already holds every one of them.
impl<T> FromIterator<(usize, Arc<T>)> for StampedSlab<T> {
    fn from_iter<I: IntoIterator<Item = (usize, Arc<T>)>>(iter: I) -> Self {
        Self {
            slab: iter.into_iter().collect(),
            written_at: Vec::new(),
        }
    }
}

impl<'a, T> IntoIterator for &'a StampedSlab<T> {
    type Item = (usize, &'a Arc<T>);
    type IntoIter = Iter<'a, Arc<T>>;

    fn into_iter(self) -> Self::IntoIter {
        self.slab.iter()
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    reason = "test code discards the results that it does not assert on"
)]
mod tests {
    use super::*;

    fn written(slab: &StampedSlab<&'static str>, floor: u64) -> Vec<(usize, Option<&'static str>)> {
        slab.written_after(floor)
            .map(|(key, value)| (key, value.map(|value| **value)))
            .collect()
    }

    #[test]
    fn given_writes_at_several_ops_when_asking_after_a_floor_should_yield_only_later_keys() {
        let mut slab = StampedSlab::new();
        slab.insert(Arc::new("a"), 1);
        slab.insert(Arc::new("b"), 2);
        slab.insert(Arc::new("c"), 3);
        *slab.make_mut(0, 4).unwrap() = "a2";

        assert_eq!(written(&slab, 2), [(0, Some("a2")), (2, Some("c"))]);
        assert_eq!(written(&slab, 4), []);
    }

    #[test]
    fn given_a_removed_key_when_asking_after_a_floor_should_yield_it_as_free() {
        let mut slab = StampedSlab::new();
        slab.insert(Arc::new("a"), 1);
        slab.insert(Arc::new("b"), 2);
        slab.remove(0, 3);

        assert_eq!(written(&slab, 2), [(0, None)]);
    }

    #[test]
    fn given_a_removed_key_when_a_later_op_takes_it_again_should_yield_the_new_value() {
        let mut slab = StampedSlab::new();
        slab.insert(Arc::new("a"), 1);
        slab.remove(0, 2);
        assert_eq!(slab.insert(Arc::new("b"), 3), 0);

        assert_eq!(written(&slab, 1), [(0, Some("b"))]);
    }

    #[test]
    fn given_a_chosen_key_when_inserting_at_it_should_stamp_only_an_insert_that_happens() {
        let mut slab = StampedSlab::new();
        assert!(slab.insert_at(3, Arc::new("d"), 5));
        assert!(!slab.insert_at(3, Arc::new("other"), 9));

        assert_eq!(written(&slab, 0), [(3, Some("d"))]);
        assert_eq!(written(&slab, 5), []);
    }

    #[test]
    fn given_a_free_key_when_making_it_mutable_should_not_stamp_it() {
        let mut slab = StampedSlab::<&'static str>::new();
        slab.insert(Arc::new("a"), 1);

        assert!(slab.make_mut(7, 2).is_none());
        assert_eq!(written(&slab, 1), []);
    }

    #[test]
    fn given_snapshot_pairs_when_rebuilding_should_carry_no_stamp() {
        let mut slab: StampedSlab<&'static str> = [(0, Arc::new("a")), (4, Arc::new("e"))]
            .into_iter()
            .collect();

        assert_eq!(written(&slab, 0), []);
        assert_eq!(slab.vacant_key(), 1);

        *slab.make_mut(4, 10).unwrap() = "e2";
        assert_eq!(written(&slab, 0), [(4, Some("e2"))]);
    }

    /// Floors from the lowest one to the highest op a commit can have.
    const FLOORS: [u64; 3] = [0, 7, u64::MAX - 1];

    #[test]
    fn given_a_key_written_with_op_zero_when_asking_after_any_floor_should_yield_it() {
        let mut slab = StampedSlab::new();
        slab.insert(Arc::new("a"), WITHOUT_OP);
        assert!(slab.insert_at(2, Arc::new("c"), WITHOUT_OP));
        slab.insert(Arc::new("b"), 3);
        *slab.make_mut(1, WITHOUT_OP).unwrap() = "b2";

        for floor in FLOORS {
            assert_eq!(
                written(&slab, floor),
                [(0, Some("a")), (1, Some("b2")), (2, Some("c"))],
                "floor {floor}"
            );
        }
    }

    #[test]
    fn given_a_key_written_with_op_zero_when_a_real_op_writes_it_again_should_take_that_op() {
        const REAL_OP: u64 = 5;
        let mut slab = StampedSlab::new();
        slab.insert(Arc::new("a"), WITHOUT_OP);

        *slab.make_mut(0, REAL_OP).unwrap() = "a2";

        assert_eq!(written(&slab, REAL_OP - 1), [(0, Some("a2"))]);
        assert_eq!(written(&slab, REAL_OP), []);
    }

    #[test]
    fn given_a_key_removed_with_op_zero_when_asking_after_any_floor_should_yield_it_as_free() {
        let mut slab = StampedSlab::new();
        slab.insert(Arc::new("a"), 1);
        slab.remove(0, WITHOUT_OP);

        for floor in FLOORS {
            assert_eq!(written(&slab, floor), [(0, None)], "floor {floor}");
        }
    }

    #[test]
    fn given_a_shared_value_when_making_it_mutable_should_leave_the_other_holder_unchanged() {
        let mut slab = StampedSlab::new();
        slab.insert(Arc::new("a"), 1);
        let captured = Arc::clone(&slab[0]);

        *slab.make_mut(0, 2).unwrap() = "a2";

        assert_eq!(*captured, "a");
        assert_eq!(*slab[0], "a2");
    }
}
