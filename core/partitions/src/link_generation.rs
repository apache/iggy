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

//! The link generation that a store of a peer's position names.

/// The highest revision that the owner generation of a store names. Below
/// `u32::MAX`, so that no owner generation is the one of an import.
const OWNER_REVISION_MAX: u64 = u32::MAX as u64 - 1;

/// The generation of the link that stores a peer's position in an external group.
///
/// It is the revision that the shadow partition was created at, which is its
/// incarnation, then the view in which the storing replica leads its log.
/// Generations order by the revision first, so a shadow topic replaced by a
/// newer one stores in a higher generation whatever its view.
///
/// A recovered shadow partition takes a revision in microseconds, which the
/// 32 bits of a revision in [`Self::owner_generation`] cannot hold, so a
/// store carries the full revision after its body as well.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct LinkGeneration {
    /// The `created_revision` of the shadow partition.
    pub revision: u64,
    /// The view in which the storing replica leads the shadow partition.
    pub view: u32,
}

impl LinkGeneration {
    /// No generation, which every store names that is not one of a link on
    /// client protocol 0.12.8 or later.
    pub const NONE: Self = Self {
        revision: 0,
        view: 0,
    };

    /// Bytes of [`Self::to_le_bytes`].
    pub const ENCODED_SIZE: usize = size_of::<u64>() + size_of::<u32>();

    /// The generation that a store names with `owner_generation` in its
    /// header and `revision` after its body. A store without the revision
    /// names the one that the owner generation holds, and a zero owner
    /// generation names none, whatever follows the body.
    #[must_use]
    #[expect(
        clippy::cast_possible_truncation,
        reason = "the low 32 bits of an owner generation are the view"
    )]
    pub const fn of_store(owner_generation: u64, revision: Option<u64>) -> Self {
        if owner_generation == 0 {
            return Self::NONE;
        }
        Self {
            revision: match revision {
                Some(revision) => revision,
                None => owner_generation >> 32,
            },
            view: owner_generation as u32,
        }
    }

    /// The owner generation that a store of this generation names in its
    /// header: the revision, at most `u32::MAX - 1`, then the view.
    #[must_use]
    pub const fn owner_generation(self) -> u64 {
        let revision = if self.revision < OWNER_REVISION_MAX {
            self.revision
        } else {
            OWNER_REVISION_MAX
        };
        (revision << 32) | self.view as u64
    }

    /// Whether this is [`Self::NONE`].
    #[must_use]
    pub const fn is_none(self) -> bool {
        self.revision == 0 && self.view == 0
    }

    /// `[revision u64][view u32]`, little-endian.
    #[must_use]
    pub fn to_le_bytes(self) -> [u8; Self::ENCODED_SIZE] {
        let mut bytes = [0u8; Self::ENCODED_SIZE];
        bytes[..size_of::<u64>()].copy_from_slice(&self.revision.to_le_bytes());
        bytes[size_of::<u64>()..].copy_from_slice(&self.view.to_le_bytes());
        bytes
    }

    /// The generation of [`Self::to_le_bytes`].
    #[must_use]
    pub const fn from_le_bytes(bytes: [u8; Self::ENCODED_SIZE]) -> Self {
        let (revision, view) = bytes.split_at(size_of::<u64>());
        let mut revision_bytes = [0u8; size_of::<u64>()];
        revision_bytes.copy_from_slice(revision);
        let mut view_bytes = [0u8; size_of::<u32>()];
        view_bytes.copy_from_slice(view);
        Self {
            revision: u64::from_le_bytes(revision_bytes),
            view: u32::from_le_bytes(view_bytes),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A revision that a recovery gives, in microseconds since the Unix
    /// epoch.
    const RECOVERED: u64 = 1_766_900_000_000_000;

    #[test]
    fn given_revisions_past_32_bits_when_ordering_should_order_by_the_revision_before_the_view() {
        let replaced = LinkGeneration {
            revision: RECOVERED,
            view: 9,
        };
        let replacement = LinkGeneration {
            revision: RECOVERED + 1,
            view: 0,
        };

        assert!(replaced < replacement);
        assert_eq!(
            replaced.owner_generation() >> 32,
            replacement.owner_generation() >> 32,
            "the header alone cannot tell the two apart"
        );
    }

    #[test]
    fn given_a_store_when_naming_its_generation_should_take_the_revision_after_the_body_over_the_header()
     {
        let generation = LinkGeneration {
            revision: RECOVERED,
            view: 4,
        };

        assert_eq!(
            LinkGeneration::of_store(generation.owner_generation(), Some(RECOVERED)),
            generation
        );
        assert_eq!(
            LinkGeneration::of_store((7 << 32) | 4, None),
            LinkGeneration {
                revision: 7,
                view: 4
            }
        );
        assert_eq!(
            LinkGeneration::of_store(0, Some(RECOVERED)),
            LinkGeneration::NONE
        );
        assert_ne!(generation.owner_generation(), u64::MAX);
    }

    #[test]
    fn given_a_generation_when_encoded_should_decode_the_same_pair() {
        let generation = LinkGeneration {
            revision: RECOVERED,
            view: 0x0102_0304,
        };

        let bytes = generation.to_le_bytes();

        assert_eq!(&bytes[8..], &[4, 3, 2, 1]);
        assert_eq!(LinkGeneration::from_le_bytes(bytes), generation);
    }
}
