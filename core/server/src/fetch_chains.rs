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

//! The chains of `FetchMessages` reads that one connection keeps for one
//! partition. A target that starts with `chain_from` reads from its offset,
//! and one that starts with `chain_after` reads from where the read before
//! it in the chain ended, once that one answered. A client can so keep
//! several reads of a partition waiting at once and still read each message
//! once: the read after an answer already waits at the end of that answer.
//!
//! The chain follows the order in which the fetches reach this shard. A
//! client checks each answer against the start it expects, because nothing
//! here proves that order to it.

use ahash::AHashMap;
use futures::FutureExt;
use futures::channel::oneshot;
use futures::future::Shared;
use server_common::sharding::IggyNamespace;
use std::fmt;

/// The partitions past which a connection forgets the chains that no read
/// waits on. A read after a forgotten chain reads from its own offset.
const MAX_CHAINS_PER_CONNECTION: usize = 4096;

/// How many new partitions a connection whose chains all wait on reads
/// leaves without a chain before it looks for settled ones again, so that
/// a full map costs no scan on every link.
const LINKS_BETWEEN_PRUNES: usize = MAX_CHAINS_PER_CONNECTION / 16;

/// Where a read of a chain ends, which is where the read after it starts.
#[derive(Clone)]
pub struct ChainEnd(Shared<oneshot::Receiver<Settled>>);

#[derive(Clone)]
enum Settled {
    At(u64),
    /// The read took nothing of the partition: it ends where the read
    /// before it ended, and not below `floor`.
    After {
        floor: u64,
        previous: ChainEnd,
    },
}

impl ChainEnd {
    /// The offset the chain continues at, not below `floor`.
    pub async fn resolve(self, floor: u64) -> u64 {
        let mut floor = floor;
        let mut link = self;
        loop {
            match link.0.await {
                Ok(Settled::At(end)) => return end.max(floor),
                Ok(Settled::After {
                    floor: earlier,
                    previous,
                }) => {
                    floor = floor.max(earlier);
                    link = previous;
                }
                // Every ticket settles when it drops, so this is a read that
                // never registered: nothing is known past `floor`.
                Err(_) => return floor,
            }
        }
    }

    /// What the read settled to, once its ticket sent it. `Shared::peek`
    /// sees a value only after some clone polled the future, and nothing
    /// polls the last read of a chain while it waits in the map.
    fn settled(&self) -> Option<Result<Settled, oneshot::Canceled>> {
        self.0.clone().now_or_never()
    }

    fn is_settled(&self) -> bool {
        self.settled().is_some()
    }
}

/// Settle a read that took nothing after `previous`, without a link to a
/// read that already settled, so that a run of reads that took nothing
/// holds no list of links.
fn settled_after(floor: u64, previous: ChainEnd) -> Settled {
    let mut floor = floor;
    let mut previous = previous;
    loop {
        match previous.settled() {
            None => return Settled::After { floor, previous },
            Some(Err(_)) => return Settled::At(floor),
            Some(Ok(Settled::At(end))) => return Settled::At(end.max(floor)),
            Some(Ok(Settled::After {
                floor: earlier,
                previous: before,
            })) => {
                floor = floor.max(earlier);
                previous = before;
            }
        }
    }
}

/// The last read of each chain of one connection.
#[derive(Default, Clone)]
pub struct FetchChains {
    tails: AHashMap<IggyNamespace, ChainEnd>,
    /// New partitions to leave without a chain before the next look for
    /// settled chains.
    unchained_left: usize,
}

impl fmt::Debug for FetchChains {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FetchChains")
            .field("chains", &self.tails.len())
            .field("unchained_left", &self.unchained_left)
            .finish()
    }
}

impl FetchChains {
    /// Make a read of `namespace` the last of its chain. With `after`, it
    /// continues the chain and gets the end of the read before it, if any.
    /// A partition that finds every chain of a full map waiting on a read
    /// gets no chain: its reads start at their own offsets.
    pub fn link(&mut self, namespace: IggyNamespace, after: bool) -> ChainLink {
        let (sender, receiver) = oneshot::channel();
        let unchained = ChainLink {
            previous: None,
            sender: Some(sender),
        };
        if !self.tails.contains_key(&namespace) && !self.make_room() {
            return unchained;
        }
        let previous = self.tails.insert(namespace, ChainEnd(receiver.shared()));
        ChainLink {
            previous: previous.filter(|_| after),
            ..unchained
        }
    }

    /// Whether the map takes one more chain, after it forgets the settled
    /// ones when it is full.
    fn make_room(&mut self) -> bool {
        if self.tails.len() < MAX_CHAINS_PER_CONNECTION {
            return true;
        }
        if self.unchained_left > 0 {
            self.unchained_left -= 1;
            return false;
        }
        self.tails.retain(|_, tail| !tail.is_settled());
        if self.tails.len() < MAX_CHAINS_PER_CONNECTION {
            return true;
        }
        self.unchained_left = LINKS_BETWEEN_PRUNES;
        false
    }
}

/// One read's place in its chain. It settles where the read ended when it
/// drops, also when the fetch failed or was cancelled.
pub struct ChainLink {
    previous: Option<ChainEnd>,
    sender: Option<oneshot::Sender<Settled>>,
}

/// A chained target of one fetch.
pub struct ChainTicket {
    pub partition_id: u32,
    /// The offset of the target: where it starts without a read before it,
    /// and the least it starts at.
    pub floor: u64,
    /// Where the read starts, once known.
    pub start: Option<u64>,
    link: ChainLink,
}

impl ChainTicket {
    pub const fn new(partition_id: u32, floor: u64, link: ChainLink) -> Self {
        Self {
            partition_id,
            floor,
            start: None,
            link,
        }
    }

    /// The end of the read before this one, `None` when it starts at its
    /// own offset.
    pub fn previous(&self) -> Option<ChainEnd> {
        self.link.previous.clone()
    }

    /// The read answered for its partition with a section that read up to
    /// `next_offset`, or with none (`None`): the next read of the chain
    /// starts there, or where this one started.
    pub fn settle(&mut self, next_offset: Option<u64>) {
        let settled = match (next_offset, self.start) {
            (Some(next_offset), Some(start)) => Settled::At(next_offset.max(start)),
            _ => self.unread(),
        };
        if let Some(sender) = self.link.sender.take() {
            let _: Option<Settled> = sender.send(settled).err();
        }
    }

    fn unread(&self) -> Settled {
        match (self.start, &self.link.previous) {
            (Some(start), _) => Settled::At(start),
            (None, Some(previous)) => settled_after(self.floor, previous.clone()),
            (None, None) => Settled::At(self.floor),
        }
    }
}

impl Drop for ChainTicket {
    fn drop(&mut self) {
        if let Some(sender) = self.link.sender.take() {
            let _: Option<Settled> = sender.send(self.unread()).err();
        }
    }
}

#[cfg(test)]
#[expect(
    clippy::shadow_unrelated,
    reason = "test code reuses names or discards results it does not assert on"
)]
mod tests {
    use super::*;
    use futures::executor::block_on;

    const NAMESPACE: u64 = 7;

    fn namespace() -> IggyNamespace {
        IggyNamespace::from_raw(NAMESPACE)
    }

    fn ticket(chains: &mut FetchChains, after: bool, floor: u64) -> ChainTicket {
        ChainTicket::new(1, floor, chains.link(namespace(), after))
    }

    fn started(chains: &mut FetchChains, after: bool, floor: u64) -> ChainTicket {
        let mut ticket = ticket(chains, after, floor);
        let start = ticket
            .previous()
            .map_or(floor, |previous| block_on(previous.resolve(floor)));
        ticket.start = Some(start);
        ticket
    }

    #[test]
    fn given_a_read_after_one_that_answered_when_resolved_should_start_at_its_end() {
        let mut chains = FetchChains::default();
        let mut first = started(&mut chains, false, 10);
        let second = ticket(&mut chains, true, 10);
        first.settle(Some(14));
        let previous = second
            .previous()
            .expect("the second read follows the first");
        assert_eq!(block_on(previous.resolve(10)), 14);
    }

    #[test]
    fn given_a_chain_from_read_when_linked_should_not_wait_for_the_reads_before_it() {
        let mut chains = FetchChains::default();
        let _first = ticket(&mut chains, false, 10);
        let restart = ticket(&mut chains, false, 3);
        assert!(restart.previous().is_none());
    }

    #[test]
    fn given_reads_that_took_nothing_when_resolved_should_continue_at_the_last_end() {
        let mut chains = FetchChains::default();
        let mut first = started(&mut chains, false, 10);
        let second = ticket(&mut chains, true, 10);
        // The second read gave up waiting for the first and read nothing.
        drop(second);
        let mut third = ticket(&mut chains, true, 10);
        first.settle(Some(12));
        let previous = third.previous().expect("the third read follows the second");
        assert_eq!(block_on(previous.resolve(10)), 12);
        third.start = Some(12);
        third.settle(None);
        let fourth = ticket(&mut chains, true, 11);
        let previous = fourth
            .previous()
            .expect("the fourth read follows the third");
        assert_eq!(block_on(previous.resolve(11)), 12);
    }

    #[test]
    fn given_a_read_that_failed_when_dropped_should_hand_its_start_on() {
        let mut chains = FetchChains::default();
        let first = started(&mut chains, false, 10);
        let second = ticket(&mut chains, true, 8);
        drop(first);
        let previous = second
            .previous()
            .expect("the second read follows the first");
        assert_eq!(block_on(previous.resolve(8)), 10);
    }

    fn fill(chains: &mut FetchChains, count: usize) -> Vec<ChainTicket> {
        (0..count)
            .map(|index| {
                let namespace = IggyNamespace::from_raw(1_000 + index as u64);
                let mut ticket = ChainTicket::new(1, 0, chains.link(namespace, false));
                ticket.start = Some(0);
                ticket
            })
            .collect()
    }

    #[test]
    fn given_a_full_map_of_settled_chains_nobody_polled_when_a_new_partition_links_should_forget_them()
     {
        let mut chains = FetchChains::default();
        let mut tickets = fill(&mut chains, MAX_CHAINS_PER_CONNECTION);
        for ticket in &mut tickets {
            ticket.settle(Some(5));
        }

        let _new = ticket(&mut chains, false, 10);

        assert_eq!(chains.tails.len(), 1);
        assert!(chains.tails.contains_key(&namespace()));
    }

    #[test]
    fn given_a_full_map_of_waiting_chains_when_new_partitions_link_should_stay_bounded_and_chain_none_of_them()
     {
        let mut chains = FetchChains::default();
        let _waiting = fill(&mut chains, MAX_CHAINS_PER_CONNECTION);

        let first = ticket(&mut chains, false, 10);
        let second = ticket(&mut chains, true, 10);
        let more: Vec<ChainLink> = (0..LINKS_BETWEEN_PRUNES * 2)
            .map(|index| chains.link(IggyNamespace::from_raw(100_000 + index as u64), true))
            .collect();

        assert_eq!(chains.tails.len(), MAX_CHAINS_PER_CONNECTION);
        assert!(!chains.tails.contains_key(&namespace()));
        assert!(second.previous().is_none());
        assert!(more.iter().all(|link| link.previous.is_none()));
        drop(first);
    }

    #[test]
    fn given_an_end_below_the_floor_when_resolved_should_start_at_the_floor() {
        let mut chains = FetchChains::default();
        let mut first = started(&mut chains, false, 10);
        let second = ticket(&mut chains, true, 20);
        first.settle(Some(12));
        let previous = second
            .previous()
            .expect("the second read follows the first");
        assert_eq!(block_on(previous.resolve(20)), 20);
    }
}
