//! A hash map for a loop that must not wait: it grows one small shard at a time, where a plain one
//! moves every key at once.

use {
    foldhash::{fast::RandomState, HashMap},
    smallvec::SmallVec,
    std::{
        collections::hash_map::Entry,
        hash::{BuildHasher, Hash},
    },
};

/// How many keys the map takes in for each shard before it splits the next one.
const KEYS_PER_SHARD: usize = 1024;

/// A hash map whose shards are split in two one after the other as it grows.
#[derive(Debug, Default)]
pub struct ShardedMap<K, V> {
    shards: SmallVec<[HashMap<K, V>; 1]>,
    /// Picks the shard of a key.
    shard_hasher: RandomState,
    key_count: usize,
}

impl<K: Eq + Hash, V: Default> ShardedMap<K, V> {
    pub const fn is_empty(&self) -> bool {
        self.key_count == 0
    }

    /// The shard of a key, by its hash. A number past the last shard means that the key is still in
    /// the shard that this one will be split from.
    fn shard_number(&self, key: &K) -> usize {
        if self.shards.len() < 2 {
            return 0;
        }
        let number_mask = self.shards.len().next_power_of_two() - 1;
        let shard_number = self.shard_hasher.hash_one(key) as usize & number_mask;
        if shard_number < self.shards.len() {
            shard_number
        } else {
            shard_number & (number_mask >> 1)
        }
    }

    pub fn get(&self, key: &K) -> Option<&V> {
        self.shards.get(self.shard_number(key))?.get(key)
    }

    pub fn get_mut(&mut self, key: &K) -> Option<&mut V> {
        let shard_number = self.shard_number(key);
        self.shards.get_mut(shard_number)?.get_mut(key)
    }

    /// The value of the key, inserted if new.
    pub fn get_or_default(&mut self, key: K) -> &mut V {
        if self.key_count >= self.shards.len() * KEYS_PER_SHARD {
            self.split_next_shard();
        }
        let shard_number = self.shard_number(&key);
        match self.shards[shard_number].entry(key) {
            Entry::Occupied(held) => held.into_mut(),
            Entry::Vacant(vacant) => {
                self.key_count += 1;
                vacant.insert(V::default())
            }
        }
    }

    /// Removes a key. The shards keep their memory, since a loop that frees much of it waits long.
    pub fn remove(&mut self, key: &K) {
        let shard_number = self.shard_number(key);
        if let Some(shard) = self.shards.get_mut(shard_number) {
            self.key_count -= usize::from(shard.remove(key).is_some());
        }
    }

    /// Adds a shard, and moves the keys there that now belong to it.
    fn split_next_shard(&mut self) {
        let new_number = self.shards.len();
        self.shards.push(HashMap::default());
        let Some(doublings) = new_number.checked_ilog2() else {
            return;
        };
        let split_number = new_number - (1 << doublings);
        let mut split_shard = std::mem::take(&mut self.shards[split_number]);
        self.shards[new_number] = split_shard
            .extract_if(|key, _| self.shard_number(key) == new_number)
            .collect();
        self.shards[split_number] = split_shard;
    }
}
