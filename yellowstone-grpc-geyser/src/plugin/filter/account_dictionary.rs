//! One search tree over the account filters of one or many clients. An account finds every filter
//! that it matches at once, whatever the number of clients and filters.

use {
    super::{filter::FilterAccountAggregate, name::FilterName, sharded_map::ShardedMap},
    crate::plugin::message::MessageAccountInfo,
    smallvec::SmallVec,
    solana_pubkey::Pubkey,
    std::{collections::BTreeMap, hash::Hash, ops::Bound, sync::Arc},
};

/// One place of a filter in an [`AccountDictionary`]. A filter has one for each account that it
/// lists, else one for each owner, else one.
#[derive(Debug)]
pub struct AccountPlace {
    pub path: AccountPath,
    pub filter_name: FilterName,
    /// The filter, when it has a condition that `path` does not check.
    pub unchecked: Option<Arc<FilterAccountAggregate>>,
}

impl PartialEq for AccountPlace {
    /// Conditions outside the path count as equal only when both places share them.
    fn eq(&self, other: &Self) -> bool {
        let unchecked = |place: &Self| place.unchecked.as_ref().map(Arc::as_ptr);
        self.path == other.path
            && self.filter_name == other.filter_name
            && unchecked(self) == unchecked(other)
    }
}

/// The conditions that lead to a place.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum AccountPath {
    Account(Pubkey),
    Conditions {
        /// The offset and bytes of each memcmp, longest first.
        memcmps: Arc<[(usize, Vec<u8>)]>,
        owner: Option<Pubkey>,
        data_size: Option<usize>,
    },
}

impl AccountPath {
    /// Whether every account takes this path.
    pub fn is_empty(&self) -> bool {
        matches!(self, Self::Conditions { memcmps, owner: None, data_size: None } if memcmps.is_empty())
    }
}

/// A client's filter at a place.
#[derive(Debug)]
pub struct DictionaryEntry {
    /// The client's slot.
    pub slot: u32,
    pub filter_name: FilterName,
    unchecked: Option<Arc<FilterAccountAggregate>>,
}

/// The entries under one key; most keys have one.
type EntryList = SmallVec<[DictionaryEntry; 1]>;

/// The account filters of one or many clients. The way to a filter goes over its memcmps, longest
/// first, then over its owner and data size.
#[derive(Debug, Default)]
pub struct AccountDictionary {
    by_account: ShardedMap<Pubkey, EntryList>,
    root: DictionaryNode,
    entry_count: usize,
}

#[derive(Debug, Default)]
struct DictionaryNode {
    /// The filters without a further memcmp, by the owner that they want, then by the data size.
    by_owner: ShardedMap<Option<Pubkey>, ShardedMap<Option<usize>, EntryList>>,
    /// The filters with a further memcmp, by its offset, lowest first.
    by_offset: Vec<SameOffset>,
}

/// The filters whose next memcmp is at one offset, by its bytes.
#[derive(Debug)]
struct SameOffset {
    offset: usize,
    /// Up to 16 bytes that every memcmp here starts with, so most accounts end here.
    shared_start: SmallVec<[u8; 16]>,
    by_bytes: BTreeMap<Vec<u8>, DictionaryNode>,
}

impl AccountDictionary {
    pub const fn entry_count(&self) -> usize {
        self.entry_count
    }

    /// Whether no entry and no node is left.
    #[cfg(test)]
    pub const fn is_empty(&self) -> bool {
        self.entry_count == 0
            && self.by_account.is_empty()
            && self.root.by_offset.is_empty()
            && self.root.by_owner.is_empty()
    }

    pub fn insert(&mut self, slot: u32, place: &AccountPlace) {
        let entries = match &place.path {
            AccountPath::Account(account) => self.by_account.get_or_default(*account),
            AccountPath::Conditions {
                memcmps,
                owner,
                data_size,
            } => {
                let node = memcmps
                    .iter()
                    .fold(&mut self.root, |node, (offset, bytes)| {
                        node.next_node(*offset, bytes)
                    });
                let by_size = node.by_owner.get_or_default(*owner);
                by_size.get_or_default(*data_size)
            }
        };
        entries.push(DictionaryEntry {
            slot,
            filter_name: place.filter_name.clone(),
            unchecked: place.unchecked.clone(),
        });
        self.entry_count += 1;
    }

    /// Removes what [`AccountDictionary::insert`] added for the same slot and place.
    pub fn remove(&mut self, slot: u32, place: &AccountPlace) {
        let removed = match &place.path {
            AccountPath::Account(account) => {
                remove_entry(&mut self.by_account, account, slot, &place.filter_name)
            }
            AccountPath::Conditions {
                memcmps,
                owner,
                data_size,
            } => self
                .root
                .remove(memcmps, (owner, data_size), slot, &place.filter_name),
        };
        self.entry_count -= usize::from(removed);
    }

    /// Calls `found` with each entry whose filter the account matches.
    pub fn find(&self, account: &MessageAccountInfo, found: &mut impl FnMut(&DictionaryEntry)) {
        let mut found_match = |entry: &DictionaryEntry| {
            let unchecked = entry.unchecked.as_ref();
            if unchecked.is_none_or(|filter| filter.match_filter(account, None, None).is_some()) {
                found(entry);
            }
        };
        if let Some(entries) = self.by_account.get(&account.pubkey) {
            entries.iter().for_each(&mut found_match);
        }
        self.root.find(account, &mut found_match);
    }
}

/// Removes the slot's entry of that filter name from the list under `key`, and an emptied list.
fn remove_entry<K: Eq + Hash>(
    lists: &mut ShardedMap<K, EntryList>,
    key: &K,
    slot: u32,
    filter_name: &FilterName,
) -> bool {
    let Some(entries) = lists.get_mut(key) else {
        return false;
    };
    let mut entries_in_order = entries.iter();
    let position =
        entries_in_order.position(|entry| entry.slot == slot && entry.filter_name == *filter_name);
    if let Some(position) = position {
        entries.swap_remove(position);
    }
    if entries.is_empty() {
        lists.remove(key);
    }
    position.is_some()
}

impl DictionaryNode {
    /// The node of the filters whose next memcmp wants `bytes` at `offset`.
    fn next_node(&mut self, offset: usize, bytes: &[u8]) -> &mut Self {
        let search = self
            .by_offset
            .binary_search_by_key(&offset, |same| same.offset);
        let index = search.unwrap_or_else(|index| {
            let same_offset = SameOffset {
                offset,
                shared_start: bytes.iter().copied().take(16).collect(),
                by_bytes: BTreeMap::new(),
            };
            self.by_offset.insert(index, same_offset);
            index
        });
        let same_offset = &mut self.by_offset[index];
        let shared = same_offset.shared_start.iter().zip(bytes);
        let shared_length = shared.take_while(|(a, b)| a == b).count();
        same_offset.shared_start.truncate(shared_length);
        same_offset.by_bytes.entry(bytes.to_vec()).or_default()
    }

    fn find(&self, account: &MessageAccountInfo, found: &mut impl FnMut(&DictionaryEntry)) {
        for owner in [None, Some(account.owner)] {
            let Some(by_size) = self.by_owner.get(&owner) else {
                continue;
            };
            for data_size in [None, Some(account.data.len())] {
                if let Some(entries) = by_size.get(&data_size) {
                    entries.iter().for_each(&mut *found);
                }
            }
        }
        for same_offset in &self.by_offset {
            let Some(data) = account.data.get(same_offset.offset..) else {
                break;
            };
            if !data.starts_with(&same_offset.shared_start) {
                continue;
            }
            // What the data starts with is a prefix of the last entry up to the data, so each step
            // goes on with only the bytes that both have in common.
            let mut bounds = (Bound::Unbounded, Bound::Included(data));
            while let Some((bytes, node)) =
                same_offset.by_bytes.range::<[u8], _>(bounds).next_back()
            {
                let common = bytes.iter().zip(data).take_while(|(a, b)| a == b).count();
                bounds.1 = if common == bytes.len() {
                    node.find(account, found);
                    Bound::Excluded(&data[..common])
                } else {
                    Bound::Included(&data[..common])
                };
            }
        }
    }

    /// Removes an entry, and each node on the way to it that this leaves empty.
    fn remove(
        &mut self,
        memcmps: &[(usize, Vec<u8>)],
        (owner, data_size): (&Option<Pubkey>, &Option<usize>),
        slot: u32,
        filter_name: &FilterName,
    ) -> bool {
        let Some(((offset, bytes), further)) = memcmps.split_first() else {
            let Some(by_size) = self.by_owner.get_mut(owner) else {
                return false;
            };
            let removed = remove_entry(by_size, data_size, slot, filter_name);
            if by_size.is_empty() {
                self.by_owner.remove(owner);
            }
            return removed;
        };
        let search = self
            .by_offset
            .binary_search_by_key(offset, |same| same.offset);
        let Ok(index) = search else {
            return false;
        };
        let by_bytes = &mut self.by_offset[index].by_bytes;
        let Some(node) = by_bytes.get_mut(bytes) else {
            return false;
        };
        let removed = node.remove(further, (owner, data_size), slot, filter_name);
        if node.by_owner.is_empty() && node.by_offset.is_empty() {
            by_bytes.remove(bytes);
        }
        if by_bytes.is_empty() {
            self.by_offset.remove(index);
        }
        removed
    }
}
