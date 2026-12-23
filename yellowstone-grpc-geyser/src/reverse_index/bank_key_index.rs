//! The key index of a sealed bank: where each index key's messages are in the bank, so a
//! replay to a client with index keys reads only those. AGENTS.md has a picture.

use {
    super::{for_each_index_key, IndexKey},
    crate::plugin::message::Message,
    foldhash::{HashMap as FoldHashMap, HashMapExt},
    std::{
        hash::BuildHasher,
        ops::Range,
        sync::{Arc, LazyLock},
    },
};

/// The one hasher of every bank's key index, so a key has the same hash in each of them.
static INDEX_KEY_HASHER: LazyLock<foldhash::fast::RandomState> = LazyLock::new(Default::default);

fn hash_index_key(index_key: &IndexKey) -> u64 {
    INDEX_KEY_HASHER.hash_one(index_key)
}

/// Where each index key's messages are in one sealed bank. Cloning shares the index. It knows
/// a key by its hash, so a lookup can also find a message of another key: the filter drops it.
#[derive(Clone)]
pub struct BankKeyIndex {
    shared_index: Arc<SharedBankKeyIndex>,
}

struct SharedBankKeyIndex {
    /// The positions of the messages that carry a key, one key after the other, each key's
    /// in bank order.
    message_positions: Box<[u32]>,
    /// Each key's range in `message_positions`, by the key's hash: 8 bytes, where a key is 33.
    key_ranges: FoldHashMap<u64, Range<u32>>,
}

/// A client's index keys, hashed once to look them up in the key index of one bank after another.
pub struct HashedIndexKeys {
    key_hashes: Box<[u64]>,
}

/// Builds the key index of one sealed bank after another.
#[derive(Default)]
pub struct BankKeyIndexBuilder {
    /// One (key hash, message position) pair per key that a message carries. Kept between banks.
    key_position_pairs: Vec<(u64, u32)>,
}

impl BankKeyIndexBuilder {
    /// Indexes `bank_messages`, a sealed bank's messages in bank order, under the keys that
    /// [`for_each_index_key`] lists for each of them.
    pub fn build(&mut self, bank_messages: &[Message]) -> BankKeyIndex {
        self.key_position_pairs.clear();
        for (message_position, bank_message) in bank_messages.iter().enumerate() {
            for_each_index_key(bank_message, |index_key| {
                let key_position_pair = (hash_index_key(&index_key), message_position as u32);
                self.key_position_pairs.push(key_position_pair);
            });
        }
        // Sorted, the pairs of one key lie together, with their positions in bank order.
        self.key_position_pairs.sort_unstable();
        self.key_position_pairs.dedup();

        let mut message_positions = Vec::with_capacity(self.key_position_pairs.len());
        let mut key_ranges = FoldHashMap::new();
        for (key_hash, message_position) in &self.key_position_pairs {
            // The first pair of a key opens the key's range, and each pair grows it by one.
            let next_index = message_positions.len() as u32;
            let key_range = key_ranges
                .entry(*key_hash)
                .or_insert(next_index..next_index);
            key_range.end += 1;
            message_positions.push(*message_position);
        }
        BankKeyIndex {
            shared_index: Arc::new(SharedBankKeyIndex {
                message_positions: message_positions.into_boxed_slice(),
                key_ranges,
            }),
        }
    }
}

impl BankKeyIndex {
    /// Hashes a client's index keys as every bank's key index knows them, or gives [`None`] when
    /// one is a memcmp key: a bank's key index has none, so such a client reads every message.
    pub fn hash_index_keys(index_keys: &[IndexKey]) -> Option<HashedIndexKeys> {
        let has_memcmp_key = index_keys
            .iter()
            .any(|index_key| matches!(index_key, IndexKey::Memcmp(_)));
        (!has_memcmp_key).then(|| HashedIndexKeys {
            key_hashes: index_keys.iter().map(hash_index_key).collect(),
        })
    }

    /// Puts in `found_positions` the positions of the messages in `message_range` that carry
    /// any of `index_keys`: in bank order, each once.
    pub fn find_message_positions(
        &self,
        index_keys: &HashedIndexKeys,
        message_range: &Range<usize>,
        found_positions: &mut Vec<u32>,
    ) {
        let SharedBankKeyIndex {
            message_positions,
            key_ranges,
        } = &*self.shared_index;
        found_positions.clear();
        for key_hash in &index_keys.key_hashes {
            let Some(key_range) = key_ranges.get(key_hash) else {
                continue;
            };
            let positions_of_key =
                &message_positions[key_range.start as usize..key_range.end as usize];
            for message_position in positions_of_key {
                if message_range.contains(&(*message_position as usize)) {
                    found_positions.push(*message_position);
                }
            }
        }
        // A message that carries two of the keys was found twice.
        found_positions.sort_unstable();
        found_positions.dedup();
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*, crate::plugin::filter::fixtures, solana_pubkey::Pubkey,
        solana_signature::Signature,
        yellowstone_grpc_proto::solana::storage::confirmed_block::TransactionStatusMeta,
    };

    fn pubkey_number(key_number: u8) -> Pubkey {
        Pubkey::new_from_array([key_number; 32])
    }

    fn account(account_number: u8, owner_number: u8) -> Message {
        Message::Account(fixtures::simple_message_account(
            pubkey_number(account_number),
            pubkey_number(owner_number),
        ))
    }

    fn transaction(account_key_numbers: &[u8]) -> Message {
        Message::Transaction(fixtures::message_transaction(
            Signature::from([account_key_numbers[0]; 64]),
            account_key_numbers
                .iter()
                .copied()
                .map(pubkey_number)
                .collect(),
            false,
            TransactionStatusMeta::default(),
        ))
    }

    /// What one lookup finds, through a list that still holds an earlier lookup's positions.
    fn found_positions(
        bank_key_index: &BankKeyIndex,
        index_keys: &[IndexKey],
        message_range: Range<usize>,
    ) -> Vec<u32> {
        let mut found_positions = vec![u32::MAX; 3];
        let hashed_index_keys =
            BankKeyIndex::hash_index_keys(index_keys).expect("keys that a bank indexes");
        bank_key_index.find_message_positions(
            &hashed_index_keys,
            &message_range,
            &mut found_positions,
        );
        found_positions
    }

    /// A lookup finds the messages of the range that carry one of the keys: in bank order, each
    /// once. An index built after another one holds nothing of the earlier bank.
    #[test]
    fn a_lookup_finds_each_message_once_in_bank_order_inside_the_range() {
        let bank_messages = [
            account(1, 9),
            transaction(&[1, 2]),
            account(3, 9),
            account(4, 8),
            account(2, 8),
        ];
        let mut key_index_builder = BankKeyIndexBuilder::default();
        let bank_key_index = key_index_builder.build(&bank_messages);
        // The first key's account is the last message, and the transaction carries two keys.
        let index_keys = [
            IndexKey::Account(pubkey_number(2)),
            IndexKey::Transaction(pubkey_number(2)),
            IndexKey::Transaction(pubkey_number(1)),
            IndexKey::Owner(pubkey_number(9)),
        ];
        assert_eq!(
            found_positions(&bank_key_index, &index_keys, 0..5),
            [0, 1, 2, 4]
        );
        assert_eq!(found_positions(&bank_key_index, &index_keys, 1..3), [1, 2]);
        let absent_key = [IndexKey::Account(pubkey_number(7))];
        assert!(found_positions(&bank_key_index, &absent_key, 0..5).is_empty());

        let next_bank_key_index = key_index_builder.build(&[account(5, 9)]);
        assert_eq!(
            found_positions(&next_bank_key_index, &index_keys, 0..5),
            [0]
        );
        let empty_bank_key_index = key_index_builder.build(&[]);
        assert!(found_positions(&empty_bank_key_index, &index_keys, 0..5).is_empty());
    }
}
