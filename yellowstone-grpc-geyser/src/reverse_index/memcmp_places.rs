//! The places in account data where an owner's index reads a memcmp key, and the 32 bytes such a
//! key is. The list of places only grows and holds at most [`MAX_MEMCMP_PLACES`], so an account
//! update makes a bounded number of probes.

use std::sync::atomic::{AtomicU64, Ordering};

/// The most memcmp places a plugin run lists. A memcmp at any other place stays on the broadcast.
pub const MAX_MEMCMP_PLACES: usize = 16;

/// The most bytes of a memcmp that an index key holds: its first ones.
pub const MAX_MEMCMP_PREFIX_LENGTH: usize = 27;

/// The fewest bytes of a memcmp that make an index key. Fewer bytes find too many accounts, and
/// each one found costs its owner an exact match, so such a filter stays on the broadcast.
pub const MIN_MEMCMP_KEY_LENGTH: usize = 8;

/// Where the first bytes of a memcmp lie in account data: `length` bytes from `offset`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemcmpPlace {
    pub offset: u32,
    /// From [`MIN_MEMCMP_KEY_LENGTH`] to [`MAX_MEMCMP_PREFIX_LENGTH`] for a filter's key.
    pub length: u8,
}

/// The 32 bytes of a memcmp index key: `placed_bytes`, zero padded, then the place's offset and
/// length. So two keys are equal only when their places and their bytes are.
#[inline(always)]
pub fn memcmp_key_bytes(memcmp_place: MemcmpPlace, placed_bytes: &[u8]) -> [u8; 32] {
    let mut key_bytes = [0; 32];
    key_bytes[..placed_bytes.len()].copy_from_slice(placed_bytes);
    key_bytes[MAX_MEMCMP_PREFIX_LENGTH..31].copy_from_slice(&memcmp_place.offset.to_le_bytes());
    key_bytes[31] = memcmp_place.length;
    key_bytes
}

/// The place that the bytes of a memcmp index key end with.
pub const fn memcmp_place_of(key_bytes: &[u8; 32]) -> MemcmpPlace {
    let [.., first, second, third, fourth, length] = *key_bytes;
    MemcmpPlace {
        offset: u32::from_le_bytes([first, second, third, fourth]),
        length,
    }
}

/// The memcmp places listed so far, shared by every client and owner.
#[derive(Debug, Default)]
pub struct MemcmpPlaces {
    /// Each listed place as `offset << 8 | length`, which is never zero. A free entry holds zero.
    listed_places: [AtomicU64; MAX_MEMCMP_PLACES],
}

impl MemcmpPlaces {
    /// Lists `memcmp_place`, unless it is listed already. Returns `false` when the list is full.
    pub fn list_place(&self, memcmp_place: MemcmpPlace) -> bool {
        let packed_place = u64::from(memcmp_place.offset) << 8 | u64::from(memcmp_place.length);
        // Takes the first free entry, unless an entry before it holds the place already.
        self.listed_places.iter().any(|listed_place| {
            listed_place
                .compare_exchange(0, packed_place, Ordering::Relaxed, Ordering::Relaxed)
                .map_or_else(|held_place| held_place == packed_place, |_| true)
        })
    }
}
