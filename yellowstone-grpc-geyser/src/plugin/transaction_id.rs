//! [`TransactionId`]: the blake3 hash of a transaction message's wincode bytes.
//!
//! The transaction and account callbacks hash the same bytes, so a client can join an account
//! update to the transaction that wrote it.

use {
    solana_message::{legacy, v0, v1, SanitizedMessage, VersionedMessage, MESSAGE_VERSION_PREFIX},
    wincode::io::Writer,
};

/// Length of a [`TransactionId`] in bytes.
pub const TRANSACTION_ID_LEN: usize = blake3::OUT_LEN;

/// Size of the stack buffer a message is serialized into. A message is part of its
/// transaction, so a valid one never exceeds [`v1::MAX_TRANSACTION_SIZE`].
const MESSAGE_SCRATCH_LEN: usize = v1::MAX_TRANSACTION_SIZE;

/// Identifies a transaction by its message: `blake3(wincode(message))`, with no domain prefix.
///
/// The bytes are those [`VersionedMessage`] serializes, so V0 and V1 messages include their
/// version prefix byte. This is not agave's `message_hash`, which hashes a domain prefix too.
///
/// # Examples
///
/// ```
/// use {
///     solana_message::{Message, VersionedMessage},
///     yellowstone_grpc_geyser::plugin::transaction_id::TransactionId,
/// };
///
/// let message = VersionedMessage::Legacy(Message::default());
/// let transaction_id = TransactionId::from_versioned_message(&message).unwrap();
/// assert_eq!(transaction_id.as_ref(), blake3::hash(&message.serialize()).as_bytes());
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TransactionId([u8; TRANSACTION_ID_LEN]);

impl TransactionId {
    /// Hashes the message of a transaction notification.
    ///
    /// # Arguments
    ///
    /// * `message` - the message of the [`solana_transaction::versioned::VersionedTransaction`]
    ///   the transaction callback receives.
    ///
    /// # Returns
    ///
    /// The id, or `None` if the message does not fit in [`v1::MAX_TRANSACTION_SIZE`] bytes,
    /// which no valid transaction reaches.
    pub fn from_versioned_message(message: &VersionedMessage) -> Option<Self> {
        MessageRef::from_versioned(message).transaction_id()
    }

    /// Hashes the message of the transaction behind an account update.
    ///
    /// Gives the same id as [`TransactionId::from_versioned_message`] on the same message:
    /// loaded addresses and writability caches are not hashed.
    ///
    /// # Arguments
    ///
    /// * `message` - the message of the [`solana_transaction::sanitized::SanitizedTransaction`]
    ///   the account callback receives.
    ///
    /// # Returns
    ///
    /// The id, or `None` if the message does not fit in [`v1::MAX_TRANSACTION_SIZE`] bytes,
    /// which no valid transaction reaches.
    pub fn from_sanitized_message(message: &SanitizedMessage) -> Option<Self> {
        MessageRef::from_sanitized(message).transaction_id()
    }

    /// Returns the id's bytes.
    ///
    /// # Returns
    ///
    /// The [`TRANSACTION_ID_LEN`]-byte hash.
    pub const fn to_bytes(self) -> [u8; TRANSACTION_ID_LEN] {
        self.0
    }
}

impl AsRef<[u8]> for TransactionId {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

impl From<[u8; TRANSACTION_ID_LEN]> for TransactionId {
    fn from(bytes: [u8; TRANSACTION_ID_LEN]) -> Self {
        Self(bytes)
    }
}

/// A borrowed message of any version, so both callbacks hash it through one code path.
#[derive(Clone, Copy)]
enum MessageRef<'a> {
    Legacy(&'a legacy::Message),
    V0(&'a v0::Message),
    V1(&'a v1::Message),
}

impl<'a> MessageRef<'a> {
    /// Borrows the message of a [`VersionedMessage`].
    ///
    /// # Arguments
    ///
    /// * `message` - the message to borrow.
    ///
    /// # Returns
    ///
    /// The variant of the same version.
    const fn from_versioned(message: &'a VersionedMessage) -> Self {
        match message {
            VersionedMessage::Legacy(message) => Self::Legacy(message),
            VersionedMessage::V0(message) => Self::V0(message),
            VersionedMessage::V1(message) => Self::V1(message),
        }
    }

    /// Borrows the inner message of a [`SanitizedMessage`], skipping its caches.
    ///
    /// # Arguments
    ///
    /// * `message` - the message to borrow.
    ///
    /// # Returns
    ///
    /// The variant of the same version.
    fn from_sanitized(message: &'a SanitizedMessage) -> Self {
        match message {
            SanitizedMessage::Legacy(legacy) => Self::Legacy(legacy.message.as_ref()),
            SanitizedMessage::V0(loaded) => Self::V0(loaded.message.as_ref()),
            SanitizedMessage::V1(cached) => Self::V1(cached.message.as_ref()),
        }
    }

    /// Serializes the message into a stack buffer and hashes it.
    ///
    /// # Returns
    ///
    /// The id, or `None` if the message does not fit in [`MESSAGE_SCRATCH_LEN`] bytes.
    fn transaction_id(self) -> Option<TransactionId> {
        let mut scratch = [0u8; MESSAGE_SCRATCH_LEN];
        let message_len = self.serialize_into(&mut scratch)?;
        Some(TransactionId(
            *blake3::hash(&scratch[..message_len]).as_bytes(),
        ))
    }

    /// Writes the message as [`VersionedMessage`] serializes it, version prefix included.
    ///
    /// # Arguments
    ///
    /// * `scratch` - the buffer to write into, from its start.
    ///
    /// # Returns
    ///
    /// The number of bytes written, or `None` if the message does not fit in `scratch`.
    fn serialize_into(self, scratch: &mut [u8]) -> Option<usize> {
        let capacity = scratch.len();
        // Each write shrinks `remaining` from the front, so its length tells how much was used.
        let mut remaining: &mut [u8] = scratch;
        let version_prefix: &[u8] = match self {
            Self::Legacy(_) => &[],
            Self::V0(_) => &[MESSAGE_VERSION_PREFIX],
            Self::V1(_) => &[v1::V1_PREFIX],
        };
        remaining.write(version_prefix).ok()?;
        match self {
            Self::Legacy(message) => wincode::serialize_into(&mut remaining, message),
            Self::V0(message) => wincode::serialize_into(&mut remaining, message),
            Self::V1(message) => wincode::serialize_into(&mut remaining, message),
        }
        .ok()?;
        Some(capacity - remaining.len())
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        solana_hash::Hash,
        solana_message::{
            compiled_instruction::CompiledInstruction,
            v0::{LoadedAddresses, LoadedMessage, MessageAddressTableLookup},
            v1::CachedMessage,
            LegacyMessage, MessageHeader,
        },
        solana_pubkey::Pubkey,
        std::collections::HashSet,
    };

    fn header() -> MessageHeader {
        MessageHeader {
            num_required_signatures: 1,
            num_readonly_signed_accounts: 0,
            num_readonly_unsigned_accounts: 1,
        }
    }

    fn instruction(data: Vec<u8>) -> CompiledInstruction {
        CompiledInstruction {
            program_id_index: 1,
            accounts: vec![0],
            data,
        }
    }

    fn legacy_message(data: Vec<u8>) -> legacy::Message {
        legacy::Message {
            header: header(),
            account_keys: vec![Pubkey::new_unique(), Pubkey::new_unique()],
            recent_blockhash: Hash::new_unique(),
            instructions: vec![instruction(data)],
        }
    }

    fn v0_message() -> v0::Message {
        v0::Message {
            header: header(),
            account_keys: vec![Pubkey::new_unique(), Pubkey::new_unique()],
            recent_blockhash: Hash::new_unique(),
            instructions: vec![instruction(vec![1, 2, 3])],
            address_table_lookups: vec![MessageAddressTableLookup {
                account_key: Pubkey::new_unique(),
                writable_indexes: vec![0],
                readonly_indexes: vec![1],
            }],
        }
    }

    fn v1_message() -> v1::Message {
        v1::Message {
            header: header(),
            config: v1::TransactionConfig::default(),
            lifetime_specifier: Hash::new_unique(),
            account_keys: vec![Pubkey::new_unique(), Pubkey::new_unique()],
            instructions: vec![instruction(vec![4, 5, 6])],
        }
    }

    fn expected_id(message: &VersionedMessage) -> TransactionId {
        TransactionId(*blake3::hash(&message.serialize()).as_bytes())
    }

    #[test]
    fn versioned_id_is_blake3_of_the_wincode_bytes() {
        for message in [
            VersionedMessage::Legacy(legacy_message(vec![7; 32])),
            VersionedMessage::V0(v0_message()),
            VersionedMessage::V1(v1_message()),
        ] {
            assert_eq!(
                TransactionId::from_versioned_message(&message),
                Some(expected_id(&message)),
                "{message:?}"
            );
        }
    }

    #[test]
    fn sanitized_legacy_message_gives_the_versioned_id() {
        let message = legacy_message(vec![7; 32]);
        let sanitized =
            SanitizedMessage::Legacy(LegacyMessage::new(message.clone(), &HashSet::new()));
        assert_eq!(
            TransactionId::from_sanitized_message(&sanitized),
            Some(expected_id(&VersionedMessage::Legacy(message)))
        );
    }

    #[test]
    fn sanitized_v0_message_gives_the_versioned_id_without_hashing_loaded_addresses() {
        let message = v0_message();
        let loaded_addresses = LoadedAddresses {
            writable: vec![Pubkey::new_unique()],
            readonly: vec![Pubkey::new_unique()],
        };
        let sanitized = SanitizedMessage::V0(LoadedMessage::new(
            message.clone(),
            loaded_addresses,
            &HashSet::new(),
        ));
        assert_eq!(
            TransactionId::from_sanitized_message(&sanitized),
            Some(expected_id(&VersionedMessage::V0(message)))
        );
    }

    #[test]
    fn sanitized_v1_message_gives_the_versioned_id() {
        let message = v1_message();
        let sanitized = SanitizedMessage::V1(CachedMessage::new(message.clone(), &HashSet::new()));
        assert_eq!(
            TransactionId::from_sanitized_message(&sanitized),
            Some(expected_id(&VersionedMessage::V1(message)))
        );
    }

    #[test]
    fn version_prefix_is_part_of_the_hashed_bytes() {
        let legacy = legacy_message(vec![1, 2, 3]);
        let v0 = v0::Message {
            header: legacy.header,
            account_keys: legacy.account_keys.clone(),
            recent_blockhash: legacy.recent_blockhash,
            instructions: legacy.instructions.clone(),
            address_table_lookups: vec![],
        };
        assert_ne!(
            TransactionId::from_versioned_message(&VersionedMessage::Legacy(legacy)),
            TransactionId::from_versioned_message(&VersionedMessage::V0(v0)),
        );
    }

    #[test]
    fn different_messages_give_different_ids() {
        let first = VersionedMessage::Legacy(legacy_message(vec![1]));
        let second = VersionedMessage::Legacy(legacy_message(vec![2]));
        assert_ne!(
            TransactionId::from_versioned_message(&first),
            TransactionId::from_versioned_message(&second),
        );
    }

    /// Builds a legacy message whose wincode encoding is exactly `serialized_len` bytes.
    fn legacy_message_of_len(serialized_len: usize) -> VersionedMessage {
        let empty_len = VersionedMessage::Legacy(legacy_message(vec![]))
            .serialize()
            .len();
        // The data length's short-vec prefix grows from 1 byte (empty) to 2 bytes (128..16384).
        let data_len = serialized_len - empty_len - 1;
        let message = VersionedMessage::Legacy(legacy_message(vec![9; data_len]));
        assert_eq!(message.serialize().len(), serialized_len);
        message
    }

    #[test]
    fn message_that_fills_the_scratch_buffer_exactly_is_hashed() {
        let message = legacy_message_of_len(MESSAGE_SCRATCH_LEN);
        assert_eq!(
            TransactionId::from_versioned_message(&message),
            Some(expected_id(&message))
        );
    }

    #[test]
    fn message_one_byte_past_the_scratch_buffer_has_no_id() {
        let message = legacy_message_of_len(MESSAGE_SCRATCH_LEN + 1);
        assert_eq!(TransactionId::from_versioned_message(&message), None);
    }

    #[test]
    fn version_prefix_counts_against_the_scratch_buffer() {
        let mut message = v1_message();
        let unprefixed_len = wincode::serialize(&message).unwrap().len();
        message.instructions[0]
            .data
            .resize(3 + MESSAGE_SCRATCH_LEN - unprefixed_len, 0);
        // The prefix byte pushes an otherwise exactly fitting body one byte past the buffer.
        assert_eq!(
            wincode::serialize(&message).unwrap().len(),
            MESSAGE_SCRATCH_LEN
        );
        assert_eq!(
            TransactionId::from_versioned_message(&VersionedMessage::V1(message)),
            None
        );
    }
}
