use {
    crate::{
        metrics,
        plugin::{
            filter::message::{
                prost_bytes_encode_raw, prost_bytes_encoded_len, prost_field_encoded_len,
            },
            message::{MessageAccountInfo, MessageTransactionInfo},
            transaction_id::TRANSACTION_ID_LEN,
        },
    },
    solana_pubkey::Pubkey,
    solana_signature::Signature,
};

pub struct TransactionEncoder;

impl TransactionEncoder {
    pub fn pre_encode(tx: &MessageTransactionInfo) {
        let len = Self::encoded_len(tx);
        let mut buf = Vec::with_capacity(len);
        Self::encode_raw(tx, &mut buf);
        if tx.pre_encoded.set(buf).is_err() {
            metrics::pre_encoded_cache_miss("txn");
        }
    }

    fn encode_raw(tx: &MessageTransactionInfo, buf: &mut impl bytes::BufMut) {
        use prost::encoding::{encode_key, encode_varint, message, WireType};

        let index = tx.index as u64;

        encode_key(1u32, WireType::LengthDelimited, buf);
        encode_varint(tx.signature.as_ref().len() as u64, buf);
        buf.put_slice(tx.signature.as_ref());

        if tx.is_vote {
            prost::encoding::bool::encode(2u32, &tx.is_vote, buf);
        }

        message::encode(3u32, &tx.transaction, buf);
        message::encode(4u32, &tx.meta, buf);

        if index != 0u64 {
            prost::encoding::uint64::encode(5u32, &index, buf);
        }
        if let Some(transaction_id) = &tx.transaction_id {
            prost_bytes_encode_raw(6u32, transaction_id.as_ref(), buf);
        }
    }

    pub fn encoded_len(tx: &MessageTransactionInfo) -> usize {
        use prost::encoding::message;
        const SIGNATURE_FIELD_ENCODED_LEN: usize =
            prost_field_encoded_len(1u32, size_of::<Signature>());
        const TRANSACTION_ID_FIELD_ENCODED_LEN: usize =
            prost_field_encoded_len(6u32, TRANSACTION_ID_LEN);

        let index = tx.index as u64;

        SIGNATURE_FIELD_ENCODED_LEN
            + if tx.is_vote {
                prost::encoding::bool::encoded_len(2u32, &tx.is_vote)
            } else {
                0
            }
            + message::encoded_len(3u32, &tx.transaction)
            + message::encoded_len(4u32, &tx.meta)
            + if index != 0u64 {
                prost::encoding::uint64::encoded_len(5u32, &index)
            } else {
                0
            }
            + tx.transaction_id
                .map_or(0, |_| TRANSACTION_ID_FIELD_ENCODED_LEN)
    }
}

pub struct AccountEncoder;

impl AccountEncoder {
    pub fn pre_encode(account: &MessageAccountInfo) {
        let len = Self::encoded_len(account);
        let mut buf = Vec::with_capacity(len);

        prost_bytes_encode_raw(1u32, account.pubkey.as_ref(), &mut buf);
        if account.lamports != 0u64 {
            ::prost::encoding::uint64::encode(2u32, &account.lamports, &mut buf);
        }
        prost_bytes_encode_raw(3u32, account.owner.as_ref(), &mut buf);
        if account.executable {
            ::prost::encoding::bool::encode(4u32, &account.executable, &mut buf);
        }
        if account.rent_epoch != 0u64 {
            ::prost::encoding::uint64::encode(5u32, &account.rent_epoch, &mut buf);
        }
        if !account.data.is_empty() {
            prost_bytes_encode_raw(6u32, &account.data, &mut buf);
        }
        if account.write_version != 0u64 {
            ::prost::encoding::uint64::encode(7u32, &account.write_version, &mut buf);
        }
        if let Some(value) = &account.txn_signature {
            prost_bytes_encode_raw(8u32, value.as_ref(), &mut buf);
        }
        if let Some(value) = &account.transaction_id {
            prost_bytes_encode_raw(9u32, value.as_ref(), &mut buf);
        }

        if account.pre_encoded.set(buf).is_err() {
            metrics::pre_encoded_cache_miss("account");
        }
    }

    pub fn encoded_len(account: &MessageAccountInfo) -> usize {
        const PUBKEY_FIELD_ENCODED_LEN: usize = prost_field_encoded_len(1u32, size_of::<Pubkey>());
        const OWNER_FIELD_ENCODED_LEN: usize = prost_field_encoded_len(3u32, size_of::<Pubkey>());
        const SIGNATURE_FIELD_ENCODED_LEN: usize =
            prost_field_encoded_len(8u32, size_of::<Signature>());
        const TRANSACTION_ID_FIELD_ENCODED_LEN: usize =
            prost_field_encoded_len(9u32, TRANSACTION_ID_LEN);

        PUBKEY_FIELD_ENCODED_LEN
            + if account.lamports != 0u64 {
                ::prost::encoding::uint64::encoded_len(2u32, &account.lamports)
            } else {
                0
            }
            + OWNER_FIELD_ENCODED_LEN
            + if account.executable {
                ::prost::encoding::bool::encoded_len(4u32, &account.executable)
            } else {
                0
            }
            + if account.rent_epoch != 0u64 {
                ::prost::encoding::uint64::encoded_len(5u32, &account.rent_epoch)
            } else {
                0
            }
            + if !account.data.is_empty() {
                prost_bytes_encoded_len(6u32, &account.data)
            } else {
                0
            }
            + if account.write_version != 0u64 {
                ::prost::encoding::uint64::encoded_len(7u32, &account.write_version)
            } else {
                0
            }
            + account
                .txn_signature
                .map_or(0, |_| SIGNATURE_FIELD_ENCODED_LEN)
            + account
                .transaction_id
                .map_or(0, |_| TRANSACTION_ID_FIELD_ENCODED_LEN)
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*, crate::plugin::filter::fixtures, solana_signature::Signature,
        yellowstone_grpc_proto::solana::storage::confirmed_block,
    };

    #[test]
    fn transaction_encoded_len_matches_the_bytes_actually_written() {
        let keys = fixtures::deterministic_pubkeys(40, 6);

        for (label, is_vote, meta) in [
            (
                "empty meta",
                false,
                confirmed_block::TransactionStatusMeta::default(),
            ),
            (
                "vote with fee",
                true,
                confirmed_block::TransactionStatusMeta {
                    fee: 5000,
                    ..Default::default()
                },
            ),
        ] {
            let message =
                fixtures::message_transaction(Signature::default(), keys.clone(), is_vote, meta);
            let tx = &message.transaction;

            let mut buf = Vec::new();
            TransactionEncoder::encode_raw(tx, &mut buf);

            assert_eq!(
                TransactionEncoder::encoded_len(tx),
                buf.len(),
                "{label}: encoded_len must equal the encoded byte count"
            );
        }
    }

    #[test]
    fn account_encoded_len_matches_the_bytes_actually_written() {
        let keys = fixtures::deterministic_pubkeys(41, 2);

        for (label, data, lamports, signature) in [
            ("empty", Vec::new(), 0u64, None),
            (
                "token account",
                fixtures::token_account_data(None),
                1000,
                None,
            ),
            (
                "with signature",
                vec![7u8; 40],
                u64::MAX,
                Some(Signature::default()),
            ),
        ] {
            let account = fixtures::account_info(keys[0], keys[1], data, lamports, signature);

            AccountEncoder::pre_encode(&account);
            let encoded = account
                .pre_encoded
                .get()
                .expect("pre_encode fills the cache");

            assert_eq!(
                AccountEncoder::encoded_len(&account),
                encoded.len(),
                "{label}: encoded_len must equal the encoded byte count"
            );
        }
    }
}
