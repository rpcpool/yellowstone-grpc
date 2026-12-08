//! [`GrpcService::geyser_loop`], the only sender at processed: it sends the plugin's raw batches
//! and hands each message to block reconstruction.

#![allow(rustdoc::private_intra_doc_links)]

#[cfg(doc)]
use crate::{
    block_reconstruction::block_machine::BlockMachineStorage, reverse_index::OwnerIndexes,
};
use {
    crate::{
        block_reconstruction::BlockReconstructionMessage,
        geyser::{ProcessedOwner, RelayedItem},
        grpc::{GrpcService, SubscriberChannels},
        metrics,
        plugin::message::{Message, SlotStatus},
        reverse_index::IndexChange,
        stream::{BatchStream, Buffer},
    },
    log::info,
    std::sync::Arc,
    tokio::sync::mpsc,
};

impl GrpcService {
    /// Sends the plugin's raw batches at processed, and hands every message to block
    /// reconstruction.
    ///
    /// It is the only sender at processed, through its [`ProcessedOwner`]. Block reconstruction
    /// relays to it ([`RelayedItem`]) the batches it builds for processed, and each replay behind
    /// the batches relayed before it. Each pass updates the indices with
    /// [`ProcessedOwner::update_indices`], then fills the plugin's next batch with
    /// [`ProcessedOwner::fill_message_batch`], which sends what block reconstruction relays and
    /// updates the indices while it waits. It sends each raw batch, then hands it over as a
    /// [`BlockReconstructionMessage::BroadcastBatch`], with no `await` in between. The sections
    /// below follow a message through both tasks.
    ///
    /// # Slot status semantics
    ///
    /// Slot messages come in two categories with different routing rules:
    ///
    /// **Lifecycle statuses** ([`FirstShredReceived`](SlotStatus::FirstShredReceived),
    /// [`Completed`](SlotStatus::Completed), [`CreatedBank`](SlotStatus::CreatedBank),
    /// [`Dead`](SlotStatus::Dead)):
    /// Sent immediately at Processed, with the rest of the raw data. `FirstShredReceived`,
    /// `Completed` and `Dead` name no bank: block reconstruction also sends them to Confirmed
    /// and Finalized as they land. A bank's `CreatedBank` goes out at Confirmed and Finalized
    /// with the bank's content, when the bank reaches that level, and never as it lands there.
    ///
    /// **Commitment statuses** ([`Processed`](SlotStatus::Processed),
    /// [`Confirmed`](SlotStatus::Confirmed), [`Finalized`](SlotStatus::Finalized)):
    /// Never sent directly when received from the plugin. They are fed into
    /// [`BlockMachineStorage`] which holds them until the block is fully assembled. On each
    /// channel, a bank's statuses go out only after that channel's copy of the bank's content,
    /// block and block meta, in the order Processed, Confirmed, Finalized. No subscriber sees a
    /// commitment status before the content it is about.
    ///
    /// # Block content delivery
    ///
    /// When a block becomes ready at commitment level C ([`BlockMachineStorage::pop_ready_block`]):
    /// 1. If C is Confirmed or Finalized: the bank's `CreatedBank`, then its
    ///    [`FrozenBank::messages`](crate::block_reconstruction::block_machine::FrozenBank::messages)
    ///    (the complete, deduplicated set of Account/Transaction/Entry messages for that slot) are
    ///    sent at level C first. This is omitted at Processed because those messages were already
    ///    delivered individually as they arrived.
    /// 2. [`Message::Block`], then the Alpenglow [`Message::BlockFooter`] if the bank has one,
    ///    then [`Message::BlockMeta`] are sent at level C.
    /// 3. The status for C goes to the lower levels, which already have the content. Level C
    ///    gets every status up to C, in order: Processed, then Confirmed, then Finalized. Higher
    ///    levels get them when the bank reaches them.
    ///
    /// This ordering guarantee — block content before [`Message::Block`] before the footer
    /// before [`Message::BlockMeta`] before slot status — must be preserved so that subscribers
    /// always observe a complete block before the commitment signal.
    ///
    /// # Account deduplication
    ///
    /// Within a slot, if multiple updates arrive for the same account pubkey, only the update with
    /// the highest `write_version` is retained in the frozen block. This is handled internally by
    /// [`BlockMachineStorage`] / `BankBuffer` and must not be bypassed.
    ///
    /// # Missing commitment level gap-filling
    ///
    /// If a higher commitment level arrives without a prior lower one (e.g. Finalized before
    /// Confirmed), [`BlockMachineStorage`] synthesizes the missing levels in order
    /// (Processed → Confirmed → Finalized). Each synthesized level causes a separate
    /// [`BlockMachineStorage::pop_ready_block`] entry and a separate fan-out.
    ///
    /// # Ancestor slot propagation
    ///
    /// When a descendant slot reaches a commitment level, [`BlockMachineStorage`] retroactively
    /// raises every ancestor slot (walked via its own tracked parent-slot chain) to at least
    /// that same commitment level, emitting a synthesized update for any ancestor that hadn't
    /// already reached it directly. It must not be short-circuited.
    ///
    /// # Batching
    ///
    /// A raw batch holds up to 1024 messages. It goes out in the buffer that collected it, and a
    /// new buffer collects the next batch. A block meta, block footer or commitment status ends
    /// the batch. It goes to block reconstruction only, after the batch, as a
    /// [`BlockReconstructionMessage::SealGated`].
    ///
    /// # Arguments
    ///
    /// * `messages_rx` - The plugin's messages.
    /// * `broadcast` - The broadcast channels its [`OwnerIndexes`] broadcast on.
    /// * `index_changes_rx` - The index changes of processed clients, and every client's last
    ///   leave.
    /// * `relay_rx` - What block reconstruction relays: its processed batches and its replays.
    /// * `block_reconstruction_tx` - Hands each raw batch and each seal-gated message to block
    ///   reconstruction.
    pub async fn geyser_loop<St>(
        mut messages_rx: St,
        broadcast: SubscriberChannels,
        index_changes_rx: mpsc::UnboundedReceiver<IndexChange>,
        relay_rx: mpsc::UnboundedReceiver<RelayedItem>,
        block_reconstruction_tx: mpsc::UnboundedSender<BlockReconstructionMessage>,
    ) where
        St: BatchStream<Item = Message> + Unpin + Send + 'static,
    {
        const MESSAGE_BATCH_SIZE: usize = 1024;
        // let mut message_batch = Vec::with_capacity(MESSAGE_BATCH_SIZE);
        // BlockMeta, BlockFooter and the Processed/Confirmed/Finalized slot statuses close the
        // batch and go to block reconstruction only, which emits them once the block seals.
        struct PartitionedBuffer {
            message_batch: Vec<Message>,
            seal_gated: Option<Message>,
        }
        impl Buffer<Message> for PartitionedBuffer {
            fn accumulate(&mut self, item: Message) -> Result<(), Message> {
                if self.message_batch.len() == self.message_batch.capacity() {
                    return Err(item);
                }
                match &item {
                    Message::BlockMeta(_) | Message::BlockFooter(_) => self.seal_gated = Some(item),
                    Message::Slot(slot)
                        if matches!(
                            slot.status,
                            SlotStatus::Processed | SlotStatus::Confirmed | SlotStatus::Finalized
                        ) =>
                    {
                        self.seal_gated = Some(item)
                    }
                    _ => self.message_batch.push(item),
                }
                Ok(())
            }

            fn ready(&self) -> bool {
                self.message_batch.len() < self.message_batch.capacity()
                    && self.seal_gated.is_none()
            }
        }
        let mut buffer = PartitionedBuffer {
            message_batch: Vec::with_capacity(MESSAGE_BATCH_SIZE),
            seal_gated: None,
        };
        let mut processed_owner = ProcessedOwner::new(broadcast, index_changes_rx, relay_rx);
        loop {
            processed_owner.update_indices();
            let batch_size_maybe = processed_owner
                .fill_message_batch(&mut messages_rx, &mut buffer)
                .await;
            let Some(_) = batch_size_maybe else {
                info!("Geyser loop: messages channel closed");
                break;
            };

            if !buffer.message_batch.is_empty() {
                metrics::message_queue_size_dec_by(buffer.message_batch.len() as i64);

                let message_batch_arc = Arc::new(buffer.message_batch);
                processed_owner.send_batch(Arc::clone(&message_batch_arc));

                if block_reconstruction_tx
                    .send(BlockReconstructionMessage::BroadcastBatch(
                        message_batch_arc,
                    ))
                    .is_ok()
                {
                    metrics::block_reconstruction_queue_size_inc();
                }

                buffer.message_batch = Vec::with_capacity(MESSAGE_BATCH_SIZE);
            }

            if let Some(message) = buffer.seal_gated.take() {
                metrics::message_queue_size_dec();

                if block_reconstruction_tx
                    .send(BlockReconstructionMessage::SealGated(message))
                    .is_ok()
                {
                    metrics::block_reconstruction_queue_size_inc();
                }
            }
        }
    }
}
