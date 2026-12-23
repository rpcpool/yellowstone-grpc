//! geyser_loop's state as the processed owner, and the owner's work between two plugin
//! batches.

#![allow(rustdoc::private_intra_doc_links)]

#[cfg(doc)]
use crate::grpc::GrpcService;
use {
    crate::{
        geyser::RelayedItem,
        grpc::{BroadcastedMessage, SubscriberChannels},
        plugin::message::{CommitmentLevel, Message},
        reverse_index::{IndexChange, OwnerIndexes},
        stream::{BatchStream, BatchStreamExt, Buffer},
    },
    std::pin::Pin,
    tokio::{
        sync::mpsc,
        time::{sleep_until, Sleep},
    },
};

/// What [`GrpcService::geyser_loop`] does between two plugin batches as the processed owner: it
/// sends what block reconstruction relays, takes in the index changes of processed clients, and
/// runs index slices.
///
/// # Examples
///
/// ```ignore
/// let mut processed_owner = ProcessedOwner::new(broadcast, index_changes_rx, relay_rx);
/// loop {
///     processed_owner.update_indices();
///     if processed_owner.fill_message_batch(&mut messages_rx, &mut buffer).await.is_none() {
///         break;
///     }
///     let message_batch = std::mem::replace(&mut buffer.message_batch, Vec::with_capacity(1024));
///     processed_owner.send_batch(Arc::new(message_batch));
/// }
/// ```
pub struct ProcessedOwner {
    /// The owner's indexes. Every batch sent at processed goes through them.
    owner_indexes: OwnerIndexes,
    /// The index changes of processed clients, and every client's last leave.
    index_changes_rx: mpsc::UnboundedReceiver<IndexChange>,
    /// What block reconstruction relays: its processed batches and its replays.
    relay_rx: mpsc::UnboundedReceiver<RelayedItem>,
    /// Fires at [`OwnerIndexes::next_index_slice_at`].
    index_slice_timer: Pin<Box<Sleep>>,
}

impl ProcessedOwner {
    /// Creates geyser_loop's state as the processed owner, with no indexed subscriber yet.
    ///
    /// # Arguments
    ///
    /// * `broadcast` - The broadcast channels its [`OwnerIndexes`] broadcast on.
    /// * `index_changes_rx` - The index changes of processed clients, and every client's last
    ///   leave.
    /// * `relay_rx` - What block reconstruction relays.
    ///
    /// # Returns
    ///
    /// The processed owner, whose index slice timer fires at once.
    ///
    /// # Panics
    ///
    /// Panics outside a tokio runtime, as [`sleep_until`] does.
    pub fn new(
        broadcast: SubscriberChannels,
        index_changes_rx: mpsc::UnboundedReceiver<IndexChange>,
        relay_rx: mpsc::UnboundedReceiver<RelayedItem>,
    ) -> Self {
        let owner_indexes = OwnerIndexes::new(broadcast);
        let index_slice_timer = Box::pin(sleep_until(owner_indexes.next_index_slice_at()));
        Self {
            owner_indexes,
            index_changes_rx,
            relay_rx,
            index_slice_timer,
        }
    }

    /// Updates the indices: takes in the queued index changes, and runs an index slice when
    /// [`OwnerIndexes::index_slice_is_overdue`] holds. It never waits, and spends no tokio budget.
    #[inline]
    pub fn update_indices(&mut self) {
        self.owner_indexes
            .take_queued_work(&mut self.index_changes_rx, self.index_slice_timer.as_mut());
    }

    /// Fills `buffer` with the plugin's next batch.
    ///
    /// While it waits, it takes the first ready arm of a `biased` `select!`, in this order: the
    /// relay, so a ready raw batch does not go ahead of a relayed item; the plugin's next batch,
    /// which ends the call; an index change that arrives while it waits; and the index slice
    /// timer, while index work waits. After each arm but the batch, it calls
    /// [`ProcessedOwner::update_indices`], as the caller does before each call. So an index change
    /// lands between two sends, and an idle slice runs only when the other arms read `Pending`, at
    /// most once per slice interval.
    ///
    /// The relay arm sends every item queued when it reads the first one, for one unit of
    /// tokio's cooperative budget, as a read of the plugin's next batch does. With one unit per
    /// item, a burst of replay answers spends the budget of 128 units per poll. The task then
    /// waits in its worker's defer list until the worker parks or runs its maintenance, and the
    /// plugin's batches wait with it.
    ///
    /// # Arguments
    ///
    /// * `messages_rx` - The plugin's messages.
    /// * `buffer` - Gets the plugin's next batch.
    ///
    /// # Returns
    ///
    /// What [`BatchStreamExt::next_batch`] gives: the number of messages read, or [`None`] once
    /// the plugin's channel has closed.
    pub async fn fill_message_batch<St, B>(
        &mut self,
        messages_rx: &mut St,
        buffer: &mut B,
    ) -> Option<usize>
    where
        St: BatchStream<Item = Message> + Unpin,
        B: Buffer<Message> + Unpin,
    {
        loop {
            tokio::select! {
                biased;
                Some(relayed_item) = self.relay_rx.recv() => {
                    send_relayed_item(&mut self.owner_indexes, relayed_item);
                    for _ in 0..self.relay_rx.len() {
                        let Ok(relayed_item) = self.relay_rx.try_recv() else {
                            break;
                        };
                        send_relayed_item(&mut self.owner_indexes, relayed_item);
                    }
                }
                batch_size_maybe = messages_rx.next_batch(buffer) => return batch_size_maybe,
                Some(index_change) = self.index_changes_rx.recv() => {
                    self.owner_indexes.take_index_change(index_change);
                }
                () = &mut self.index_slice_timer, if self.owner_indexes.has_index_work() => {
                    let index_slice_timer = self.index_slice_timer.as_mut();
                    self.owner_indexes.run_index_slice_and_reset_timer(index_slice_timer, || {
                        messages_rx.has_queued_item()
                    });
                }
            }
            self.update_indices();
        }
    }

    /// Sends `message_batch` at processed through the owner's [`OwnerIndexes`].
    ///
    /// # Arguments
    ///
    /// * `message_batch` - The batch to send.
    #[inline]
    pub fn send_batch(&mut self, message_batch: BroadcastedMessage) {
        self.owner_indexes
            .send_batch(CommitmentLevel::Processed, message_batch);
    }
}

/// Sends a relayed batch at processed through `owner_indexes`, or answers a replay request.
///
/// # Arguments
///
/// * `owner_indexes` - The indexes of [`GrpcService::geyser_loop`], the sender at processed.
/// * `relayed_item` - What block reconstruction relayed.
fn send_relayed_item(owner_indexes: &mut OwnerIndexes, relayed_item: RelayedItem) {
    match relayed_item {
        RelayedItem::Batch(relayed_batch) => {
            owner_indexes.send_batch(CommitmentLevel::Processed, relayed_batch)
        }
        RelayedItem::Answer(response_tx, replayed_response) => {
            let _ = response_tx.send(replayed_response);
        }
    }
}
