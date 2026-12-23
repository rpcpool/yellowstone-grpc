//! [`GrpcService::block_reconstruction_loop`], the only sender at confirmed and finalized, and
//! where it stands against the broadcast channels.

#![allow(rustdoc::private_intra_doc_links)]

use {
    crate::{
        bank_thread::BankThread,
        block_reconstruction::block_machine::BlockMachineStorage,
        geyser::{let_woken_task_run_first, RelayedItem},
        geyser_subscriber::{BankSpan, ReplayCut},
        grpc::{
            BroadcastedMessage, GrpcService, Replay, ReplayResponseMessageType, ReplayedResponse,
            SubscriberChannels,
        },
        metrics,
        plugin::message::{CommitmentLevel, Message, MessageSlot, SlotStatus},
        reverse_index::{IndexChange, OwnerIndexes},
        stream::{BatchStream, BatchStreamExt},
    },
    log::info,
    prost_types::Timestamp,
    solana_clock::{BankId, Slot},
    std::{
        collections::HashMap,
        sync::{
            atomic::{AtomicU64, Ordering},
            Arc,
        },
        time::SystemTime,
    },
    tokio::{
        sync::{mpsc, oneshot},
        time::sleep_until,
    },
};

/// What geyser_loop hands to block reconstruction, named by whether it was broadcast: that,
/// not how many messages it holds, decides whether it can be a replay cut.
#[derive(Clone)]
pub enum BlockReconstructionMessage {
    /// A batch geyser_loop broadcast on the processed channel before handing it over: this
    /// very `Arc`, so a client can find it on its live receiver by pointer.
    BroadcastBatch(Arc<Vec<Message>>),
    /// An event never in a raw batch: a block meta, footer or commitment status,
    /// which block reconstruction holds until the bank seals and then sends in its own
    /// batches.
    SealGated(Message),
}

/// Where block reconstruction stands against the broadcast channels (live), so each replay it builds
/// can say where it ends: its [`ReplayCut`], made by [`BroadcastPosition::cut`].
///
/// A replay is built at one moment, R, but the client's live receiver was subscribed earlier,
/// at L. To join the two, the client needs R as a point on the channel. Two kinds of batches
/// feed the processed channel:
///
/// - [`GrpcService::geyser_loop`] broadcasts the raw batches (accounts, transactions, entries,
///   lifecycle statuses) as they arrive from the plugin, then hands each to block
///   reconstruction;
/// - [`GrpcService::block_reconstruction_loop`] relays what it builds once a bank seals:
///   its Block, footer and block meta, and its commitment statuses.
///
/// So R is two batches: the last raw batch block reconstruction took in from geyser_loop, and
/// the last batch it sent itself. Both are kept here as the very `Arc` that went out, so
/// the client can find them on its receiver with [`Arc::ptr_eq`]. The confirmed and finalized
/// channels are fed by block reconstruction, so only the second batch counts for them.
///
/// ```text
/// time ──────────────────────────────────────────►
/// channel:   b1   b2   b3   b4   b5   b6
///          L                R
/// replay:    b1   b2   b3   b4
/// live:      b1   b2   b3   b4   b5   b6
///                      ▲    ▲
///              last_sent    last_taken_in
/// ```
///
/// It is updated by [`GrpcService::take_in`]. When a replay is built, [`Self::cut`] makes the
/// replay's [`ReplayCut`] from it.
///
/// # Examples
///
/// ```ignore
/// let mut position = BroadcastPosition::default();
/// // In `take_in`: record each raw batch taken in, and send each built batch through `send`.
/// position.last_taken_in = Some(Arc::clone(&batch));
/// position.send(CommitmentLevel::Processed, block_messages);
/// // When building a replay at `commitment`:
/// let cut = position.cut(commitment);
/// ```
#[derive(Default)]
struct BroadcastPosition {
    /// The last raw batch taken in from geyser_loop. Raw batches go out on the processed
    /// channel only.
    last_taken_in: Option<BroadcastedMessage>,
    /// The last batch block reconstruction sent on each channel, indexed by
    /// [`Self::index`]: processed, confirmed, finalized.
    last_sent: [Option<BroadcastedMessage>; 3],
    /// Banks whose block, block meta and Processed status went out at processed, with their
    /// slot. A bank sealed but not in here is still waiting for its Processed status, so a
    /// processed replay sends only its data. Pruned below the oldest replayable slot.
    sent_at_processed: HashMap<BankId, Slot>,
    /// Processed replays waiting for the next raw batch taken in. See
    /// [`ReplayCut::next_taken_in`].
    waiting_next_taken_in: Vec<oneshot::Sender<BroadcastedMessage>>,
    /// The confirmed and finalized batches of the current pass, in send order. At the end of
    /// the pass, [`GrpcService::take_in`] sends them through block reconstruction's
    /// [`OwnerIndexes`].
    held_batches: Vec<(CommitmentLevel, BroadcastedMessage)>,
    /// The processed batches of the current pass, in send order. [`GrpcService::take_in`]
    /// relays them to geyser_loop before the held batches when the pass seals a bank at
    /// processed, and last in the pass otherwise.
    held_relays: Vec<BroadcastedMessage>,
}

impl BroadcastPosition {
    /// The slot in [`Self::last_sent`] for a commitment channel.
    ///
    /// # Arguments
    ///
    /// * `commitment` - The channel.
    ///
    /// # Returns
    ///
    /// `0` for processed, `1` for confirmed, `2` for finalized.
    const fn index(commitment: CommitmentLevel) -> usize {
        match commitment {
            CommitmentLevel::Processed => 0,
            CommitmentLevel::Confirmed => 1,
            CommitmentLevel::Finalized => 2,
        }
    }

    /// Holds `messages` for the `commitment` channel until the end of the pass, in
    /// [`Self::held_relays`] at processed and in [`Self::held_batches`] otherwise, and records
    /// it as that channel's last batch sent.
    ///
    /// # Arguments
    ///
    /// * `commitment` - The channel to send on.
    /// * `messages` - The batch to send.
    fn send(&mut self, commitment: CommitmentLevel, messages: BroadcastedMessage) {
        if commitment == CommitmentLevel::Processed {
            self.held_relays.push(Arc::clone(&messages));
        } else {
            self.held_batches.push((commitment, Arc::clone(&messages)));
        }
        self.last_sent[Self::index(commitment)] = Some(messages);
    }

    /// Relays the held processed batches to geyser_loop in send order.
    ///
    /// # Arguments
    ///
    /// * `relay_tx` - The relay to [`GrpcService::geyser_loop`].
    ///
    /// # Returns
    ///
    /// `true` if it relayed a batch, and `false` if no batch was held.
    fn relay_held_batches(&mut self, relay_tx: &mpsc::UnboundedSender<RelayedItem>) -> bool {
        let relays_a_batch = !self.held_relays.is_empty();
        for held_relay in self.held_relays.drain(..) {
            let _ = relay_tx.send(RelayedItem::Batch(held_relay));
        }
        relays_a_batch
    }

    /// Where a replay at `commitment` built now ends. At processed, it also registers the
    /// replay for the next raw batch taken in.
    ///
    /// The cut means the same at every commitment: where the replay ends on that channel. It
    /// needs more at processed only because that channel has two kinds of batches out of step:
    ///
    /// ```text
    /// plugin ──► geyser_loop ──(1) broadcast raw batch ──────────────► processed channel
    ///                 │                                                      ▲
    ///                 └──(2) hand over ──► block reconstruction ──(3) Block, meta, statuses
    ///                                      (builds the replay)
    /// ```
    ///
    /// - Processed: [`GrpcService::geyser_loop`] broadcasts a raw batch at (1) before block
    ///   reconstruction takes it in at (2), so whether a raw batch is in the replay depends on
    ///   whether it was taken in: [`ReplayCut::last_taken_in`]. One raw batch can be broadcast
    ///   before the client subscribed and handed over after the replay was built, in neither:
    ///   [`ReplayCut::next_taken_in`]. Block reconstruction's own batches at (3) are cut by
    ///   [`ReplayCut::last_sent`].
    /// - Confirmed and finalized: block reconstruction sends a bank's whole content there
    ///   itself, when the bank reaches that level, and builds the replay between two of its own
    ///   sends. Everything up to [`ReplayCut::last_sent`] is in the replay, everything after
    ///   is not, and no raw batch is in flight between two tasks: `last_taken_in` and
    ///   `next_taken_in` are [`None`]. The lifecycle statuses it also sends there are never in a
    ///   replay, so the client drops none of them, on either side of the cut.
    ///
    /// # Arguments
    ///
    /// * `commitment` - The replay's commitment.
    ///
    /// # Returns
    ///
    /// The [`ReplayCut`]: [`ReplayCut::last_taken_in`] and [`ReplayCut::next_taken_in`] at
    /// processed only, and [`ReplayCut::last_sent`] for the `commitment` channel.
    fn cut(&mut self, commitment: CommitmentLevel) -> ReplayCut {
        let processed = commitment == CommitmentLevel::Processed;
        ReplayCut {
            last_taken_in: processed.then(|| self.last_taken_in.clone()).flatten(),
            last_sent: self.last_sent[Self::index(commitment)].clone(),
            next_taken_in: processed.then(|| {
                let (tx, rx) = oneshot::channel();
                self.waiting_next_taken_in.push(tx);
                rx
            }),
        }
    }
}

pub type ReplayStoredSlotsRequest = (CommitmentLevel, Slot, oneshot::Sender<ReplayedResponse>);

impl GrpcService {
    /// Rebuilds banks from what geyser_loop hands over, sends each bank at every commitment level
    /// it reaches, and builds the replays.
    ///
    /// It is the only sender at confirmed and finalized, through its [`OwnerIndexes`]. Its
    /// processed batches, and each replay behind them, go on the relay to
    /// [`GrpcService::geyser_loop`], the only sender at processed. Every batch it sends goes
    /// through [`BroadcastPosition::send`], so [`BroadcastPosition::cut`] can tell a replay where
    /// it ends. An index change lands between two passes. Each pass starts by taking in at most
    /// [`MAX_INDEX_CHANGES_PER_PASS`](crate::reverse_index::MAX_INDEX_CHANGES_PER_PASS) queued
    /// changes, so a change waits for one pass or one replay build, plus one pass per 64 changes
    /// queued ahead of it, however far behind the queue is.
    ///
    /// Index work runs in slices: at the top of a pass once it is overdue, or in the last arm of
    /// the `select!`, the index slice timer, once the other arms read `Pending`.
    ///
    /// A relay wakes geyser_loop into this worker's LIFO slot, which no other worker steals
    /// from, so geyser_loop waits there until this task's poll ends. So a pass that seals a bank
    /// at processed relays first, then lets geyser_loop run with [`let_woken_task_run_first`]
    /// before its confirmed and finalized sends. Any other pass relays only at its end, after
    /// them, and lets geyser_loop run once the pass has stored the oldest replayable slot,
    /// before the next pass takes in a change or runs a slice. A replay's answer goes on the
    /// relay too, and geyser_loop runs right after it.
    ///
    /// It builds a replay only after the queue reads empty, on a read made after it took the
    /// request. Everything in the queue went out live, maybe before the client subscribed, so
    /// the replay must hold all of it. A request for a slot older than every stored slot gets
    /// [`ReplayedResponse::Lagged`] straight on its oneshot.
    ///
    /// # Arguments
    ///
    /// * `messages_rx` - What geyser_loop hands over, in order.
    /// * `broadcast` - The broadcast channels its [`OwnerIndexes`] broadcast on.
    /// * `index_changes_rx` - The index changes of confirmed and finalized clients, and every
    ///   client's last leave.
    /// * `relay_tx` - The relay to geyser_loop, for the processed batches and the replays.
    /// * `replay_stored_slots_rx` - The replay requests, or [`None`] when replay is off.
    /// * `replay_first_available_slot` - Set to the oldest replayable slot after each pass, or
    ///   [`None`] when replay is off.
    /// * `replay_stored_slots` - How many slots of sealed banks to keep for replay.
    /// * `bank_thread` - Takes the banks of the slots evicted in each pass, and the banks sealed
    ///   in it.
    #[allow(clippy::too_many_arguments)]
    pub async fn block_reconstruction_loop<St>(
        mut messages_rx: St,
        broadcast: SubscriberChannels,
        mut index_changes_rx: mpsc::UnboundedReceiver<IndexChange>,
        relay_tx: mpsc::UnboundedSender<RelayedItem>,
        replay_stored_slots_rx: Option<mpsc::Receiver<ReplayStoredSlotsRequest>>,
        replay_first_available_slot: Option<Arc<AtomicU64>>,
        replay_stored_slots: u64,
        bank_thread: BankThread,
    ) where
        St: BatchStream<Item = BlockReconstructionMessage> + Unpin + Send + 'static,
    {
        let (_tx, rx) = mpsc::channel(1);
        let mut replay_stored_slots_rx = replay_stored_slots_rx.unwrap_or(rx);

        let mut block_machine = BlockMachineStorage::new(replay_stored_slots as usize);
        let mut position = BroadcastPosition::default();

        const BUFFERED_MESSAGES_CAPACITY: usize = 1024;
        let mut buffered_messages = Vec::with_capacity(BUFFERED_MESSAGES_CAPACITY);
        let mut owner_indexes = OwnerIndexes::new(broadcast);
        let index_slice_timer = sleep_until(owner_indexes.next_index_slice_at());
        tokio::pin!(index_slice_timer);
        // A replay request taken from its channel, built once the queue reads empty again.
        let mut pending_replay: Option<ReplayStoredSlotsRequest> = None;

        loop {
            owner_indexes.take_queued_work(&mut index_changes_rx, index_slice_timer.as_mut());
            // Biased, queue first: a replay is built only once the queue reads empty, so it holds
            // every batch geyser_loop handed over before the request. Those went out live, maybe
            // before the client subscribed; one left queued would be in neither stream.
            //
            // That read must come after the request was taken. The two arms are read one after
            // the other, not at once: geyser_loop can hand over two batches, and the client
            // subscribe and send its request, between an empty queue read and the request read.
            // So the request arm only stores the request, and the replay is built in the next
            // pass, after a fresh queue read.
            //
            // The queue also reads `Pending` when tokio's per-task budget runs out, with items
            // still queued. The build arm is then `Pending` too: `consume_budget` is on the same
            // budget, as is the request channel. Don't put an arm that is always ready after the
            // queue arm, and don't drain with `now_or_never`.
            tokio::select! {
                biased;

                maybe = messages_rx.next_batch(&mut buffered_messages) => {
                    let Some(buffered_size) = maybe else {
                        info!("Block reconstruction loop: messages channel closed");
                        break;
                    };

                    metrics::block_reconstruction_queue_size_dec_by(buffered_size as i64);
                    let relayed_at_pass_end = Self::take_in(&mut block_machine, &mut owner_indexes, &relay_tx, &bank_thread, &mut position, buffered_messages.drain(..)).await;

                    let min_replayable_slot = block_machine.min_replayable_slot();
                    if let (Some(min_slot), Some(replay_first_available_slot)) = (min_replayable_slot, replay_first_available_slot.as_ref()) {
                        replay_first_available_slot.store(min_slot, Ordering::Relaxed);
                    }
                    if relayed_at_pass_end {
                        let_woken_task_run_first().await;
                    }
                },
                // The queue read just above came after the request was taken.
                _ = tokio::task::coop::consume_budget(), if pending_replay.is_some() => {
                    let Some((commitment, replay_slot, tx)) = pending_replay.take() else {
                        continue;
                    };
                    if let Some(slot) = block_machine.min_replayable_slot() {
                        if replay_slot < slot {
                            let _ = tx.send(ReplayedResponse::Lagged(slot));
                            continue;
                        }
                    }
                    let min_solana_commitment = match commitment {
                        CommitmentLevel::Processed => solana_commitment_config::CommitmentLevel::Processed,
                        CommitmentLevel::Confirmed => solana_commitment_config::CommitmentLevel::Confirmed,
                        CommitmentLevel::Finalized => solana_commitment_config::CommitmentLevel::Finalized,
                    };

                    // Each slot has up to 9 entries: data batch split around CreatedBank, block, footer, block meta and 3 slot statuses.
                    let mut replayed_messages = Vec::with_capacity(9 * replay_stored_slots as usize);
                    let replayed_slot_iter = block_machine.replay_from_slot(replay_slot, min_solana_commitment);

                    // We need only an estimated timestamp for the replayed slot messages, so we can use the same timestamp for all of them.
                    let created_at = Timestamp::from(SystemTime::now());
                    // The span of bank ids pushed, noted per bank so the client needs no pass over the messages.
                    let mut bank_id_span: Option<BankSpan> = None;

                    for replayed_slot in replayed_slot_iter {
                        let bank_id = replayed_slot.frozen_block.bank_id();
                        bank_id_span.get_or_insert(BankSpan::new(bank_id)).include(bank_id);

                        // 1st Put data (account/txn/entries) with the bank's CreatedBank where it arrived live:
                        // after the account writes made while the bank was constructed.
                        let bank_messages = replayed_slot.frozen_block.messages();
                        let created_bank_index = replayed_slot.frozen_block.created_bank_index();
                        // A client with index keys reads only what the key index finds, on both sides.
                        replayed_messages.push(ReplayResponseMessageType::SealedBank {
                            bank_id,
                            range: 0..created_bank_index,
                            messages: Arc::clone(&bank_messages),
                            key_index: replayed_slot.key_index.cloned(),
                        });
                        replayed_messages.push(ReplayResponseMessageType::Single(Message::Slot(replayed_slot.frozen_block.created_bank())));
                        replayed_messages.push(ReplayResponseMessageType::SealedBank {
                            bank_id,
                            range: created_bank_index..bank_messages.len(),
                            messages: bank_messages,
                            key_index: replayed_slot.key_index.cloned(),
                        });

                        // A bank sealed but not yet out at processed: its block, block meta and
                        // statuses go out live, when its Processed status arrives.
                        if commitment == CommitmentLevel::Processed
                            && !position.sent_at_processed.contains_key(&replayed_slot.frozen_block.bank_id())
                        {
                            continue;
                        }

                        // 2nd Put the reconstructed block, then the block summary — mirrors the
                        // live broadcast path so `blocks` subscribers can resume via `from_slot`
                        replayed_messages.push(ReplayResponseMessageType::Single(Message::Block(replayed_slot.frozen_block.get_message_block())));

                        // 3rd Put block footer, which must come before the block summary
                        if let Some(block_footer) = replayed_slot.frozen_block.get_block_footer() {
                            replayed_messages.push(ReplayResponseMessageType::Single(Message::BlockFooter(block_footer)));
                        }

                        // 4th Put block summary
                        replayed_messages.push(ReplayResponseMessageType::Single(Message::BlockMeta(replayed_slot.frozen_block.get_block_meta())));

                        // 5th Put slot status
                        for slot_update in replayed_slot.slot_status_messages.iter() {
                            bank_id_span.get_or_insert(BankSpan::new(slot_update.bank_id)).include(slot_update.bank_id);
                            let slot_message = Message::Slot(Arc::new(MessageSlot {
                                slot: slot_update.slot,
                                parent: slot_update.parent_slot,
                                status: match slot_update.commitment {
                                    solana_commitment_config::CommitmentLevel::Processed => SlotStatus::Processed,
                                    solana_commitment_config::CommitmentLevel::Confirmed => SlotStatus::Confirmed,
                                    solana_commitment_config::CommitmentLevel::Finalized => SlotStatus::Finalized,
                                },
                                dead_error: None,
                                created_at,
                                bank_id: Some(slot_update.bank_id),
                            }));
                            replayed_messages.push(ReplayResponseMessageType::Single(slot_message));
                        }
                    }

                    // 6th At processed, the banks still open: what they sent so far. The rest comes live.
                    if commitment == CommitmentLevel::Processed {
                        let mut unsealed: Vec<_> = block_machine.unsealed_banks(replay_slot).collect();
                        unsealed.sort_unstable_by_key(|(slot, bank_id, _)| (*slot, *bank_id));
                        for (_, bank_id, messages) in unsealed {
                            bank_id_span.get_or_insert(BankSpan::new(bank_id)).include(bank_id);
                            replayed_messages.push(ReplayResponseMessageType::Batch(Arc::new(messages.to_vec()), 0..messages.len()));
                        }
                    }

                    let _ = relay_tx.send(RelayedItem::Answer(tx, ReplayedResponse::Messages(Replay {
                        messages: replayed_messages,
                        bank_id_span,
                        cut: position.cut(commitment),
                    })));
                    let_woken_task_run_first().await;
                }
                Some(index_change) = index_changes_rx.recv() => {
                    owner_indexes.take_index_change(index_change);
                }
                Some(request) = replay_stored_slots_rx.recv(), if pending_replay.is_none() => {
                    pending_replay = Some(request);
                }
                // A Sleep reads Pending when the budget is spent, so the queue rule above holds.
                () = &mut index_slice_timer, if owner_indexes.has_index_work() => {
                    owner_indexes.run_index_slice_and_reset_timer(index_slice_timer.as_mut(), || {
                        messages_rx.has_queued_item()
                    });
                }
                else => {
                    // No new messages and replay request channel closed, can only happen on shutdown
                    info!("Block reconstruction loop: replay_stored_slots channel closed");
                    break;
                }
            }
        }
    }

    /// Takes `messages` into `block_machine` and sends the banks they complete, at each level
    /// they reach. The [`BankThread`] frees the banks of the slots evicted in the pass, since
    /// freeing a whole bank takes milliseconds, and builds the key indexes of the banks sealed in
    /// it.
    ///
    /// The lifecycle statuses of a raw batch, except [`CreatedBank`](SlotStatus::CreatedBank), go
    /// to confirmed and finalized as they land. Every batch waits for the end of the pass. Then
    /// the confirmed and finalized ones, in [`BroadcastPosition::held_batches`], go out through
    /// `owner_indexes` in order. The processed ones, in [`BroadcastPosition::held_relays`], go on
    /// the relay to [`GrpcService::geyser_loop`] last: the relay wakes geyser_loop into this
    /// worker's LIFO slot, where it waits for whatever the pass does after it. A pass that seals
    /// a bank at processed relays them first instead, and lets geyser_loop run with
    /// [`let_woken_task_run_first`] before its confirmed and finalized sends, so a block meta at
    /// processed never waits for their delivery.
    ///
    /// # Arguments
    ///
    /// * `block_machine` - The banks being reconstructed.
    /// * `owner_indexes` - Sends the confirmed and finalized batches.
    /// * `relay_tx` - The relay to geyser_loop.
    /// * `bank_thread` - Takes the banks of the slots evicted in the pass, and the banks sealed
    ///   in it.
    /// * `position` - Updated with what was taken in and sent.
    /// * `messages` - What geyser_loop handed over.
    ///
    /// # Returns
    ///
    /// `true` if the pass relayed at its end. geyser_loop then waits in this worker's LIFO slot
    /// until the caller lets it run with [`let_woken_task_run_first`].
    async fn take_in(
        block_machine: &mut BlockMachineStorage,
        owner_indexes: &mut OwnerIndexes,
        relay_tx: &mpsc::UnboundedSender<RelayedItem>,
        bank_thread: &BankThread,
        position: &mut BroadcastPosition,
        messages: impl Iterator<Item = BlockReconstructionMessage>,
    ) -> bool {
        const ALL_COMMITMENT_LEVELS: [CommitmentLevel; 3] = [
            CommitmentLevel::Processed,
            CommitmentLevel::Confirmed,
            CommitmentLevel::Finalized,
        ];

        for messages in messages {
            match messages {
                BlockReconstructionMessage::BroadcastBatch(messages) => {
                    let mut lifecycle_statuses = Vec::new();
                    for message in messages.iter() {
                        if let Message::Slot(slot_message) = message {
                            metrics::update_slot_plugin_status(
                                slot_message.status,
                                slot_message.slot,
                            );
                            if slot_message.status != SlotStatus::CreatedBank {
                                lifecycle_statuses.push(message.clone());
                            }
                        }

                        block_machine.add(message.clone());
                    }
                    if !lifecycle_statuses.is_empty() {
                        let lifecycle_statuses = Arc::new(lifecycle_statuses);
                        position.send(CommitmentLevel::Confirmed, Arc::clone(&lifecycle_statuses));
                        position.send(CommitmentLevel::Finalized, lifecycle_statuses);
                    }
                    for waiting in position.waiting_next_taken_in.drain(..) {
                        let _ = waiting.send(Arc::clone(&messages));
                    }
                    // A replay cut: the last batch geyser_loop broadcast before handing it over.
                    position.last_taken_in = Some(messages);
                }
                BlockReconstructionMessage::SealGated(message) => {
                    // Never a cut: it was not broadcast, so it reaches no live receiver. What
                    // block reconstruction makes of it, it sends itself, under `last_sent`.
                    if let Message::Slot(slot_message) = &message {
                        metrics::update_slot_plugin_status(slot_message.status, slot_message.slot);
                    }

                    block_machine.add(message);
                }
            }
        }

        let mut sealed_at_processed = false;
        while let Some((slot_update, frozen_block)) = block_machine.pop_ready_block() {
            let commitment_level = match slot_update.commitment {
                solana_commitment_config::CommitmentLevel::Processed => CommitmentLevel::Processed,
                solana_commitment_config::CommitmentLevel::Confirmed => CommitmentLevel::Confirmed,
                solana_commitment_config::CommitmentLevel::Finalized => CommitmentLevel::Finalized,
            };
            // At processed the bank's data, CreatedBank included, already went out as it arrived.
            // At confirmed and finalized this is the first time the bank goes out on that
            // channel: its CreatedBank, then its data.
            if commitment_level != CommitmentLevel::Processed {
                position.send(
                    commitment_level,
                    Arc::new(vec![Message::Slot(frozen_block.created_bank())]),
                );
                position.send(commitment_level, frozen_block.messages());
            } else {
                sealed_at_processed = true;
                position
                    .sent_at_processed
                    .insert(frozen_block.bank_id(), slot_update.slot);
            }

            let mut block_messages = Vec::with_capacity(3);
            block_messages.push(Message::Block(frozen_block.get_message_block()));
            if let Some(block_footer) = frozen_block.get_block_footer() {
                block_messages.push(Message::BlockFooter(block_footer));
            }
            block_messages.push(Message::BlockMeta(frozen_block.get_block_meta()));
            position.send(commitment_level, Arc::new(block_messages));

            // A status goes out on a channel only after the bank's content went out on it. The
            // lower channels have it already: they get just this status. This channel gets it
            // now: it gets every status up to this one, in order. The higher channels get them
            // when the bank reaches them.
            let created_at = Timestamp::from(SystemTime::now());
            let status = |status| {
                Message::Slot(Arc::new(MessageSlot {
                    slot: slot_update.slot,
                    parent: slot_update.parent_slot,
                    status,
                    dead_error: None,
                    created_at,
                    bank_id: Some(slot_update.bank_id),
                }))
            };
            let reached = ALL_COMMITMENT_LEVELS
                .iter()
                .position(|level| *level == commitment_level)
                .expect("one of all commitment levels");
            const ALL_COMMITMENT_STATUSES: [SlotStatus; 3] = [
                SlotStatus::Processed,
                SlotStatus::Confirmed,
                SlotStatus::Finalized,
            ];
            let this_status = Arc::new(vec![status(ALL_COMMITMENT_STATUSES[reached])]);
            for channel in &ALL_COMMITMENT_LEVELS[..reached] {
                position.send(*channel, Arc::clone(&this_status));
            }
            let statuses_so_far = if reached == 0 {
                this_status
            } else {
                Arc::new(
                    ALL_COMMITMENT_STATUSES[..=reached]
                        .iter()
                        .map(|level| status(*level))
                        .collect(),
                )
            };
            position.send(commitment_level, statuses_so_far);
        }
        if sealed_at_processed && !position.held_batches.is_empty() {
            position.relay_held_batches(relay_tx);
            let_woken_task_run_first().await;
        }
        for (commitment_level, held_batch) in position.held_batches.drain(..) {
            owner_indexes.send_batch(commitment_level, held_batch);
        }
        bank_thread.hand_over_banks(block_machine);

        if let Some(min_slot) = block_machine.min_replayable_slot() {
            position
                .sent_at_processed
                .retain(|_, slot| *slot >= min_slot);
        }
        position.relay_held_batches(relay_tx)
    }
}
