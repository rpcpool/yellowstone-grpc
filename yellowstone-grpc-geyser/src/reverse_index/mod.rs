//! Delivers updates straight into the queues of the clients whose index keys find them.
//!
//! Each commitment level has one owner, its only sender: `geyser_loop` at processed, and block
//! reconstruction at confirmed and finalized. An owner sends each batch through its
//! [`OwnerIndexes`], which delivers the batch to the indexed clients at that level, then broadcasts
//! it for the others.
//!
//! A client is indexed when its filter has index keys, from [`Filter::index_keys`]: every message
//! the filter matches carries one of them. Its [`IndexedSubscriber`] takes a slot in its owner's
//! [`ReversedIndex`], which claims each of those [`IndexKey`]s for the slot. For each message, the
//! owner probes the index keys it carries, such as an account's pubkey and owner program, and
//! collects each claiming slot once. It applies each candidate's filter with [`Filter::get_updates`]
//! for the exact match, and queues the updates straight into the client's queue, so only the
//! clients that get an update wake. A client whose filter gets [`None`] from [`Filter::index_keys`]
//! stays on the broadcast, and its own task filters every batch.
//!
//! A client joins and leaves by sending an [`IndexChange`] to its level's owner, which takes it in
//! between two of its sends. Each level has one sender, so a client that moves between the
//! broadcast and the index neither misses nor repeats an update at that level:
//!
//! - [`IndexChange::Prepare`] stages an indexed subscriber. The owner claims the indexed
//!   subscriber's keys in index slices, then answers, and the client reads its broadcast receiver
//!   meanwhile.
//! - [`IndexChange::Join`] makes an indexed subscriber live between two sends, and claims at once
//!   any of its keys not claimed yet. With the client's broadcast receiver, read to the end, the
//!   owner first delivers through the indexed subscriber what the receiver got since. A join
//!   without a receiver replaces the filter of the live subscriber with the same key list.
//! - [`IndexChange::Leave`] removes an indexed subscriber at once. A client that goes back to the
//!   broadcast asks for a receiver, which the owner subscribes right after its last indexed send.
//!
//! A client joins in two steps, once it has read its broadcast receiver to the end: an
//! [`IndexChange::Prepare`], then, once the owner answers, an [`IndexChange::Join`] with the
//! receiver. So the client reads its own backlog, and the owner drains only what the receiver got
//! since the client's last read. A filter change to other keys or another level leaves the index
//! for a receiver and joins again the same way. A change that keeps the key list [`Arc`] replaces
//! the live subscriber's filter in place.
//!
//! The owner claims and releases index keys in index slices, at its idle points. Every key of a
//! live subscriber holds a claim for its slot, and a departed slot is reused only once all its
//! claims are released. The config keys `reverse_index_interval` and `reverse_index_budget` set
//! the slices' [`IndexWorkLimits`].
//!
//! [`LeaveOnDrop`] sends the last leave when the client's task ends. An owner disconnects an
//! indexed client when its queue is full or closed, its filter panics, or its handed-over receiver
//! lagged. The owner records the reason, closes the queue behind what the queue holds, and cancels
//! the client's cancellation token.

pub mod bank_key_index;
pub mod claimed_key_table;
pub mod client_indexing;
pub mod key_claim_index;

use {
    crate::{
        grpc::{BroadcastedMessage, SubscribeSender, SubscriberChannels},
        metrics,
        plugin::{
            filter::{
                account_dictionary::{AccountDictionary, AccountPlace},
                message::{FilteredUpdate, FilteredUpdateFilters},
                Filter,
            },
            message::{CommitmentLevel, Message, MessageAccount},
        },
        util::stream::TrySendError,
    },
    foldhash::HashMap,
    key_claim_index::{KeyClaimIndex, MAX_SLOT_COUNT},
    prometheus::{IntCounter, IntGauge},
    solana_pubkey::Pubkey,
    std::{
        collections::VecDeque,
        num::NonZeroUsize,
        panic::{catch_unwind, AssertUnwindSafe},
        pin::Pin,
        sync::{Arc, OnceLock},
        time::Duration,
    },
    tokio::{
        sync::{
            broadcast::{self, error::TryRecvError},
            mpsc, oneshot,
        },
        time::{Instant, Sleep},
    },
    tokio_util::sync::CancellationToken,
    tonic::Status,
};
pub use {
    bank_key_index::{BankKeyIndex, BankKeyIndexBuilder, HashedIndexKeys},
    client_indexing::ClientIndexing,
};

/// The most keys an indexed filter has; one with more stays on the broadcast. It bounds one
/// subscriber's index work, and a join's claims made at once.
pub const MAX_INDEX_KEYS: usize = 8192;

/// The most index changes an owner takes in per pass.
pub const MAX_INDEX_CHANGES_PER_PASS: usize = 64;

/// The most index keys one index step claims or releases.
pub const INDEX_KEYS_PER_STEP: NonZeroUsize = NonZeroUsize::new(64).unwrap();

/// The most preparations one index slice answers, so the hand-overs that follow come spread out.
const MAX_ANSWERS_PER_INDEX_SLICE: usize = 8;

/// How many slice intervals index work waits before a slice runs at the top of a busy pass.
const INDEX_SLICE_OVERDUE_INTERVALS: u32 = 10;

/// How much index work an owner does, and how often.
///
/// Index work claims and releases index keys for index changes. The owner runs it in slices,
/// with [`OwnerIndexes::run_index_slice`], and each slice runs index steps of at most
/// `keys_per_step` keys.
///
/// # Examples
///
/// ```ignore
/// let index_work_limits = IndexWorkLimits {
///     slice_interval: Duration::from_millis(1),
///     slice_budget: Duration::from_micros(100),
///     keys_per_step: INDEX_KEYS_PER_STEP,
/// };
/// let (passthrough_subscriber_channels, index_changes_rxs) =
///     SubscriberChannels::new(1024, 1024, 1024).with_indexing(index_work_limits);
/// assert_eq!(passthrough_subscriber_channels.index_work_limits().keys_per_step.get(), 64);
/// ```
#[derive(Debug, Clone, Copy)]
pub struct IndexWorkLimits {
    /// The shortest time between two index slices.
    pub slice_interval: Duration,
    /// The longest one slice runs, plus one step.
    pub slice_budget: Duration,
    /// The most index keys one step claims or releases.
    pub keys_per_step: NonZeroUsize,
}

impl Default for IndexWorkLimits {
    /// The limits the plugin runs with unless its config sets others.
    ///
    /// # Returns
    ///
    /// A slice interval of 1 ms, a slice budget of 100 µs, and [`INDEX_KEYS_PER_STEP`]
    /// keys per step.
    fn default() -> Self {
        Self {
            slice_interval: Duration::from_millis(1),
            slice_budget: Duration::from_micros(100),
            keys_per_step: INDEX_KEYS_PER_STEP,
        }
    }
}

/// A key that finds candidate subscribers in an owner's index.
///
/// An owner indexes each indexed subscriber under its filter's index keys, and a message carries
/// the index keys of what it is about. A subscriber is a candidate for a message when the message
/// carries one of its index keys.
///
/// The per-kind keys, from [`IndexKey::Slots`] on, sort after every account, owner and transaction
/// key (the derived [`Ord`]), so they are the end of a sorted key list.
/// [`Filter::index_keys`] sorts its keys and drops repeats, so each key list is a set in that
/// order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum IndexKey {
    /// An update of the account with this pubkey.
    Account(Pubkey),
    /// An update of an account this program owns.
    Owner(Pubkey),
    /// A transaction whose account keys hold this pubkey.
    Transaction(Pubkey),
    /// Any [`Message::Slot`].
    Slots,
    /// Any [`Message::Entry`].
    Entries,
    /// Any [`Message::EntryUpdateParent`].
    UpdateParent,
    /// Any [`Message::BlockMeta`].
    BlocksMeta,
    /// Any [`Message::BlockFooter`].
    BlockFooter,
}

/// What a client claims in its owner's index, in the order of the claims.
#[derive(Debug, Default, PartialEq)]
pub struct IndexClaims {
    /// The places of its account filters in the account dictionary.
    pub account_places: Vec<AccountPlace>,
    /// The index keys of its other filters, sorted and without repeats.
    pub index_keys: Vec<IndexKey>,
}

impl IndexClaims {
    pub const fn len(&self) -> usize {
        self.account_places.len() + self.index_keys.len()
    }

    pub const fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// A client's receiver on one commitment level's broadcast channel.
type BroadcastReceiver = broadcast::Receiver<BroadcastedMessage>;

/// A client's change to its indexed subscriber, sent to the owner of its level and taken in by
/// [`OwnerIndexes::take_index_change`] between two of the owner's sends.
pub enum IndexChange {
    /// Stages the indexed subscriber. The owner claims its keys in index slices, then answers on
    /// the sender. The client keeps reading its broadcast receiver until then.
    Prepare(IndexedSubscriber, oneshot::Sender<()>),
    /// Makes the indexed subscriber live between two sends. With the receiver the client read to
    /// the end, the owner first delivers through the indexed subscriber what the receiver got
    /// since. Without one, when the session's live subscriber at this level holds the same key list
    /// [`Arc`], the owner only replaces that indexed subscriber's filter. Otherwise it claims at
    /// once every key the session has not claimed for this indexed subscriber, which is none after
    /// an answered [`IndexChange::Prepare`] of the same key list.
    Join(IndexedSubscriber, Option<BroadcastReceiver>),
    /// Removes the session's indexed subscriber at every level, staged or live, then answers the
    /// receiver request, if any, at once. The indexed subscriber's per-kind keys are released at
    /// once, and its other keys in later index steps.
    Leave(IndexLeave),
}

/// A client's leave: which indexed subscriber to remove, and whether the client wants a receiver
/// back.
pub struct IndexLeave {
    /// The session id of the indexed subscriber to remove.
    pub session_id: usize,
    /// A level and an answer sender, or [`None`]. With them, the owner answers with a receiver on
    /// that level's channel, subscribed right after its last indexed send.
    pub receiver_request: Option<(CommitmentLevel, oneshot::Sender<BroadcastReceiver>)>,
}

/// Sends a leave to the owners when it drops, so they remove the client's indexed subscriber once
/// the client's task ends. An indexed subscriber holds a clone of the client's queue sender, so an
/// indexed subscriber left behind would keep the client's stream open.
///
/// Both owners get the leave, unless [`LeaveOnDrop::leave_only`] named the owner that holds the
/// indexed subscriber, or said that none does.
///
/// # Examples
///
/// ```ignore
/// let mut leave_on_drop = LeaveOnDrop {
///     session_id: session.id,
///     index_change_txs: index_change_txs.clone().map(Some),
/// };
/// let _ = index_change_txs[0].send(IndexChange::Join(new_subscriber, Some(broadcast_rx)));
/// leave_on_drop.leave_only(Some(CommitmentLevel::Processed));
/// drop(leave_on_drop);
/// // geyser_loop gets a leave of `session.id` with no receiver request, and block
/// // reconstruction gets nothing.
/// ```
pub struct LeaveOnDrop {
    /// The client's session id.
    pub session_id: usize,
    /// The index change senders of `geyser_loop` and block reconstruction, in that order. Each
    /// sender left here gets the leave.
    pub index_change_txs: [Option<mpsc::UnboundedSender<IndexChange>>; 2],
}

impl LeaveOnDrop {
    /// Keeps only the sender of the owner that holds the client's indexed subscriber, staged or
    /// live.
    ///
    /// # Arguments
    ///
    /// * `subscriber_level` - The commitment level of the client's indexed subscriber, whose owner
    ///   gets the leave, or [`None`] when no owner holds an indexed subscriber of the client, and
    ///   no leave goes out.
    pub fn leave_only(&mut self, subscriber_level: Option<CommitmentLevel>) {
        let subscriber_owner_index = subscriber_level
            .map(|subscriber_level| usize::from(subscriber_level != CommitmentLevel::Processed));
        for (owner_index, index_change_tx) in self.index_change_txs.iter_mut().enumerate() {
            if subscriber_owner_index != Some(owner_index) {
                *index_change_tx = None;
            }
        }
    }
}

impl Drop for LeaveOnDrop {
    /// Sends an [`IndexChange::Leave`] with no receiver request to each owner whose sender is
    /// left, skipping an owner that has stopped.
    fn drop(&mut self) {
        for index_change_tx in self.index_change_txs.iter().flatten() {
            let client_leave = IndexLeave {
                session_id: self.session_id,
                receiver_request: None,
            };
            let _ = index_change_tx.send(IndexChange::Leave(client_leave));
        }
    }
}

/// Why an owner disconnects an indexed client.
enum DeliveryFailure {
    /// The client's queue has no room for an update.
    Full,
    /// The client's queue is closed.
    Closed,
    /// The client's filter panicked.
    Panicked,
    /// The receiver the client handed over lagged behind its channel.
    Lagged,
}

/// One client's entry in an owner's index: its filter and index keys, and what the owner needs
/// to deliver to the client and to disconnect it.
///
/// Clones share the client's queue, cancellation token, disconnect reason and message sent counter.
/// So `client_loop` keeps one from [`IndexedSubscriber::new`] as a template, sends a copy made by
/// [`IndexedSubscriber::with_filter`] with each filter, and reads
/// [`IndexedSubscriber::disconnect_reason`] from the template when it ends.
///
/// # Examples
///
/// ```ignore
/// let subscriber_template =
///     IndexedSubscriber::new(session.id, &session.subscriber_id, &stream_tx, &cancellation_token);
/// let index_claims = Arc::new(client_filter.index_claims().expect("an indexable filter"));
/// let new_subscriber = subscriber_template.with_filter(&client_filter, &index_claims);
/// owner_indexes.take_index_change(IndexChange::Join(new_subscriber, None));
/// // Once the client's task ends:
/// let disconnect_reason = subscriber_template.disconnect_reason();
/// ```
#[derive(Clone)]
pub struct IndexedSubscriber {
    /// The client's session id.
    session_id: usize,
    /// The client's filter, which makes the exact match for each candidate message.
    client_filter: Arc<Filter>,
    /// What the indexed subscriber claims for its filter.
    index_claims: Arc<IndexClaims>,
    /// The client's Subscribe queue.
    stream_tx: SubscribeSender,
    /// The client's cancellation token, cancelled when an owner disconnects the client.
    cancellation_token: CancellationToken,
    /// Why an owner disconnected the client, set once for every clone.
    disconnect_reason: Arc<OnceLock<&'static str>>,
    /// The sent-updates counter of the client's subscriber id, shared by every client with that id.
    message_sent_counter: IntCounter,
    /// The sent program buffer updates counter of the client's subscriber id, shared by every
    /// client with that id.
    program_buffer_update_sent_counter: IntCounter,
}

impl IndexedSubscriber {
    /// Creates a client's subscriber template, with the default filter, which matches nothing, and
    /// no keys.
    ///
    /// # Arguments
    ///
    /// * `session_id` - The client's session id.
    /// * `subscriber_id` - The subscriber id whose [`metrics::grpc_message_sent_counter`] the
    ///   indexed subscriber bumps for each queued update, and whose
    ///   [`metrics::program_buffer_update_sent_counter`] it bumps for each queued program buffer
    ///   update.
    /// * `stream_tx` - The client's Subscribe queue.
    /// * `cancellation_token` - The client's cancellation token.
    ///
    /// # Returns
    ///
    /// The template, which [`IndexedSubscriber::with_filter`] copies with a filter to index.
    pub fn new(
        session_id: usize,
        subscriber_id: &str,
        stream_tx: &SubscribeSender,
        cancellation_token: &CancellationToken,
    ) -> Self {
        Self {
            session_id,
            client_filter: Arc::default(),
            index_claims: Arc::default(),
            stream_tx: stream_tx.clone(),
            cancellation_token: cancellation_token.clone(),
            disconnect_reason: Arc::default(),
            message_sent_counter: metrics::grpc_message_sent_counter(subscriber_id),
            program_buffer_update_sent_counter: metrics::program_buffer_update_sent_counter(
                subscriber_id,
            ),
        }
    }

    /// Copies this indexed subscriber with a new filter and its keys.
    ///
    /// # Arguments
    ///
    /// * `client_filter` - The client's filter.
    /// * `index_claims` - The filter's claims, from [`Filter::index_claims`].
    ///
    /// # Returns
    ///
    /// The copy, which shares this indexed subscriber's queue, cancellation token, disconnect
    /// reason and sent counters.
    pub fn with_filter(
        &self,
        client_filter: &Arc<Filter>,
        index_claims: &Arc<IndexClaims>,
    ) -> Self {
        Self {
            client_filter: Arc::clone(client_filter),
            index_claims: Arc::clone(index_claims),
            ..self.clone()
        }
    }

    /// Why an owner disconnected the client, if one did.
    ///
    /// # Returns
    ///
    /// The disconnect reason, such as `client_channel_full`, or [`None`] while no owner has
    /// disconnected the client.
    pub fn disconnect_reason(&self) -> Option<&'static str> {
        self.disconnect_reason.get().copied()
    }

    /// The commitment level of the indexed subscriber's filter, which picks its owner and its
    /// reversed index.
    ///
    /// # Returns
    ///
    /// The filter's [`CommitmentLevel`], from [`Filter::get_commitment_level`].
    fn commitment_level(&self) -> CommitmentLevel {
        self.client_filter.get_commitment_level()
    }

    /// Applies the filter to `delivered_message` and queues each update it makes, without waiting.
    ///
    /// # Arguments
    ///
    /// * `delivered_message` - A message the indexed subscriber is a candidate for.
    ///
    /// # Returns
    ///
    /// `Ok(())` once every update is queued, or when the filter makes none.
    ///
    /// # Errors
    ///
    /// [`DeliveryFailure::Panicked`] if the filter panics, [`DeliveryFailure::Full`] if the queue
    /// has no room for an update, and [`DeliveryFailure::Closed`] if the queue is closed. The
    /// updates queued before the failure stay queued.
    fn queue_updates(&self, delivered_message: &Message) -> Result<(), DeliveryFailure> {
        let filtered_updates = catch_unwind(AssertUnwindSafe(|| {
            self.client_filter
                .get_updates(delivered_message, Some(self.commitment_level()))
        }))
        .map_err(|_| DeliveryFailure::Panicked)?;
        let is_program_buffer = delivered_message.is_program_buffer_update();
        filtered_updates
            .into_iter()
            .try_for_each(|filtered_update| self.queue_update(filtered_update, is_program_buffer))
    }

    /// Queues one update without waiting, and counts it.
    #[inline]
    fn queue_update(
        &self,
        filtered_update: FilteredUpdate,
        is_program_buffer: bool,
    ) -> Result<(), DeliveryFailure> {
        match self.stream_tx.try_send(Ok(filtered_update)) {
            Ok(()) => {
                self.message_sent_counter.inc();
                if is_program_buffer {
                    self.program_buffer_update_sent_counter.inc();
                }
                Ok(())
            }
            Err(TrySendError::Full(_)) => Err(DeliveryFailure::Full),
            Err(TrySendError::Closed(_)) => Err(DeliveryFailure::Closed),
        }
    }

    /// Disconnects the client for `delivery_failure`: records the reason, closes the queue behind
    /// what it holds, and cancels the client's cancellation token. Only the first call on any clone
    /// does anything.
    ///
    /// A full queue, a closed queue and a lagged receiver get the reasons and the error statuses
    /// that [`GrpcService::client_loop`](crate::grpc::GrpcService::client_loop) uses on the
    /// broadcast. A closed queue gets no status.
    ///
    /// # Arguments
    ///
    /// * `delivery_failure` - Why the owner disconnects the client.
    fn disconnect_client(&self, delivery_failure: DeliveryFailure) {
        let (disconnect_reason, status_message) = match delivery_failure {
            DeliveryFailure::Full => ("client_channel_full", Some("lagged to send an update")),
            DeliveryFailure::Closed => ("client_closed", None),
            DeliveryFailure::Panicked => ("filter_failed", Some("failed to apply the filter")),
            DeliveryFailure::Lagged => (
                "client_broadcast_lag",
                Some("lagged to receive geyser messages"),
            ),
        };
        if self.disconnect_reason.set(disconnect_reason).is_ok() {
            if let Some(status_message) = status_message {
                let last_item = Err(Status::internal(status_message));
                self.stream_tx.close_with(last_item);
            }
            self.cancellation_token.cancel();
        }
    }
}

/// An indexed subscriber whose keys the owner claims in index steps before it can go live.
struct StagedSubscriber {
    /// The indexed subscriber the client prepared, with its filter and key list.
    prepared_subscriber: IndexedSubscriber,
    /// The slot the keys are claimed for, at the indexed subscriber's level.
    staged_slot: u32,
    /// How many of the indexed subscriber's keys, from the first, the slot has claimed.
    claimed_key_count: usize,
    /// Answers the client once every key is claimed; [`None`] once answered.
    ready_tx: Option<oneshot::Sender<()>>,
    /// The sequence number of this staging, which its entry in `staging_order` carries.
    staging_sequence: u64,
}

/// Drops what a client leaves behind in a task of its own, since a long list takes milliseconds.
fn drop_in_own_task(left_behind: impl Send + 'static) {
    tokio::spawn(async move { drop(left_behind) });
}

/// Claims a retired slot still holds, released oldest first in index steps.
struct ClaimsToRelease {
    /// The retired slot, free once these claims are released.
    retired_slot: u32,
    /// The claims of the slot's last indexed subscriber.
    index_claims: Arc<IndexClaims>,
    /// How many of the keys, from the first, are released already.
    released_key_count: usize,
    /// The end of the claims to release, in the order of [`IndexClaims`].
    claimed_key_count: usize,
}

/// What one index step did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum IndexStep {
    /// No claim or release was left to do.
    NoWorkLeft,
    /// The step claimed or released index keys, and answered no preparation.
    Advanced,
    /// The step claimed the last key of a staged subscriber and answered its preparation.
    AnsweredPreparation,
}

/// Calls `visit_index_key` with each index key `keyed_message` carries.
///
/// An account carries its pubkey and its owner program. A transaction carries each of its account
/// keys. Any other kind carries its kind's index key, except a [`Message::Block`] or a deshred
/// message, which carry none. The live reversed index and [`BankKeyIndex`] use this one list.
///
/// # Arguments
///
/// * `keyed_message` - The message whose index keys to visit.
/// * `visit_index_key` - Gets each index key the message carries.
pub fn for_each_index_key(keyed_message: &Message, mut visit_index_key: impl FnMut(IndexKey)) {
    match keyed_message {
        Message::Account(message_account) => {
            let account_info = &message_account.account;
            visit_index_key(IndexKey::Account(account_info.pubkey));
            visit_index_key(IndexKey::Owner(account_info.owner));
        }
        Message::Transaction(message_transaction) => {
            for account_key in &message_transaction.transaction.account_keys {
                visit_index_key(IndexKey::Transaction(*account_key));
            }
        }
        Message::Slot(_) => visit_index_key(IndexKey::Slots),
        Message::Entry(_) => visit_index_key(IndexKey::Entries),
        Message::EntryUpdateParent(_) => visit_index_key(IndexKey::UpdateParent),
        Message::BlockMeta(_) => visit_index_key(IndexKey::BlocksMeta),
        Message::BlockFooter(_) => visit_index_key(IndexKey::BlockFooter),
        Message::Block(_) | Message::DeshredTransaction(_) | Message::DeshredUpdateParent(_) => {}
    }
}

/// One commitment level's indexed subscribers at an owner, each in a slot that claims its keys.
/// A departed slot is emptied at once, and reused only once its last claim is released.
pub struct ReversedIndex {
    /// Which slots claim each index key, and the hit words of the message being delivered.
    key_claim_index: KeyClaimIndex,
    /// The account filters of every client, live or not yet.
    account_dictionary: AccountDictionary,
    /// The names of each slot's filters that match the account being delivered, by slot number.
    matched_filters: Vec<FilteredUpdateFilters>,
    /// The slots with such a filter. It keeps its capacity.
    matched_slots: Vec<u32>,
    /// The live subscriber of each slot, by slot number: [`None`] for a free, staged or retired
    /// slot.
    slot_subscribers: Vec<Option<IndexedSubscriber>>,
    /// The session id each slot was last opened for, by slot number.
    slot_session_ids: Vec<usize>,
    /// The free slots; the last one freed is opened first.
    free_slots: Vec<u32>,
    /// The slot of each session's live subscriber. Index changes and failed deliveries read it.
    live_slots_by_session_id: HashMap<usize, u32>,
    /// The claims of retired slots that wait for release, oldest first. It keeps its capacity.
    claims_to_release: VecDeque<ClaimsToRelease>,
    /// How many index keys hold a claim, set after each claim and release.
    entries_gauge: IntGauge,
    /// Counts the messages that reach at least one live subscriber.
    index_hit_counter: IntCounter,
}

impl ReversedIndex {
    /// Creates an empty reversed index, whose metrics carry `commitment_level`.
    pub fn new(commitment_level: CommitmentLevel) -> Self {
        Self {
            key_claim_index: KeyClaimIndex::default(),
            account_dictionary: AccountDictionary::default(),
            matched_filters: Vec::new(),
            matched_slots: Vec::new(),
            slot_subscribers: Vec::new(),
            slot_session_ids: Vec::new(),
            free_slots: Vec::new(),
            live_slots_by_session_id: HashMap::default(),
            claims_to_release: VecDeque::new(),
            entries_gauge: metrics::reverse_index_entries_gauge(commitment_level),
            index_hit_counter: metrics::reverse_index_hit_counter(commitment_level),
        }
    }

    /// Sets the entries gauge to how many index keys and account filter places hold a claim.
    fn publish_entries(&self) {
        let claimed_key_count =
            self.key_claim_index.claimed_key_count() + self.account_dictionary.entry_count();
        self.entries_gauge.set(claimed_key_count as i64);
    }

    /// Opens a slot for a subscriber of the session: the last one freed, or a new one, which may widen
    /// the rows of slot bits. A reversed index has at most [`MAX_SLOT_COUNT`] slots.
    pub fn open_slot(&mut self, session_id: usize) -> u32 {
        let opened_slot = self.free_slots.pop().unwrap_or_else(|| {
            let new_slot = self.slot_subscribers.len();
            assert!(
                new_slot < MAX_SLOT_COUNT,
                "a reversed index has at most 2^30 slots"
            );
            self.slot_subscribers.push(None);
            self.matched_filters.push(FilteredUpdateFilters::new());
            self.slot_session_ids.push(session_id);
            self.key_claim_index.fit_slot(new_slot as u32);
            new_slot as u32
        });
        self.slot_session_ids[opened_slot as usize] = session_id;
        opened_slot
    }

    /// Makes a claim the slot does not hold yet, by its number in the order of [`IndexClaims`];
    /// `true` when a table shard grew.
    pub fn make_claim(
        &mut self,
        index_claims: &IndexClaims,
        claim_number: usize,
        claiming_slot: u32,
    ) -> bool {
        let account_places = &index_claims.account_places;
        if let Some(account_place) = account_places.get(claim_number) {
            self.account_dictionary.insert(claiming_slot, account_place);
            return false;
        }
        let index_key = &index_claims.index_keys[claim_number - account_places.len()];
        self.key_claim_index
            .claim_index_key(index_key, claiming_slot)
    }

    /// Releases a claim that [`ReversedIndex::make_claim`] made.
    fn release_claim(&mut self, index_claims: &IndexClaims, claim_number: usize, slot: u32) {
        let account_places = &index_claims.account_places;
        if let Some(account_place) = account_places.get(claim_number) {
            self.account_dictionary.remove(slot, account_place);
            return;
        }
        let index_key = &index_claims.index_keys[claim_number - account_places.len()];
        self.key_claim_index.release_index_key(index_key, slot);
    }

    /// Retires a slot that holds no live subscriber, and releases the claims of its claimed keys: the
    /// per-kind keys at once, the others in index steps. The slot is free once all are released.
    pub fn retire_slot(
        &mut self,
        retired_slot: u32,
        retired_subscriber: IndexedSubscriber,
        claimed_key_count: usize,
    ) {
        debug_assert!(self.slot_subscribers[retired_slot as usize].is_none());
        drop_in_own_task(retired_subscriber.client_filter);
        let index_claims = retired_subscriber.index_claims;
        let index_keys = &index_claims.index_keys;
        let first_per_kind_key =
            index_keys.partition_point(|index_key| *index_key < IndexKey::Slots);
        let per_kind_start =
            (index_claims.account_places.len() + first_per_kind_key).min(claimed_key_count);
        for claim_number in per_kind_start..claimed_key_count {
            self.release_claim(&index_claims, claim_number, retired_slot);
        }
        self.publish_entries();
        if per_kind_start == 0 {
            self.free_slots.push(retired_slot);
            return;
        }
        self.claims_to_release.push_back(ClaimsToRelease {
            retired_slot,
            index_claims,
            released_key_count: 0,
            claimed_key_count: per_kind_start,
        });
    }

    /// Removes the session's live subscriber, if it holds one, and retires its slot.
    pub fn depart_subscriber(&mut self, session_id: usize) {
        let Some(departed_slot) = self.live_slots_by_session_id.remove(&session_id) else {
            return;
        };
        let Some(departed_subscriber) = self.slot_subscribers[departed_slot as usize].take() else {
            return;
        };
        let claimed_key_count = departed_subscriber.index_claims.len();
        self.retire_slot(departed_slot, departed_subscriber, claimed_key_count);
    }

    /// Puts `joined_subscriber` in the slot of the session's live subscriber when both hold the same
    /// key list [`Arc`]; otherwise gives it back.
    pub fn replace_live_filter(
        &mut self,
        joined_subscriber: IndexedSubscriber,
    ) -> Option<IndexedSubscriber> {
        let live_slot = self
            .live_slots_by_session_id
            .get(&joined_subscriber.session_id);
        let live_subscriber =
            live_slot.and_then(|live_slot| self.slot_subscribers[*live_slot as usize].as_mut());
        match live_subscriber {
            Some(live_subscriber)
                if Arc::ptr_eq(
                    &live_subscriber.index_claims,
                    &joined_subscriber.index_claims,
                ) =>
            {
                drop_in_own_task(std::mem::replace(live_subscriber, joined_subscriber));
                None
            }
            _ => Some(joined_subscriber),
        }
    }

    /// Delivers what the receiver holds, then makes the subscriber live in its slot, which claims all
    /// its keys, and retires the session's earlier live slot. A failed delivery disconnects instead.
    pub fn make_subscriber_live(
        &mut self,
        live_subscriber: IndexedSubscriber,
        live_slot: u32,
        broadcast_rx: Option<BroadcastReceiver>,
    ) {
        if let Err(delivery_failure) = drain_into_subscriber(broadcast_rx, &live_subscriber) {
            live_subscriber.disconnect_client(delivery_failure);
            let claimed_key_count = live_subscriber.index_claims.len();
            self.retire_slot(live_slot, live_subscriber, claimed_key_count);
            return;
        }
        let session_id = live_subscriber.session_id;
        self.slot_subscribers[live_slot as usize] = Some(live_subscriber);
        let replaced_slot = self.live_slots_by_session_id.insert(session_id, live_slot);
        if let Some(replaced_slot) =
            replaced_slot.filter(|replaced_slot| *replaced_slot != live_slot)
        {
            if let Some(replaced_subscriber) = self.slot_subscribers[replaced_slot as usize].take()
            {
                let claimed_key_count = replaced_subscriber.index_claims.len();
                self.retire_slot(replaced_slot, replaced_subscriber, claimed_key_count);
            }
        }
    }

    /// Releases up to `keys_per_step` claims of the oldest retired slot, and frees the slot once all
    /// are released; `true` if any claim waited.
    pub fn release_queued_claims(&mut self, keys_per_step: usize) -> bool {
        let Some(mut claims_to_release) = self.claims_to_release.pop_front() else {
            return false;
        };
        let retired_slot = claims_to_release.retired_slot;
        let first_claim = claims_to_release.released_key_count;
        let release_end = (first_claim + keys_per_step).min(claims_to_release.claimed_key_count);
        for claim_number in first_claim..release_end {
            self.release_claim(&claims_to_release.index_claims, claim_number, retired_slot);
        }
        claims_to_release.released_key_count = release_end;
        if release_end == claims_to_release.claimed_key_count {
            self.free_slots.push(retired_slot);
            drop_in_own_task(claims_to_release);
        } else {
            self.claims_to_release.push_front(claims_to_release);
        }
        self.publish_entries();
        true
    }

    /// Delivers each message once to each live subscriber whose slot a key of the message finds,
    /// and counts each message that reaches a live subscriber as an index hit. A failed delivery
    /// departs that subscriber, so the batch releases only its per-kind keys.
    pub fn deliver_batch(&mut self, message_batch: &[Message]) {
        if self.live_slots_by_session_id.is_empty() {
            return;
        }
        let mut index_hit_count = 0;
        for delivered_message in message_batch {
            if let Message::Account(account_message) = delivered_message {
                index_hit_count += u64::from(self.deliver_account(account_message));
                continue;
            }
            if !self.key_claim_index.gather_hit_slots(delivered_message) {
                continue;
            }
            let mut reached_live_subscriber = false;
            for hit_word_number in 0..self.key_claim_index.hit_word_count() {
                let mut hit_word = self.key_claim_index.take_hit_word(hit_word_number);
                while hit_word != 0 {
                    let hit_slot = hit_word_number * 64 + hit_word.trailing_zeros() as usize;
                    hit_word &= hit_word - 1;
                    reached_live_subscriber |= self.deliver_to_slot(hit_slot, delivered_message);
                }
            }
            index_hit_count += u64::from(reached_live_subscriber);
        }
        if index_hit_count > 0 {
            self.index_hit_counter.inc_by(index_hit_count);
        }
    }

    /// Queues an account's update to each live subscriber with a filter that it matches; `true` when
    /// there is one.
    fn deliver_account(&mut self, account_message: &Arc<MessageAccount>) -> bool {
        let mut matched_slots = std::mem::take(&mut self.matched_slots);
        self.account_dictionary
            .find(&account_message.account, &mut |entry| {
                let slot_filters = &mut self.matched_filters[entry.slot as usize];
                if slot_filters.is_empty() {
                    matched_slots.push(entry.slot);
                }
                slot_filters.push(entry.filter_name.clone());
            });
        matched_slots.sort_unstable();
        let mut reached_live_subscriber = false;
        for slot in matched_slots.drain(..) {
            let filters = std::mem::take(&mut self.matched_filters[slot as usize]);
            let Some(subscriber) = &self.slot_subscribers[slot as usize] else {
                continue;
            };
            reached_live_subscriber = true;
            let account_update = subscriber
                .client_filter
                .account_update(account_message, filters);
            let is_program_buffer = account_message.account.is_program_buffer();
            if let Err(delivery_failure) =
                subscriber.queue_update(account_update, is_program_buffer)
            {
                subscriber.disconnect_client(delivery_failure);
                let departed_session_id = subscriber.session_id;
                self.depart_subscriber(departed_session_id);
            }
        }
        self.matched_slots = matched_slots;
        reached_live_subscriber
    }

    /// Makes the exact match for the slot's live subscriber, if any, and queues its updates;
    /// `true` when the slot holds a live subscriber.
    #[inline]
    fn deliver_to_slot(&mut self, hit_slot: usize, delivered_message: &Message) -> bool {
        let Some(candidate_subscriber) = &self.slot_subscribers[hit_slot] else {
            return false;
        };
        if let Err(delivery_failure) = candidate_subscriber.queue_updates(delivered_message) {
            candidate_subscriber.disconnect_client(delivery_failure);
            let departed_session_id = candidate_subscriber.session_id;
            self.depart_subscriber(departed_session_id);
        }
        true
    }
}

/// An owner's indexes at each commitment level, the broadcast channels it broadcasts on, and its
/// index work.
///
/// The owner sends every batch and takes in every index change through it, so each change lands
/// between two sends. A change claims or releases at once only the keys of a join that the owner
/// did not prepare, and the per-kind keys of an indexed subscriber that departs. Staged subscribers
/// claim their other keys, and departed subscribers release theirs, in index slices: the owner runs
/// one with [`OwnerIndexes::run_index_slice`] at an idle point, at most once per slice interval, or
/// at the top of a busy pass once [`OwnerIndexes::index_slice_is_overdue`] holds.
///
/// # Examples
///
/// ```ignore
/// let mut owner_indexes = OwnerIndexes::new(passthrough_subscriber_channels);
/// owner_indexes.take_index_change(IndexChange::Prepare(new_subscriber.clone(), ready_tx));
/// while owner_indexes.has_index_work() {
///     owner_indexes.run_index_slice(|| false);
/// }
/// // The client got the answer on `ready_rx` and read `broadcast_rx` to the end.
/// owner_indexes.take_index_change(IndexChange::Join(new_subscriber, Some(broadcast_rx)));
/// owner_indexes.send_batch(CommitmentLevel::Processed, message_batch);
/// let client_leave = IndexLeave {
///     session_id,
///     receiver_request: None,
/// };
/// owner_indexes.take_index_change(IndexChange::Leave(client_leave));
/// ```
pub struct OwnerIndexes {
    /// The broadcast channels, for the clients that are not indexed.
    passthrough_subscriber_channels: SubscriberChannels,
    /// The indexed subscribers at each commitment level, indexed by the [`CommitmentLevel`] as
    /// `usize`.
    reversed_indexes: [ReversedIndex; 3],
    /// Counts the messages each level's passthrough channel broadcasts to at least one receiver,
    /// indexed by the [`CommitmentLevel`] as `usize`.
    passthrough_hit_counters: [IntCounter; 3],
    /// The staged subscriber of each session that prepared one, until its join or its leave.
    staged_subscribers_by_session_id: HashMap<usize, StagedSubscriber>,
    /// The session id and staging sequence of each staging, oldest first. An entry whose staged
    /// subscriber is gone, or has another sequence, is stale, and a claim step skips it.
    staging_order: VecDeque<(usize, u64)>,
    /// The staging sequence the last staged subscriber got.
    last_staging_sequence: u64,
    /// How much index work one slice does, and how often slices run.
    index_work_limits: IndexWorkLimits,
    /// When the next idle index slice can run.
    next_index_slice_at: Instant,
    /// When waiting index work makes a slice run at the top of a pass.
    index_slice_overdue_at: Instant,
}

impl OwnerIndexes {
    /// Creates an owner's indexes, with no indexed subscriber yet.
    ///
    /// # Arguments
    ///
    /// * `passthrough_subscriber_channels` - The broadcast channels the owner broadcasts on, whose
    ///   [`SubscriberChannels::index_work_limits`] the owner's index work keeps to.
    ///
    /// # Returns
    ///
    /// A new `OwnerIndexes` that broadcasts every batch, and delivers none until a client joins.
    pub fn new(passthrough_subscriber_channels: SubscriberChannels) -> Self {
        let index_work_limits = passthrough_subscriber_channels.index_work_limits();
        let created_at = Instant::now();
        let commitment_levels = [
            CommitmentLevel::Processed,
            CommitmentLevel::Confirmed,
            CommitmentLevel::Finalized,
        ];
        Self {
            passthrough_subscriber_channels,
            reversed_indexes: commitment_levels.map(ReversedIndex::new),
            passthrough_hit_counters: commitment_levels.map(metrics::passthrough_hit_counter),
            staged_subscribers_by_session_id: HashMap::default(),
            staging_order: VecDeque::new(),
            last_staging_sequence: 0,
            index_work_limits,
            next_index_slice_at: created_at,
            index_slice_overdue_at: created_at,
        }
    }

    /// Delivers `message_batch` to the indexed clients at `commitment_level`, then
    /// broadcasts it on that level's passthrough channel. Its messages count as passthrough hits
    /// when the broadcast reaches a receiver.
    ///
    /// When a failed delivery departs an indexed subscriber and leaves index work where none
    /// waited, that work is overdue ten slice intervals from now, as the work of an index change
    /// is.
    ///
    /// # Arguments
    ///
    /// * `commitment_level` - The commitment level `message_batch` goes out at.
    /// * `message_batch` - The batch to send.
    pub fn send_batch(
        &mut self,
        commitment_level: CommitmentLevel,
        message_batch: BroadcastedMessage,
    ) {
        let had_index_work = self.has_index_work();
        let level_number = commitment_level as usize;
        self.reversed_indexes[level_number].deliver_batch(&message_batch);
        self.start_overdue_wait(had_index_work);
        let message_count = message_batch.len() as u64;
        let reached_receiver_count = self
            .passthrough_subscriber_channels
            .send(commitment_level, message_batch);
        if reached_receiver_count > 0 {
            self.passthrough_hit_counters[level_number].inc_by(message_count);
        }
    }

    /// Takes in a client's index change, between two sends.
    ///
    /// - An [`IndexChange::Prepare`] stages the indexed subscriber, in place of the session's
    ///   staged subscriber. Index steps claim its keys later.
    /// - An [`IndexChange::Join`] makes the indexed subscriber live, as its docs say. If an owner
    ///   disconnected the client already, it only drops the session's staged subscriber. If the
    ///   delivery of what the receiver holds fails, or the receiver lagged, it disconnects the
    ///   client instead.
    /// - An [`IndexChange::Leave`] drops the session's staged subscriber and removes its live
    ///   subscriber at every level, and releases their per-kind keys at once. Index steps release
    ///   their other keys later. If the client asks for a receiver, the owner subscribes one right
    ///   then and answers with it.
    ///
    /// When the change leaves index work where none waited, that work is overdue ten slice
    /// intervals from now.
    ///
    /// # Arguments
    ///
    /// * `index_change` - The index change to take in.
    pub fn take_index_change(&mut self, index_change: IndexChange) {
        let had_index_work = self.has_index_work();
        match index_change {
            IndexChange::Prepare(prepared_subscriber, ready_tx) => {
                self.stage_subscriber(prepared_subscriber, ready_tx);
            }
            IndexChange::Join(joined_subscriber, broadcast_rx) => {
                self.join_subscriber(joined_subscriber, broadcast_rx);
            }
            IndexChange::Leave(client_leave) => {
                self.unstage_subscriber(client_leave.session_id);
                for reversed_index in &mut self.reversed_indexes {
                    reversed_index.depart_subscriber(client_leave.session_id);
                }
                if let Some((commitment_level, answer_tx)) = client_leave.receiver_request {
                    let _ = answer_tx.send(
                        self.passthrough_subscriber_channels
                            .subscribe(commitment_level),
                    );
                }
            }
        }
        self.start_overdue_wait(had_index_work);
    }

    /// Makes index work that just started to wait overdue ten slice intervals from now.
    ///
    /// It does nothing when index work waited already, or when none waits now.
    ///
    /// # Arguments
    ///
    /// * `had_index_work` - Whether index work waited before the change or the batch that the
    ///   caller just took in or sent.
    fn start_overdue_wait(&mut self, had_index_work: bool) {
        if !had_index_work && self.has_index_work() {
            let overdue_wait =
                self.index_work_limits.slice_interval * INDEX_SLICE_OVERDUE_INTERVALS;
            self.index_slice_overdue_at = Instant::now() + overdue_wait;
        }
    }

    /// Takes in the index changes queued in `index_changes_rx`, oldest first, at most
    /// [`MAX_INDEX_CHANGES_PER_PASS`] of them.
    ///
    /// With an empty channel it reads the channel's length and nothing else. It never waits, and
    /// spends no tokio budget.
    ///
    /// # Arguments
    ///
    /// * `index_changes_rx` - The owner's index change receiver.
    pub fn take_queued_index_changes(
        &mut self,
        index_changes_rx: &mut mpsc::UnboundedReceiver<IndexChange>,
    ) {
        let queued_change_count = index_changes_rx.len().min(MAX_INDEX_CHANGES_PER_PASS);
        for _ in 0..queued_change_count {
            let Ok(index_change) = index_changes_rx.try_recv() else {
                break;
            };
            self.take_index_change(index_change);
        }
    }

    /// Whether index work waits: keys to claim for a staged subscriber, or claims to release.
    ///
    /// # Returns
    ///
    /// `true` while index work waits, and `false` otherwise.
    pub fn has_index_work(&self) -> bool {
        !self.staging_order.is_empty()
            || self
                .reversed_indexes
                .iter()
                .any(|reversed_index| !reversed_index.claims_to_release.is_empty())
    }

    /// Whether waiting index work is overdue, so a slice runs at the top of a busy pass.
    ///
    /// It reads the clock only while index work waits.
    ///
    /// # Returns
    ///
    /// `true` when index work waits and ten slice intervals have passed since the work started to
    /// wait or since the last slice ended, and `false` otherwise.
    pub fn index_slice_is_overdue(&self) -> bool {
        self.has_index_work() && Instant::now() >= self.index_slice_overdue_at
    }

    /// Runs one slice of index work.
    ///
    /// It runs index steps, the first one always, until no work is left, it has answered eight
    /// preparations, its [`IndexWorkLimits::slice_budget`] is spent, or an update waits for the
    /// owner, as `update_waits` tells. While any claim waits
    /// for release, a step releases claims, so releases run before claims. A step claims or
    /// releases at most [`IndexWorkLimits::keys_per_step`] keys, and a claim step ends right
    /// after a claim that may grow a shard of the index. The next idle slice can run one
    /// [`IndexWorkLimits::slice_interval`] after this one ends, and waiting work is overdue ten
    /// intervals after it ends.
    pub fn run_index_slice(&mut self, update_waits: impl Fn() -> bool) {
        let slice_deadline = Instant::now() + self.index_work_limits.slice_budget;
        let mut answered_count = 0;
        let slice_end = loop {
            let index_step = self.advance_index_step();
            answered_count += usize::from(index_step == IndexStep::AnsweredPreparation);
            let step_end = Instant::now();
            if index_step == IndexStep::NoWorkLeft
                || answered_count == MAX_ANSWERS_PER_INDEX_SLICE
                || step_end >= slice_deadline
                || update_waits()
            {
                break step_end;
            }
        };
        let slice_interval = self.index_work_limits.slice_interval;
        self.next_index_slice_at = slice_end + slice_interval;
        self.index_slice_overdue_at = slice_end + slice_interval * INDEX_SLICE_OVERDUE_INTERVALS;
    }

    /// When the next idle index slice can run.
    ///
    /// # Returns
    ///
    /// The time the owner's index slice timer waits for.
    pub const fn next_index_slice_at(&self) -> Instant {
        self.next_index_slice_at
    }

    /// Takes in the index changes queued in `index_changes_rx` with
    /// [`OwnerIndexes::take_queued_index_changes`], then runs a slice with
    /// [`OwnerIndexes::run_index_slice_and_reset_timer`] if
    /// [`OwnerIndexes::index_slice_is_overdue`] holds.
    ///
    /// An owner calls it at the top of each pass, so a change never waits for the owner's queue
    /// to read empty, and index work runs on an owner whose queue never reads empty. It never
    /// waits, and spends no tokio budget.
    ///
    /// # Arguments
    ///
    /// * `index_changes_rx` - The owner's index change receiver.
    /// * `index_slice_timer` - The owner's index slice timer.
    #[inline]
    pub fn take_queued_work(
        &mut self,
        index_changes_rx: &mut mpsc::UnboundedReceiver<IndexChange>,
        index_slice_timer: Pin<&mut Sleep>,
    ) {
        self.take_queued_index_changes(index_changes_rx);
        if self.index_slice_is_overdue() {
            self.run_index_slice_and_reset_timer(index_slice_timer, || false);
        }
    }

    /// Runs one slice of index work with [`OwnerIndexes::run_index_slice`], then resets
    /// `index_slice_timer` to [`OwnerIndexes::next_index_slice_at`].
    ///
    /// # Arguments
    ///
    /// * `index_slice_timer` - The owner's index slice timer.
    /// * `update_waits` - Whether an update waits for the owner, which ends the slice.
    #[inline]
    pub fn run_index_slice_and_reset_timer(
        &mut self,
        index_slice_timer: Pin<&mut Sleep>,
        update_waits: impl Fn() -> bool,
    ) {
        self.run_index_slice(update_waits);
        index_slice_timer.reset(self.next_index_slice_at());
    }

    /// Runs one index step: a release step if any reversed index has claims to release, else a
    /// claim step for the oldest staging.
    ///
    /// # Returns
    ///
    /// What the step did, [`IndexStep::NoWorkLeft`] when no index work waited.
    fn advance_index_step(&mut self) -> IndexStep {
        let keys_per_step = self.index_work_limits.keys_per_step.get();
        for reversed_index in &mut self.reversed_indexes {
            if reversed_index.release_queued_claims(keys_per_step) {
                return IndexStep::Advanced;
            }
        }
        self.claim_staged_index_keys(keys_per_step)
    }

    /// Claims up to `keys_per_step` keys of the oldest staged subscriber, and answers its
    /// preparation once every key is claimed.
    ///
    /// It first drops the front entries of `staging_order` whose staged subscriber is gone or has
    /// another staging sequence. The step ends right after a claim that may grow a shard. If the
    /// answer finds that the client dropped its receiver, the client is gone, and the step
    /// unstages its indexed subscriber.
    ///
    /// # Arguments
    ///
    /// * `keys_per_step` - The most keys to claim.
    ///
    /// # Returns
    ///
    /// [`IndexStep::AnsweredPreparation`] when the step answered a preparation,
    /// [`IndexStep::Advanced`] when it claimed keys and answered none, and
    /// [`IndexStep::NoWorkLeft`] when no staged subscriber was claiming keys.
    fn claim_staged_index_keys(&mut self, keys_per_step: usize) -> IndexStep {
        while let Some(&(session_id, staging_sequence)) = self.staging_order.front() {
            let staged_subscriber = self
                .staged_subscribers_by_session_id
                .get_mut(&session_id)
                .filter(|staged_subscriber| staged_subscriber.staging_sequence == staging_sequence);
            let Some(staged_subscriber) = staged_subscriber else {
                self.staging_order.pop_front();
                continue;
            };
            let staged_level = staged_subscriber.prepared_subscriber.commitment_level() as usize;
            let reversed_index = &mut self.reversed_indexes[staged_level];
            let index_claims = &staged_subscriber.prepared_subscriber.index_claims;
            let claim_end =
                (staged_subscriber.claimed_key_count + keys_per_step).min(index_claims.len());
            while staged_subscriber.claimed_key_count < claim_end {
                let claim_number = staged_subscriber.claimed_key_count;
                staged_subscriber.claimed_key_count += 1;
                // A shard growth moves that shard's keys, so the step ends with it.
                if reversed_index.make_claim(
                    index_claims,
                    claim_number,
                    staged_subscriber.staged_slot,
                ) {
                    break;
                }
            }
            reversed_index.publish_entries();
            if staged_subscriber.claimed_key_count < index_claims.len() {
                return IndexStep::Advanced;
            }
            self.staging_order.pop_front();
            let ready_tx = staged_subscriber.ready_tx.take();
            if ready_tx.is_some_and(|ready_tx| ready_tx.send(()).is_ok()) {
                return IndexStep::AnsweredPreparation;
            }
            self.unstage_subscriber(session_id);
            return IndexStep::Advanced;
        }
        IndexStep::NoWorkLeft
    }

    /// Stages `prepared_subscriber` in a new slot at its level, with no key claimed yet, in place
    /// of the session's staged subscriber.
    ///
    /// # Arguments
    ///
    /// * `prepared_subscriber` - The indexed subscriber the client prepared.
    /// * `ready_tx` - Answers the client once every key of the indexed subscriber is claimed.
    fn stage_subscriber(
        &mut self,
        prepared_subscriber: IndexedSubscriber,
        ready_tx: oneshot::Sender<()>,
    ) {
        let session_id = prepared_subscriber.session_id;
        self.unstage_subscriber(session_id);
        self.last_staging_sequence += 1;
        let staging_sequence = self.last_staging_sequence;
        self.staging_order.push_back((session_id, staging_sequence));
        let staged_level = prepared_subscriber.commitment_level() as usize;
        let staged_slot = self.reversed_indexes[staged_level].open_slot(session_id);
        let staged_subscriber = StagedSubscriber {
            prepared_subscriber,
            staged_slot,
            claimed_key_count: 0,
            ready_tx: Some(ready_tx),
            staging_sequence,
        };
        self.staged_subscribers_by_session_id
            .insert(session_id, staged_subscriber);
    }

    /// Drops the session's staged subscriber, if it has one, and retires its slot, which releases
    /// the claims the slot made.
    ///
    /// The indexed subscriber's answer sender and its queue sender drop with it, and its entry in
    /// `staging_order` goes stale.
    ///
    /// # Arguments
    ///
    /// * `session_id` - The client's session id.
    fn unstage_subscriber(&mut self, session_id: usize) {
        let Some(unstaged_subscriber) = self.staged_subscribers_by_session_id.remove(&session_id)
        else {
            return;
        };
        let staged_level = unstaged_subscriber.prepared_subscriber.commitment_level() as usize;
        self.reversed_indexes[staged_level].retire_slot(
            unstaged_subscriber.staged_slot,
            unstaged_subscriber.prepared_subscriber,
            unstaged_subscriber.claimed_key_count,
        );
    }

    /// Makes `joined_subscriber` live at its filter's level, as [`IndexChange::Join`] says.
    ///
    /// Without a receiver, a live subscriber of the session with the same key list [`Arc`] only
    /// gets the new filter, in its slot. Otherwise a staged subscriber of the session with the
    /// same level and key list [`Arc`] gives its slot and claims, any other is retired, and a new
    /// slot opens. Then the owner claims the keys not claimed yet, at once, and makes the indexed
    /// subscriber live with [`ReversedIndex::make_subscriber_live`].
    ///
    /// # Arguments
    ///
    /// * `joined_subscriber` - The indexed subscriber to make live.
    /// * `broadcast_rx` - The receiver the client read to the end, or [`None`].
    fn join_subscriber(
        &mut self,
        joined_subscriber: IndexedSubscriber,
        broadcast_rx: Option<BroadcastReceiver>,
    ) {
        let session_id = joined_subscriber.session_id;
        // An owner disconnected this client, and its queue is closed: the indexed subscriber stays
        // out.
        if joined_subscriber.disconnect_reason().is_some() {
            self.unstage_subscriber(session_id);
            return;
        }
        let joined_level = joined_subscriber.commitment_level() as usize;
        let joined_subscriber = match broadcast_rx {
            None => {
                match self.reversed_indexes[joined_level].replace_live_filter(joined_subscriber) {
                    Some(unreplaced_subscriber) => unreplaced_subscriber,
                    None => return,
                }
            }
            Some(_) => joined_subscriber,
        };
        let mut staged_slot_and_claims = None;
        if let Some(staged_subscriber) = self.staged_subscribers_by_session_id.remove(&session_id) {
            let staged_level = staged_subscriber.prepared_subscriber.commitment_level() as usize;
            let staged_claims = &staged_subscriber.prepared_subscriber.index_claims;
            let staged_slot = staged_subscriber.staged_slot;
            if staged_level == joined_level
                && Arc::ptr_eq(staged_claims, &joined_subscriber.index_claims)
            {
                staged_slot_and_claims = Some((staged_slot, staged_subscriber.claimed_key_count));
            } else {
                self.reversed_indexes[staged_level].retire_slot(
                    staged_slot,
                    staged_subscriber.prepared_subscriber,
                    staged_subscriber.claimed_key_count,
                );
            }
        }
        let reversed_index = &mut self.reversed_indexes[joined_level];
        let (joined_slot, claimed_key_count) =
            staged_slot_and_claims.unwrap_or_else(|| (reversed_index.open_slot(session_id), 0));
        let index_claims = &joined_subscriber.index_claims;
        for claim_number in claimed_key_count..index_claims.len() {
            reversed_index.make_claim(index_claims, claim_number, joined_slot);
        }
        reversed_index.publish_entries();
        reversed_index.make_subscriber_live(joined_subscriber, joined_slot, broadcast_rx);
    }
}

/// Delivers through `new_subscriber` every batch `broadcast_rx` holds.
///
/// # Arguments
///
/// * `broadcast_rx` - The receiver the client handed over, or [`None`] for a join without one.
/// * `new_subscriber` - The client's indexed subscriber.
///
/// # Returns
///
/// `Ok(())` once `broadcast_rx` reads empty or closed, or at once without a receiver.
///
/// # Errors
///
/// [`DeliveryFailure::Lagged`] if `broadcast_rx` lagged, and the error of
/// [`IndexedSubscriber::queue_updates`] if a delivery fails.
fn drain_into_subscriber(
    broadcast_rx: Option<BroadcastReceiver>,
    new_subscriber: &IndexedSubscriber,
) -> Result<(), DeliveryFailure> {
    let Some(mut broadcast_rx) = broadcast_rx else {
        return Ok(());
    };
    loop {
        match broadcast_rx.try_recv() {
            Ok(message_batch) => message_batch.iter().try_for_each(|delivered_message| {
                new_subscriber.queue_updates(delivered_message)
            })?,
            Err(TryRecvError::Empty | TryRecvError::Closed) => return Ok(()),
            Err(TryRecvError::Lagged(_)) => return Err(DeliveryFailure::Lagged),
        }
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::{
            plugin::{
                filter::{
                    fixtures,
                    limits::FilterLimits,
                    message::{FilteredUpdate, WeightScales},
                    name::FilterNames,
                },
                message::BPF_LOADER_UPGRADEABLE_ID,
            },
            util::stream::{load_aware_channel, LoadAwareReceiver},
        },
        tonic::Result as TonicResult,
        yellowstone_grpc_proto::prelude::{SubscribeRequest, SubscribeRequestFilterAccounts},
    };

    /// An indexed subscriber of `subscriber_id` whose filter takes every account `owner` owns,
    /// with a Subscribe queue that holds `queued_update_capacity` such accounts.
    fn subscriber_to_accounts_of(
        subscriber_id: &str,
        owner: Pubkey,
        queued_update_capacity: usize,
    ) -> (
        IndexedSubscriber,
        LoadAwareReceiver<TonicResult<FilteredUpdate>>,
    ) {
        let request = SubscribeRequest {
            accounts: std::collections::HashMap::from([(
                "by-owner".to_owned(),
                SubscribeRequestFilterAccounts {
                    owner: vec![owner.to_string()],
                    ..Default::default()
                },
            )]),
            ..Default::default()
        };
        let mut filter_names = FilterNames::new(64, 1024, Duration::from_secs(1));
        let client_filter =
            Arc::new(Filter::new(&request, &FilterLimits::default(), &mut filter_names).unwrap());
        let index_claims = Arc::new(client_filter.index_claims().expect("an indexable filter"));
        // With these scales every account update weighs 1, whatever its data.
        let weight_scales = WeightScales {
            account_data_unit: 0,
            filter_name_data_unit: 0,
            ..WeightScales::default()
        };
        let (stream_tx, stream_rx) = load_aware_channel(queued_update_capacity, weight_scales);
        let subscriber_template =
            IndexedSubscriber::new(0, subscriber_id, &stream_tx, &CancellationToken::new());
        (
            subscriber_template.with_filter(&client_filter, &index_claims),
            stream_rx,
        )
    }

    fn loader_account(loader_state_tag: u32) -> Message {
        Message::Account(fixtures::loader_message_account(
            Pubkey::new_from_array([7; 32]),
            loader_state_tag,
        ))
    }

    #[test]
    fn queued_program_buffer_update_is_counted_under_its_subscriber_id() {
        let subscriber_id = "reverse-index-program-buffer-counted";
        let (indexed_subscriber, _stream_rx) =
            subscriber_to_accounts_of(subscriber_id, BPF_LOADER_UPGRADEABLE_ID, 16);
        let buffer_updates_sent = metrics::program_buffer_update_sent_counter(subscriber_id);
        let updates_sent = metrics::grpc_message_sent_counter(subscriber_id);

        let buffer = loader_account(fixtures::LOADER_BUFFER_STATE_TAG);
        assert!(indexed_subscriber.queue_updates(&buffer).is_ok());
        assert!(indexed_subscriber.queue_updates(&buffer).is_ok());
        assert_eq!(buffer_updates_sent.get(), 2);

        // A program is the loader's account too, and is sent, but is no buffer.
        let program = loader_account(fixtures::LOADER_PROGRAM_STATE_TAG);
        assert!(indexed_subscriber.queue_updates(&program).is_ok());
        assert_eq!(buffer_updates_sent.get(), 2);
        assert_eq!(updates_sent.get(), 3);
    }

    #[test]
    fn program_buffer_update_the_filter_drops_is_not_counted() {
        let subscriber_id = "reverse-index-program-buffer-filtered-out";
        let (indexed_subscriber, _stream_rx) =
            subscriber_to_accounts_of(subscriber_id, Pubkey::new_from_array([3; 32]), 16);

        let buffer = loader_account(fixtures::LOADER_BUFFER_STATE_TAG);
        assert!(indexed_subscriber.queue_updates(&buffer).is_ok());
        // Nothing was queued for the client, so nothing is counted.
        assert_eq!(metrics::grpc_message_sent_counter(subscriber_id).get(), 0);
        assert_eq!(
            metrics::program_buffer_update_sent_counter(subscriber_id).get(),
            0
        );
    }

    #[test]
    fn program_buffer_update_that_finds_the_queue_full_is_not_counted() {
        let subscriber_id = "reverse-index-program-buffer-queue-full";
        let (indexed_subscriber, _stream_rx) =
            subscriber_to_accounts_of(subscriber_id, BPF_LOADER_UPGRADEABLE_ID, 1);
        let buffer_updates_sent = metrics::program_buffer_update_sent_counter(subscriber_id);

        let buffer = loader_account(fixtures::LOADER_BUFFER_STATE_TAG);
        assert!(indexed_subscriber.queue_updates(&buffer).is_ok());
        assert!(matches!(
            indexed_subscriber.queue_updates(&buffer),
            Err(DeliveryFailure::Full)
        ));
        assert_eq!(buffer_updates_sent.get(), 1);
    }
}
