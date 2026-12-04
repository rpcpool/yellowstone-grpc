//! Commitment order: a slot reaches a commitment level only after its parent does.
//! Set the watch time in `[scenarios.commitment.commitment-parent-first]`, such as `duration = "30m"`.

use {
    crate::{grpc::new_client, scenarios::RunConfig},
    anyhow::{bail, ensure, Context, Result},
    serde::Deserialize,
    std::{
        collections::{BTreeSet, HashMap},
        time::Duration,
    },
    tokio::time::{timeout_at, Instant},
    tokio_stream::StreamExt,
    yellowstone_grpc_e2e_macros::test_helper,
    yellowstone_grpc_proto::geyser::{
        subscribe_update::UpdateOneof, CommitmentLevel, SlotStatus, SubscribeRequest,
        SubscribeRequestFilterSlots,
    },
};

/// Config for `commitment-parent-first`.
#[derive(Debug, Deserialize)]
pub struct CommitmentParentFirstConfig {
    /// How long to watch the stream.
    #[serde(
        with = "humantime_serde",
        default = "CommitmentParentFirstConfig::default_duration"
    )]
    pub duration: Duration,
}

impl CommitmentParentFirstConfig {
    pub const DEFAULT_DURATION: Duration = Duration::from_secs(30);

    pub const fn default_duration() -> Duration {
        Self::DEFAULT_DURATION
    }
}

impl Default for CommitmentParentFirstConfig {
    fn default() -> Self {
        Self {
            duration: Self::DEFAULT_DURATION,
        }
    }
}

/// How long to keep reading after a slot came before its parent, to see when the parent comes.
const LATE_PARENT_GRACE: Duration = Duration::from_secs(5);

/// How many slots each [`ParentFirstOrder`] keeps.
const MAX_TRACKED_SLOTS: usize = 8192;

/// The slots that one kind of update has reached, in the order a client received them.
pub struct ParentFirstOrder {
    pub label: &'static str,
    pub first_slot: Option<u64>,
    pub delivered_slots: BTreeSet<u64>,
    pub checked_children: u64,
}

impl ParentFirstOrder {
    pub const fn new(label: &'static str) -> Self {
        Self {
            label,
            first_slot: None,
            delivered_slots: BTreeSet::new(),
            checked_children: 0,
        }
    }

    /// Records `slot`, and returns `true` when its parent's update should have come first but
    /// has not. A repeated slot returns `false`.
    pub fn parent_missing(&mut self, slot: u64, parent: u64) -> bool {
        if !self.delivered_slots.insert(slot) {
            return false;
        }
        if self.delivered_slots.len() > MAX_TRACKED_SLOTS {
            self.delivered_slots.pop_first();
        }
        let first_slot = *self.first_slot.get_or_insert(slot);
        // Below these, the parent may have come before the subscription or been dropped from the set.
        let oldest_known_slot = self
            .delivered_slots
            .first()
            .map_or(slot, |&oldest| oldest.max(first_slot));
        if parent < oldest_known_slot {
            return false;
        }
        self.checked_children += 1;
        !self.delivered_slots.contains(&parent)
    }
}

/// A slot whose update came before its parent's.
struct EarlyChild {
    label: &'static str,
    slot: u64,
    parent: u64,
    seen_at: Instant,
}

/// Checks that each slot's Confirmed and Finalized statuses, and its BlockMeta at Confirmed,
/// reach the client after its parent's, also when Agave skips the parent's Confirmed.
#[test_helper(
    name = "commitment-parent-first",
    tags = ["ordering", "commitment"],
    config = CommitmentParentFirstConfig
)]
pub async fn commitment_parent_first(
    config: &RunConfig,
    cfg: &CommitmentParentFirstConfig,
) -> Result<()> {
    let mut client = new_client(config).await?;
    let subscription = SubscribeRequest {
        slots: HashMap::from([(
            "slots".to_string(),
            SubscribeRequestFilterSlots {
                filter_by_commitment: Some(false),
                interslot_updates: Some(false),
            },
        )]),
        blocks_meta: HashMap::from([("blocks_meta".to_string(), Default::default())]),
        commitment: Some(CommitmentLevel::Confirmed as i32),
        ..Default::default()
    };
    let mut stream = client
        .subscribe_once(subscription)
        .await
        .context("subscription should succeed")?;

    let mut confirmed_order = ParentFirstOrder::new("Confirmed status");
    let mut finalized_order = ParentFirstOrder::new("Finalized status");
    let mut block_meta_order = ParentFirstOrder::new("BlockMeta at Confirmed");
    let mut early_child: Option<EarlyChild> = None;
    let watch_until = Instant::now() + cfg.duration;

    loop {
        let read_until = early_child
            .as_ref()
            .map_or(watch_until, |early| early.seen_at + LATE_PARENT_GRACE);
        let Ok(next_update) = timeout_at(read_until, stream.next()).await else {
            break;
        };
        let update = next_update
            .context("stream should stay open")?
            .context("stream should yield updates without error")?;
        let (order, slot, parent) = match update.update_oneof {
            Some(UpdateOneof::Slot(slot_update)) => {
                let order = match slot_update.status() {
                    SlotStatus::SlotConfirmed => &mut confirmed_order,
                    SlotStatus::SlotFinalized => &mut finalized_order,
                    _ => continue,
                };
                let parent = slot_update.parent.with_context(|| {
                    format!(
                        "{} for slot {} should carry its parent",
                        order.label, slot_update.slot
                    )
                })?;
                (order, slot_update.slot, parent)
            }
            Some(UpdateOneof::BlockMeta(block_meta)) => (
                &mut block_meta_order,
                block_meta.slot,
                block_meta.parent_slot,
            ),
            _ => continue,
        };

        let parent_missing = order.parent_missing(slot, parent);
        if let Some(early) = &early_child {
            if early.label == order.label && early.parent == slot {
                bail!(
                    "{} for slot {} came before its parent {}'s, which followed {:?} later",
                    early.label,
                    early.slot,
                    early.parent,
                    early.seen_at.elapsed()
                );
            }
        } else if parent_missing {
            early_child = Some(EarlyChild {
                label: order.label,
                slot,
                parent,
                seen_at: Instant::now(),
            });
        }
    }

    if let Some(early) = early_child {
        bail!(
            "{} for slot {} came before its parent {}'s, which had not come {:?} later",
            early.label,
            early.slot,
            early.parent,
            LATE_PARENT_GRACE
        );
    }
    for order in [&confirmed_order, &finalized_order, &block_meta_order] {
        log::info!(
            "{}: {} slots came after their parent",
            order.label,
            order.checked_children
        );
        ensure!(
            order.checked_children > 0,
            "saw no {} for a slot whose parent's it also saw, in {:?}",
            order.label,
            cfg.duration
        );
    }
    Ok(())
}
