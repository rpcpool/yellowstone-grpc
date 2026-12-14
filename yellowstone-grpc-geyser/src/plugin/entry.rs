use {
    crate::{
        bank_thread::BankThreadHandle,
        config::Config,
        contact_info::ContactInfoNotification,
        file_watcher::FileWatcher,
        grpc::GrpcService,
        metrics::{
            self, incr_geyser_account_data_omitted, incr_geyser_event_dropped, PrometheusService,
        },
        plugin::{
            filter::limits::{FilterLimits, OwnerPolicy},
            message::{
                ContactInfoMessage, Message, MessageAccount, MessageBlockFooter, MessageBlockMeta,
                MessageContactInfo, MessageContactInfoRemoved, MessageDeshredTransaction,
                MessageDeshredUpdateParent, MessageEntry, MessageEntryUpdateParent, MessageSlot,
                MessageTransaction,
            },
        },
        stream::tokio::BatchStreamUnboundedReceiver,
        version::VERSION,
    },
    agave_geyser_plugin_interface::geyser_plugin_interface::{
        GeyserPlugin, GeyserPluginError, ReplicaAccountInfoV3, ReplicaAccountInfoVersions,
        ReplicaBlockFooterInfoVersions, ReplicaBlockInfoVersions, ReplicaContactInfoVersions,
        ReplicaDeshredTransactionInfoVersions, ReplicaDeshredUpdateParentInfoVersions,
        ReplicaEntryInfoVersions, ReplicaEntryUpdateParentInfoVersions,
        ReplicaTransactionInfoVersions, Result as PluginResult, SlotStatus,
    },
    solana_clock::{BankId, Slot},
    solana_pubkey::Pubkey,
    std::{
        concat, env,
        sync::{
            atomic::{AtomicBool, Ordering},
            Arc, Mutex, Once,
        },
        time::Duration,
    },
    tokio::{
        runtime::{Builder, Runtime},
        sync::{broadcast, mpsc},
    },
    tokio_rustls::rustls,
    tokio_util::{sync::CancellationToken, task::TaskTracker},
};

/// A loaded plugin's state: its runtime, and the channels its callbacks feed.
///
/// # Examples
///
/// ```ignore
/// // `Plugin::on_load` builds it. A slot status callback then hands its message on:
/// inner.send_message(message.clone());
/// inner.send_deshred_message(message.clone());
/// inner.send_blocks_meta_message(message);
/// ```
#[derive(Debug)]
pub struct PluginInner {
    runtime: Runtime,
    snapshot_channel: Mutex<Option<crossbeam_channel::Sender<Box<Message>>>>,
    snapshot_channel_closed: AtomicBool,
    filter_limits: FilterLimits,
    grpc_channel: mpsc::UnboundedSender<Message>, // geyser_loop
    deshred_channel: broadcast::Sender<Message>,  // deshred_client_loop
    contact_info_channel: mpsc::UnboundedSender<ContactInfoNotification>,
    blocks_meta_tx: Option<mpsc::UnboundedSender<Message>>,
    plugin_cancellation_token: CancellationToken,
    plugin_task_tracker: TaskTracker,
    file_watcher: Arc<FileWatcher>,
    /// Stops and joins the bank thread once the runtime has shut down.
    bank_thread_handle: BankThreadHandle,
}

impl PluginInner {
    /// `None` drops the account, `Some(true)` sends it without data, `Some(false)` sends it
    /// whole. Applies during startup too. Empty data has nothing to omit, so it goes whole.
    fn account_data_policy(&self, account: &ReplicaAccountInfoV3<'_>) -> Option<bool> {
        let Ok(owner) = Pubkey::try_from(account.owner) else {
            return Some(false);
        };
        match self.filter_limits.accounts.owner_policy(&owner) {
            OwnerPolicy::Drop => {
                incr_geyser_event_dropped("account");
                None
            }
            OwnerPolicy::SendWithoutData if !account.data.is_empty() => {
                incr_geyser_account_data_omitted();
                Some(true)
            }
            OwnerPolicy::SendWithoutData | OwnerPolicy::Send => Some(false),
        }
    }

    // Sends messages to the geyser_loop
    fn send_message(&self, message: Message) {
        if self.grpc_channel.send(message).is_ok() {
            metrics::message_queue_size_inc();
        }
    }

    // Sends messages to the deshred subscribers if their filter allows it.
    fn send_deshred_message(&self, message: Message) {
        if let Ok(count) = self.deshred_channel.send(message) {
            metrics::deshred_queue_size_inc(count as i64);
        }
    }

    // Sends messages to block meta storage
    fn send_blocks_meta_message(&self, message: Message) {
        if let Some(blocks_meta_tx) = &self.blocks_meta_tx {
            let _ = blocks_meta_tx.send(message);
        }
    }

    fn send_contact_info_message(&self, message: ContactInfoMessage, is_startup: bool) {
        let _ = self.contact_info_channel.send(ContactInfoNotification {
            message,
            is_startup,
        });
    }
}

#[derive(Debug, Default)]
pub struct Plugin {
    inner: Option<PluginInner>,
}

impl Plugin {
    fn with_inner<F>(&self, f: F) -> PluginResult<()>
    where
        F: FnOnce(&PluginInner) -> PluginResult<()>,
    {
        let inner = self.inner.as_ref().expect("initialized");
        f(inner)
    }
}

impl GeyserPlugin for Plugin {
    fn name(&self) -> &'static str {
        concat!(
            env!("CARGO_PKG_NAME"),
            "-",
            env!("CARGO_PKG_VERSION"),
            "+",
            env!("GIT_VERSION")
        )
    }

    /// Loads the configuration, then starts the runtime, the [`PrometheusService`] and the
    /// [`GrpcService`], and keeps the channels the callbacks feed.
    ///
    /// # Arguments
    ///
    /// * `config_file` - The path of the plugin's configuration file.
    /// * `is_reload` - Whether the validator is reloading the plugin. A reload takes no
    ///   snapshot.
    ///
    /// # Returns
    ///
    /// `Ok(())` once the services run.
    ///
    /// # Errors
    ///
    /// Fails if the configuration cannot be loaded, the runtime or the file watcher cannot be
    /// built, or the Prometheus or gRPC service fails to start. If a service fails to start, it
    /// cancels the services already started.
    ///
    /// # Panics
    ///
    /// Panics on a configuration that makes [`GrpcService::create`] panic.
    fn on_load(&mut self, config_file: &str, is_reload: bool) -> PluginResult<()> {
        let config = Config::load_from_file(config_file)?;
        let filter_limits = config.grpc.filter_limits.clone();

        // Setup logger
        solana_logger::setup_with_default(&config.log.level);

        log::info!("loading plugin: {}", self.name());

        // Reset metrics to prevent accumulation across plugin reload cycles
        metrics::reset_metrics();

        // Create inner
        let mut builder = Builder::new_multi_thread();
        if let Some(worker_threads) = config.tokio.worker_threads {
            builder.worker_threads(worker_threads);
        }
        if let Some(tokio_cpus) = config.tokio.affinity.clone() {
            builder.on_thread_start(move || {
                crate::util::cpu_core_affinity::set_thread_affinity(&tokio_cpus)
                    .expect("failed to set affinity")
            });
        }
        let plugin_cancellation_token = CancellationToken::new();
        let plugin_task_tracker = TaskTracker::new();
        let prometheus_cancellation_token = plugin_cancellation_token.child_token();
        let prometheus_task_tracker = plugin_task_tracker.clone();
        let grpc_cancellation_token = plugin_cancellation_token.child_token();
        let grpc_task_tracker = plugin_task_tracker.clone();

        let runtime = builder
            .thread_name_fn(crate::get_thread_name)
            .enable_all()
            .build()
            .map_err(|error| GeyserPluginError::Custom(Box::new(error)))?;

        let file_watcher = crate::file_watcher::FileWatcher::new().map_err(|error| {
            GeyserPluginError::Custom(format!("failed to create file watcher: {error:?}").into())
        })?;
        let file_watcher = Arc::new(file_watcher);
        let geyser_svc_file_watcher = Arc::clone(&file_watcher);
        let (grpc_channel_tx, grpc_channel_receiver) = mpsc::unbounded_channel();
        let result = runtime.block_on(async move {
            static CRYPTO_PROVIDER_INIT: Once = Once::new();

            CRYPTO_PROVIDER_INIT.call_once(|| {
                let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
            });
            // Create prometheus service First so if it fails the plugin doesn't spawn geyser tasks unnecessarily.
            PrometheusService::spawn(
                config.prometheus,
                prometheus_cancellation_token,
                prometheus_task_tracker,
                &VERSION,
            )
            .await
            .map_err(|error| GeyserPluginError::Custom(Box::new(error)))?;

            let grpc_channel_rx = BatchStreamUnboundedReceiver::new(grpc_channel_receiver);
            let grpc_service_result = GrpcService::create(
                config.grpc,
                is_reload,
                grpc_cancellation_token,
                grpc_task_tracker,
                geyser_svc_file_watcher,
                grpc_channel_rx,
            )
            .await
            .map_err(|error| GeyserPluginError::Custom(format!("{error:?}").into()))?;
            Ok::<_, GeyserPluginError>(grpc_service_result)
        });

        let grpc_service_result = match result {
            Ok(val) => val,
            Err(e) => {
                log::error!("failed to start plugin services: {e}");
                plugin_cancellation_token.cancel();
                // join before returning because encoder already dropped, channel closed
                return Err(GeyserPluginError::Custom(format!("{e:?}").into()));
            }
        };

        self.inner = Some(PluginInner {
            runtime,
            snapshot_channel: Mutex::new(grpc_service_result.snapshot_tx),
            snapshot_channel_closed: AtomicBool::new(false),
            filter_limits,
            grpc_channel: grpc_channel_tx,
            deshred_channel: grpc_service_result.deshred_broadcast_tx,
            contact_info_channel: grpc_service_result.contact_info_tx,
            blocks_meta_tx: grpc_service_result.blocks_meta_tx,
            plugin_cancellation_token,
            plugin_task_tracker,
            file_watcher,
            bank_thread_handle: grpc_service_result.bank_thread_handle,
        });

        Ok(())
    }

    /// Stops what `on_load` started, before the validator closes the library.
    ///
    /// It cancels the services, drops the file watcher and shuts the runtime down, waiting up to
    /// 30 s for its tasks to end.
    fn on_unload(&mut self) {
        if let Some(inner) = self.inner.take() {
            let number_of_tasks = inner.plugin_task_tracker.len();
            log::info!("shutting down plugin: {number_of_tasks} tasks to cancel.");
            inner.plugin_cancellation_token.cancel();
            inner.plugin_task_tracker.close();
            drop(inner.file_watcher);
            drop(inner.grpc_channel);
            // Closes the channel so `contact_info_loop` drains what is queued and exits.
            drop(inner.contact_info_channel);
            const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(30);
            let now = std::time::Instant::now();
            log::info!(
                "waiting up to {:?} for plugin tasks to shut down",
                SHUTDOWN_TIMEOUT
            );
            inner.runtime.shutdown_timeout(SHUTDOWN_TIMEOUT);
            log::info!("tokio runtime shut down in {:?}", now.elapsed());
            // Off the runtime's workers, and bounded even if a task outlived the shutdown.
            inner.bank_thread_handle.stop_and_join();
            log::info!("plugin shutdown complete");
        }
    }

    fn update_account_from_snapshot(
        &self,
        account: ReplicaAccountInfoVersions,
        slot: u64,
    ) -> PluginResult<()> {
        self.with_inner(|inner| {
            let account = match account {
                ReplicaAccountInfoVersions::V0_0_1(_info) => {
                    unreachable!("ReplicaAccountInfoVersions::V0_0_1 is not supported")
                }
                ReplicaAccountInfoVersions::V0_0_2(_info) => {
                    unreachable!("ReplicaAccountInfoVersions::V0_0_2 is not supported")
                }
                ReplicaAccountInfoVersions::V0_0_3(info) => info,
                ReplicaAccountInfoVersions::V0_0_4(_info) => {
                    unreachable!("ReplicaAccountInfoVersions::V0_0_4 is not supported")
                }
            };

            let Some(omit_data) = inner.account_data_policy(account) else {
                return Ok(());
            };

            if let Some(channel) = inner.snapshot_channel.lock().unwrap().as_ref() {
                let message = Message::Account(Arc::new(MessageAccount::from_geyser(
                    account, slot, true, None, omit_data,
                )));
                match channel.send(Box::new(message)) {
                    Ok(()) => metrics::message_queue_size_inc(),
                    Err(_) => {
                        if !inner.snapshot_channel_closed.swap(true, Ordering::Relaxed) {
                            log::error!("failed to send message to startup queue: channel closed")
                        }
                    }
                }
            }

            Ok(())
        })
    }

    fn update_account_for_bank(
        &self,
        account: ReplicaAccountInfoVersions,
        slot: u64,
        bank_id: BankId,
    ) -> PluginResult<()> {
        self.with_inner(|inner| {
            let account = match account {
                ReplicaAccountInfoVersions::V0_0_1(_info) => {
                    unreachable!("ReplicaAccountInfoVersions::V0_0_1 is not supported")
                }
                ReplicaAccountInfoVersions::V0_0_2(_info) => {
                    unreachable!("ReplicaAccountInfoVersions::V0_0_2 is not supported")
                }
                ReplicaAccountInfoVersions::V0_0_3(info) => info,
                ReplicaAccountInfoVersions::V0_0_4(_info) => {
                    unreachable!("ReplicaAccountInfoVersions::V0_0_4 is not supported")
                }
            };

            let Some(omit_data) = inner.account_data_policy(account) else {
                return Ok(());
            };

            let message = Message::Account(Arc::new(MessageAccount::from_geyser(
                account,
                slot,
                false,
                Some(bank_id),
                omit_data,
            )));
            inner.send_message(message);
            Ok(())
        })
    }

    fn notify_end_of_startup(&self) -> PluginResult<()> {
        self.with_inner(|inner| {
            let _snapshot_channel = inner.snapshot_channel.lock().unwrap().take();
            Ok(())
        })
    }

    /// Called when a bank-scoped slot status is updated.
    ///
    /// `bank_id` identifies the concrete bank instance associated with this
    /// status update. This method is called for statuses tied to a particular
    /// `Bank`: `Confirmed`, `Processed`, `Rooted`, and `CreatedBank`.
    #[allow(unused_variables)]
    fn update_bank_status(
        &self,
        slot: Slot,
        parent: Option<u64>,
        status: &SlotStatus,
        bank_id: BankId,
    ) -> PluginResult<()> {
        self.with_inner(|inner| {
            let message = Message::Slot(Arc::new(MessageSlot::from_geyser(
                slot,
                parent,
                status,
                Some(bank_id),
            )));

            match status {
                SlotStatus::Processed | SlotStatus::Confirmed | SlotStatus::Rooted => {
                    // Processed/Confirmed/Finalized slot status updates are delivered by the block reconstruction loop once their bank seals.
                    // They still go through geyser_loop, which hands them to block reconstruction without broadcasting them,
                    // so they keep their order with the bank data, CreatedBank and Dead sent before them.
                    //
                    // They used to go straight to block reconstruction and could overtake everything still queued in geyser_loop:
                    //
                    // 1. A Dead for an older bank discarded the new bank whose status overtook it.
                    //    Block reconstruction discards every bank registered for the Dead's slot.
                    //
                    //    slot 9 ◄── slot 10
                    //               ├── b1   replay fails → Dead(10)
                    //               └── b2   repaired replacement, must be delivered
                    //
                    //    agave sends:    CreatedBank(b1) ─► Dead(10) ─► seal(b2) ─► Processed(b2)
                    //                                                                    │
                    //                           ┌────────────────────────────────────────┘
                    //                           │ direct channel, skips geyser_loop
                    //                           ▼
                    //    storage gets:   CreatedBank(b1) ─► Processed(b2) ─► Dead(10) ─► seal(b2)
                    //
                    //    Processed(b2)   slot_to_banks[10] = [b1, b2]
                    //    Dead(10)        discards every bank of slot 10: b1 and b2   ✘
                    //    seal(b2)        b2 is discarded, so its data is dropped
                    //    result          slot 10 is never delivered
                    //
                    // 2. A loser whose data arrived after its winner's Confirmed was replayed as confirmed.
                    //    Losers are only discarded among the banks already registered when the slot resolves.
                    //
                    //    slot 9 ◄── slot 10
                    //               ├── b1   froze, then dumped as a duplicate (loser)
                    //               └── b2   repaired, Confirmed (winner)
                    //
                    //    agave sends:    seal(b1) ─► seal(b2) ─► Confirmed(b2)
                    //                                                 │
                    //                   ┌─────────────────────────────┘
                    //                   │ direct channel, skips geyser_loop
                    //                   ▼
                    //    storage gets:   Confirmed(b2) ─► seal(b1) ─► seal(b2)
                    //
                    //    Confirmed(b2)   resolved[10] = b2, discards the other banks of slot 10: none yet
                    //    seal(b1)        b1 is not discarded, so it is added to replayed_slot[10]   ✘
                    //    seal(b2)        replayed_slot[10] = [b1, b2]
                    //    result          a Confirmed replay of slot 10 serves b1 and b2
                    //
                    // 3. A child's commitment never reached its parent when the status arrived before the data.
                    //    Passing a commitment up needs the child's parent slot, which is only known once its data arrives.
                    //
                    //    slot 9 ◄── slot 10 (b2) ◄── slot 11 (b3)
                    //               no own Confirmed  Confirmed
                    //
                    //    agave sends:    seal(b2) ─► seal(b3) ─► Confirmed(b3)
                    //                                                 │
                    //                   ┌─────────────────────────────┘
                    //                   │ direct channel, skips geyser_loop
                    //                   ▼
                    //    storage gets:   Confirmed(b3) ─► seal(b2) ─► seal(b3)
                    //
                    //    Confirmed(b3)   slot 11 floor = Confirmed; b3 has no buffer, so its parent is unknown
                    //                    → slot 10 is not raised, and the floor is marked as already raised
                    //    seal(b2)        slot 10 has no floor → nothing
                    //    seal(b3)        emits slot 11 Processed + Confirmed, but never walks up to slot 10   ✘
                    //    result          slot 10 is never delivered at Confirmed
                    inner.send_message(message.clone());
                }
                SlotStatus::Dead(_) => {
                    // geyser_loop sends it at processed. Block reconstruction discards the slot's
                    // banks and sends it at confirmed and finalized, as it lands.
                    inner.send_message(message.clone());
                }
                variant @ (SlotStatus::FirstShredReceived | SlotStatus::Completed) => {
                    unreachable!(
                        "variant {:?} is expected to be emitted from `update_slot_status`",
                        variant
                    )
                }
                SlotStatus::CreatedBank => {
                    // geyser_loop broadcasts it at processed, and block reconstruction needs it to
                    // seal the bank. At confirmed and finalized, block reconstruction sends it with
                    // the bank's content when the bank reaches that level, so it is not broadcast
                    // there now.
                    inner.send_message(message.clone());
                }
            }

            // Deshred subscribers need to receive all slot status updates.
            inner.send_deshred_message(message.clone());

            // Blocks meta subscribers need to receive all slot status updates.
            inner.send_blocks_meta_message(message);

            metrics::update_slot_status(status, slot);
            Ok(())
        })
    }

    /// Hands a slot status that names no bank to geyser_loop, the deshred subscribers and the
    /// block meta storage.
    ///
    /// geyser_loop sends it at processed, and block reconstruction at confirmed and finalized.
    ///
    /// # Arguments
    ///
    /// * `slot` - The slot.
    /// * `parent` - The slot's parent, if the validator knows it.
    /// * `status` - [`SlotStatus::FirstShredReceived`] or [`SlotStatus::Completed`].
    ///
    /// # Returns
    ///
    /// Always `Ok(())`.
    ///
    /// # Panics
    ///
    /// Panics if the plugin is not loaded, or if `status` is one that
    /// [`GeyserPlugin::update_bank_status`] reports: [`SlotStatus::Processed`],
    /// [`SlotStatus::Confirmed`], [`SlotStatus::Rooted`], [`SlotStatus::CreatedBank`] or
    /// [`SlotStatus::Dead`].
    fn update_slot_status(
        &self,
        slot: u64,
        parent: Option<u64>,
        status: &SlotStatus,
    ) -> PluginResult<()> {
        self.with_inner(|inner| {
            let message = Message::Slot(Arc::new(MessageSlot::from_geyser(
                slot, parent, status, None,
            )));
            inner.send_message(message.clone());

            match status {
                SlotStatus::FirstShredReceived | SlotStatus::Completed => {}
                variant @ (SlotStatus::Processed
                | SlotStatus::Confirmed
                | SlotStatus::Rooted
                | SlotStatus::CreatedBank
                | SlotStatus::Dead(_)) => {
                    unreachable!(
                        "variant {:?} expected to be emitted from `update_bank_status`",
                        variant
                    );
                }
            }

            // Deshred subscribers need to receive all slot status updates.
            inner.send_deshred_message(message.clone());

            // Blocks meta subscribers need to receive all slot status updates.
            inner.send_blocks_meta_message(message);

            metrics::update_slot_status(status, slot);
            Ok(())
        })
    }

    fn notify_transaction_for_bank(
        &self,
        transaction: ReplicaTransactionInfoVersions,
        slot: solana_clock::Slot,
        bank_id: BankId,
    ) -> PluginResult<()> {
        self.with_inner(|inner| {
            #[allow(clippy::infallible_destructuring_match)]
            let transaction = match transaction {
                ReplicaTransactionInfoVersions::V0_0_4(info) => info,
            };

            let message = Message::Transaction(Arc::new(MessageTransaction::from_geyser(
                transaction,
                slot,
                bank_id,
            )));
            inner.send_message(message);

            Ok(())
        })
    }

    fn notify_entry_update_parent(
        &self,
        update_parent: ReplicaEntryUpdateParentInfoVersions,
    ) -> PluginResult<()> {
        self.with_inner(|inner| {
            let ReplicaEntryUpdateParentInfoVersions::V0_0_1(info) = update_parent;
            let message =
                Message::EntryUpdateParent(Arc::new(MessageEntryUpdateParent::from_geyser(info)));
            inner.send_message(message);
            Ok(())
        })
    }

    fn notify_deshred_update_parent(
        &self,
        update_parent: ReplicaDeshredUpdateParentInfoVersions,
    ) -> PluginResult<()> {
        self.with_inner(|inner| {
            let ReplicaDeshredUpdateParentInfoVersions::V0_0_1(info) = update_parent;
            let message = Message::DeshredUpdateParent(Arc::new(
                MessageDeshredUpdateParent::from_geyser(info),
            ));
            inner.send_deshred_message(message);
            Ok(())
        })
    }

    fn notify_entry_for_bank(
        &self,
        entry: ReplicaEntryInfoVersions,
        bank_id: BankId,
    ) -> PluginResult<()> {
        self.with_inner(|inner| {
            #[allow(clippy::infallible_destructuring_match)]
            let entry = match entry {
                ReplicaEntryInfoVersions::V0_0_1(_entry) => {
                    unreachable!("ReplicaEntryInfoVersions::V0_0_1 is not supported")
                }
                ReplicaEntryInfoVersions::V0_0_2(entry) => entry,
            };

            let message = Message::Entry(Arc::new(MessageEntry::from_geyser(entry, bank_id)));
            inner.send_message(message);

            Ok(())
        })
    }

    fn notify_block_metadata_for_bank(
        &self,
        blockinfo: ReplicaBlockInfoVersions,
        bank_id: BankId,
    ) -> PluginResult<()> {
        self.with_inner(|inner| {
            #[allow(clippy::infallible_destructuring_match)]
            let blockinfo = match blockinfo {
                ReplicaBlockInfoVersions::V0_0_5(info) => info,
            };

            let message =
                Message::BlockMeta(Arc::new(MessageBlockMeta::from_geyser(blockinfo, bank_id)));

            // It's super important that block-meta message goes to the geyser loop message channel,
            // and not straight to block-reconstruction.
            // The reason why is during block freeze, in agave, some account update are emitted really late, but before block-meta.
            // In order to guarantee those account update are seen by the block-reconstruction state machine and all downstream customer,
            // we must send the block-meta message to the geyser loop, so that it be emitted to the block-reconstruction loop after all account update messages have been processed.
            inner.send_message(message.clone());
            inner.send_blocks_meta_message(message);

            Ok(())
        })
    }

    fn notify_deshred_transaction(
        &self,
        transaction: ReplicaDeshredTransactionInfoVersions,
        slot: u64,
    ) -> PluginResult<()> {
        self.with_inner(|inner| {
            let message = Message::DeshredTransaction(Arc::new(
                MessageDeshredTransaction::from_geyser_versioned(transaction, slot),
            ));
            inner.send_deshred_message(message);

            Ok(())
        })
    }

    fn notify_block_footer(
        &self,
        block_footer: ReplicaBlockFooterInfoVersions,
        bank_id: BankId,
    ) -> PluginResult<()> {
        self.with_inner(|inner| {
            #[allow(clippy::infallible_destructuring_match)]
            let info = match block_footer {
                ReplicaBlockFooterInfoVersions::V0_0_2(info) => info,
            };

            let message =
                Message::BlockFooter(Arc::new(MessageBlockFooter::from_geyser(info, bank_id)));
            inner.send_message(message);

            Ok(())
        })
    }

    fn notify_contact_info(
        &self,
        info: ReplicaContactInfoVersions,
        is_startup: bool,
    ) -> PluginResult<()> {
        self.with_inner(|inner| {
            #[allow(clippy::infallible_destructuring_match)]
            let info = match info {
                ReplicaContactInfoVersions::V0_0_1(info) => info,
            };
            let message = ContactInfoMessage::Node(Arc::new(MessageContactInfo::from_geyser(info)));
            inner.send_contact_info_message(message, is_startup);
            Ok(())
        })
    }

    fn notify_contact_info_removed(&self, pubkey: &[u8]) -> PluginResult<()> {
        self.with_inner(|inner| {
            let message = ContactInfoMessage::Removed(Arc::new(
                MessageContactInfoRemoved::from_geyser(pubkey),
            ));
            // Removals only occur once the startup replay is done.
            inner.send_contact_info_message(message, false);
            Ok(())
        })
    }

    fn contact_info_notifications_enabled(&self) -> bool {
        true
    }

    fn account_data_notifications_enabled(&self) -> bool {
        true
    }

    fn account_data_snapshot_notifications_enabled(&self) -> bool {
        false
    }

    fn transaction_notifications_enabled(&self) -> bool {
        true
    }

    fn entry_notifications_enabled(&self) -> bool {
        true
    }

    fn deshred_transaction_notifications_enabled(&self) -> bool {
        true
    }

    fn deshred_transaction_alt_resolution_enabled(&self) -> bool {
        true
    }

    fn block_footer_notifications_enabled(&self) -> bool {
        true
    }
}

#[no_mangle]
#[allow(improper_ctypes_definitions)]
/// # Safety
///
/// This function returns the Plugin pointer as trait GeyserPlugin.
pub unsafe extern "C" fn _create_plugin() -> *mut dyn GeyserPlugin {
    let plugin = Plugin::default();
    let plugin: Box<dyn GeyserPlugin> = Box::new(plugin);
    Box::into_raw(plugin)
}
