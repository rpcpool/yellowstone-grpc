# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

**Note:** Version 0 of Semantic Versioning is handled differently from version 1 and above.
The minor version will be incremented upon a breaking change and the patch version will be incremented for features.

## [Unreleased]

### Features

- plugin: `owner_data_omit` in `grpc.filter_limits.accounts` lists owners whose account updates go out without data. The plugin keeps the update (pubkey, lamports, owner, executable, rent epoch, write version, transaction signature and index) and copies no data. It sets `omitted_data_len` to the data's length. `memcmp`, `datasize` and `token_account_state` filters do not match such an account; `account`, `owner` and `lamports` filters match it as usual. An update whose data is already empty goes out as usual. It applies during startup too, like `owner_reject`. An owner in both lists is a config error. The new counter `yellowstone_grpc_geyser_account_data_omitted_total` counts these updates. Earlier builds reject the key.
- plugin: `FilterLimitsAccounts::owner_policy` returns what the plugin does with an owner's updates (`OwnerPolicy::Send`, `SendWithoutData` or `Drop`), for plugins built on this crate. Breaking for such plugins: `MessageAccountInfo` has a new field `omitted_data_len`, and `MessageAccount::from_geyser` and `MessageAccountInfo::from_geyser` take an `omit_data` argument.
- proto: `SubscribeUpdateAccountInfo` has an optional `omitted_data_len` (10), set only when the server left non-empty data out by `owner_data_omit`. Rust code that builds `SubscribeUpdateAccountInfo` with a struct literal must add the field.

# 2026-12-09

- yellowstone-grpc-geyser 18.0.0
- yellowstone-grpc-proto 15.0.0

### Features

- plugin: a `Dead` slot update carries the `bank_id` of the bank that died, and its parent slot. Agave 4.5 reports `Dead` per bank through `update_bank_status`, and no longer through `update_slot_status`. A `Dead` used to carry no `bank_id`.
- proto: `SubscribeUpdateAccountInfo` has an optional `txn_index`, the block index of the transaction that wrote the account. It is the same index as `SubscribeUpdateTransactionInfo.index`. The plugin leaves it unset for now, because agave 4.5.0-rc.1 sends account updates without it.
- proto/plugin: `RewardType` has a new value, `BlockRevenueSharing` (7). Agave 4.5 pays a stake account its share of block revenue as a separate reward of this type. So the rewards of a block can list one stake account twice: `Staking` for inflation and `BlockRevenueSharing` for the revenue share. A reward type that the proto does not have yet goes out as `Unspecified`.

### Misc

- Update `.claude/rules/geyser-ordering.md`, the reference for the order agave delivers geyser callbacks in, to agave 4.5.

- Update Rust toolchain to ver 1.99.1.

# 2026-12-01

- yellowstone-grpc-geyser 17.0.4
- yellowstone-grpc-napi 0.4.1
- @triton-one/yellowstone-grpc@10.1.0

### Features

- plugin: updates go straight into the queue of each client whose filter keys can match them, instead of waking every client for every batch. At 400 subscribers against 16.2.0, processed account p99 goes from 4.4-6.6 ms to 0.3-0.4 ms, entry p99 from 7.3-7.5 ms to 0.8 ms, confirmed account p99 from 10.1-10.9 ms to 3.5-3.6 ms, and plugin CPU from 1.93-1.96 to 0.76-0.78 cores. A client is routed when each of its filters is one of these, with 8192 distinct keys at most: a slot, entry, block meta or block footer filter; an account filter with an `account` list and no `cuckoo_accounts_filter`, or with an `owner` list and no `memcmp`; a transaction or transaction status filter with no `token_accounts` and an `account_required` list, or an `account_include` list without `cuckoo_account_include`. Other clients read the broadcast as before. A filter change moves a client between the two without losing or repeating an update at one commitment level. When a routed client's filter panics, only that client ends, with the disconnect reason `filter_failed`.
- plugin: `filter_apply_interval` (default `500ms`) is the shortest time between two filter changes applied for one `Subscribe` client. The first request that asks for something applies at once, and so do pings. A later change sent sooner waits, and only the newest waiting change applies when the interval ends. A later request with `from_slot` waits like any other change, and its `from_slot` is still ignored. A `from_slot` replay or a startup snapshot, and the backlog after a replay, use the first request's filter: a change sent meanwhile waits until they end, and then the newest applies, at once or when its interval ends. A waiting change is checked when it applies, so its filter error comes then, and a change that a newer one replaces is never checked. With `0s`, every change applies at once, or as soon as the replay or snapshot it was sent during ends, as before. Earlier builds reject the key.
- plugin: a client whose filter can be routed reads the broadcast until its owner has indexed its route keys, then moves to its route without missing or repeating an update. A new client gets its first update as soon as it would on the broadcast, a posted filter change to other keys applies from the next batch, and a subscribe storm no longer delays the clients that are already routed.

### Fixes

- plugin: optimistically confirmed slots on slow Agave hosts could cause slot skips in the plugin.
- plugin: HTTP-backed auth no longer panics when a forwarded header, `x-token` by default, holds bytes that are not valid ASCII. The request is now treated as unauthenticated and the resolver is not called. The panic was raised inside the connection task, before authentication finished. [#949](https://github.com/rpcpool/yellowstone-grpc/pull/949). Closes [#948](https://github.com/rpcpool/yellowstone-grpc/issues/948)
- plugin: an unload no longer leaves the file watcher's thread and its inotify instance behind. Each unload leaked both, so after enough reloads a load failed with `failed to create file watcher`.

### Misc

- plugin: each commitment level has one sender: the geyser loop at processed, and block reconstruction at confirmed and finalized. Block reconstruction hands its processed output to the geyser loop, and sends `FirstShredReceived`, `Completed` and `Dead` at confirmed and finalized. A commitment change can repeat or miss a slot status.
- plugin: the ping task observes `yellowstone_grpc_geyser_subscriber_queue_size` every 10 s, because a routed client does not wake for each update.
- plugin: `yellowstone_grpc_geyser_reverse_index_entries` shows how many index keys each commitment level's reverse index holds, and `yellowstone_grpc_geyser_reverse_index_hits_total` counts, by commitment level, the messages that reach an indexed subscriber (`path="index"`) and the messages broadcast to at least one passthrough subscriber (`path="passthrough"`).
- plugin: the route index has 4,096 shards that grow one at a time, so a growth no longer stops a sender for tens of milliseconds.
- plugin: the geyser loop and block reconstruction index route keys in slices, when they have nothing else to do or once the work has waited ten intervals: at most one slice per `reverse_index_interval` (default `1ms`), each at most `reverse_index_budget` (default `100us`) plus one step of 64 keys. Each owner takes in at most 64 route changes per pass, and a leave or a disconnected client no longer removes its keys inline. Earlier builds reject the two keys.
- plugin: block reconstruction frees the banks it evicts on a thread of its own, `solGrpcBankDrop`, instead of in its task. The thread takes the scheduling policy of the thread that loads the plugin. An unload stops it after its current chore and joins it once the runtime has shut down, so it never runs after the unload returns.
- ts-client: the napi binaries use the aws-lc-rs crypto provider for TLS instead of ring, which rustls 0.23.48 deprecates. A connection now offers the post-quantum X25519MLKEM768 key exchange first. A server without it uses X25519 from the same handshake, so the API and existing servers work as before. `@triton-one/yellowstone-grpc@10.1.0` depends on the napi 0.4.1 binaries.

## 2026-11-27

- yellowstone-grpc-geyser 17.0.3

### Misc

- plugin: build against agave 4.4.2, a stability release for all nodes.

## 2026-11-16

- yellowstone-grpc-geyser 17.0.2

### Features

- plugin: filter names count in the weight of a Subscribe queue update. An update weighs one more unit per `grpc.capacities.weight_filter_name_data_unit` bytes of its filter names, on top of its scaled weight. The default is `1024`, and `0` turns it off. An update that matched many filters with long names used to weigh the same as an update with no names.

### Fixes

- plugin: closing the last stream of a subscriber id no longer panics when another subscriber id shares its `yellowstone_grpc_geyser_concurrent_subscribe_per_subscriber_id` series. Prometheus keys a series by a 64-bit hash of the id, so two ids can share one. The panic happened while the plugin held the subscription tracker lock, so every later `Subscribe`, `SubscribeDeshred` and `SubscribeGossip` call failed until the plugin reloaded.

## 2026-11-10

- yellowstone-grpc-geyser 17.0.1

### Misc 

- plugin: updating base geyser version
- plugin: a subscribe request fails with `InvalidArgument` when a memcmp offset plus its data length overflows, or when an accounts data slice offset plus its length overflows. The plugin used to accept such a data slice and disconnect the client when it encoded the next account update. [#941](https://github.com/rpcpool/yellowstone-grpc/pull/941)

## 2026-11-05

- yellowstone-grpc-geyser 17.0.0

### Fixes

- plugin: a `Subscribe` or `SubscribeDeshred` request over `max_decoding_message_size` ends the stream with `RESOURCE_EXHAUSTED` and a message with the limit, and the request size when it is not compressed. The stream used to close with no status. STR-786
- plugin: the rejection logs `removed (request_too_large)` and a line with the subscription id and the status message. It counts in `yellowstone_grpc_geyser_client_disconnects_total` with `reason="request_too_large"`. It used to log and count as `client_disconnect`. STR-787

## 2026-10-30

- yellowstone-grpc-geyser 16.2.0
- yellowstone-grpc-client 17.0.0
- yellowstone-grpc-napi 0.4.0
- @triton-one/yellowstone-grpc@10.0.0

### Breaking

- client: `subscribe_with_reconnect` is rewritten and returns `ReconnectStream`. It yields `ReconnectEvent::Update(update)`, and `ReconnectEvent::Disconnected { partial_banks, replay_from_slot }` once per dropped connection. `partial_banks` lists the banks the user received content of but not their Block, footer or block meta: discard them. `ReconnectConfig::policy` is a `ReconnectPolicy`: `Replay { slots_behind }` (the default, `slots_behind: 0`) replays from that many slots before the last confirmed slot seen (from the first request's own `from_slot` before any confirmed slot is known), and the user handles duplicates; `NoReplay` resumes at the live tip. The stream drops what a later connection sends of a partial bank no replay resends. Any commitment is accepted, and the sink accepts filter changes, which also apply to every reconnect. A replayed bank carries only the latest write of each account, as the server stores it, so it can have fewer account updates than the same bank delivered live. `ReconnectConfig::backoff` is a retry budget of `max_retries` reconnects in a row, each after a growing delay; a connection that delivers a bank's Block, footer or block meta refills it, while a ping or a slot status alone does not. The internal filters are named `RECONNECT_FILTER_KEY` (`"__reconn"`). Removed: `ReconnectGeyserStream`, `AutoReconnect`, `DedupStream`, `DedupState`, `DEFAULT_SLOT_RETENTION`, `ReconnectionPolicy`, `DiscardReason`, `ReplacementReplay`, `SlotWinner`, `AUTORECONNECT_FILTER_KEY` and `ReconnectConfig::with_slot_retention`. `GrpcConnector::connect` and `TonicGrpcConnector` are kept, and `TonicGrpcConnector::new` takes the stream's `ReconnectRequest` instead of a request sender: the sink stores and sends a request, and a reconnect installs the new connection and resends the latest request, under one lock, so a filter change sent during a reconnect reaches the new connection; `test_tools::ScriptedConnector` scripts connections for tests.
- ts-client: `subscribeWithReconnect()` yields `{ type: "Update", update }` and `{ type: "Disconnected", partialBanks, replayFromSlot }` events, on top of yellowstone-grpc-client 17.0.0. The constructor's reconnect options take `policy` (`"Replay"` or `"NoReplay"`) and `slotsBehind` next to `backoff`. `AUTORECONNECT_FILTER_KEY` is renamed `RECONNECT_FILTER_KEY` (`"__reconn"`). The `DiscardBanks` event, `generation` and slot winners are gone. Requires the napi 0.4.0 binaries.

- plugin: only the first `SubscribeRequest` that asks for something can replay. `from_slot` on any later request is ignored, and a subscription with a startup snapshot never replays. Empty requests (no filter, no `from_slot`) before the first real one don't count, so `subscribe()` followed by a request with `from_slot` still replays: the Rust and TS SDKs' `subscribe()` send an empty request first. The plugin subscribes the client to no live channel until its first real request. STR-763
- plugin: at confirmed and finalized, a bank's commitment statuses arrive after its content and block meta, in the order Processed, Confirmed, Finalized. They used to arrive first, as soon as block reconstruction produced them. A bank's `CreatedBank` now arrives at confirmed and finalized with the bank's content, once, instead of as it landed. STR-763

### Fixes

- plugin: a `from_slot` replay joins the live stream with no duplicate and no gap, at every commitment. A bank that sealed between the client's subscription and the replay was sent twice. At processed, a bank in progress at connect now arrives whole, `CreatedBank` included, and a bank sealed but still waiting for its Processed status is no longer sent twice. STR-763

### Misc

- e2e: `replay-ordering` runs at processed, confirmed and finalized and checks every bank across the switch from replay to live. New `replay-contiguous` checks that a replay from one slot behind the tip loses no slot. The block footer scenarios run with the `default` module, under `scenarios/default/block_footer/`; the `alpenglow` tag and module are gone. `--tags` and `--exclude-tags` take comma-separated lists.
- e2e: the reconnect scenarios are replaced, for the new `ReconnectStream`. `reconnect-replay` and `reconnect-no-replay` cut a connection mid-bank. The `reconnect-accounts-only`, `reconnect-block-meta-only`, `reconnect-blocks-only`, `reconnect-block-footers-only` and `reconnect-created-bank-and-accounts` scenarios do the same for one kind of filter, or two at once, at every commitment with and without replay. `reconnect-sink-filters` changes filters mid-stream. `reconnect_blocks.rs` and the dedup bench are removed.
- ts-client: `try-reconnect.js` runs `subscribeWithReconnect()` against `TEST_ENDPOINT` from `.env`, through a local proxy that cuts the connection every few seconds, and prints each `Disconnected` event, the partial banks it drops and the banks a replay resends. It is not published with the package.
- examples: `client_with_reconnect` is rewritten for the new `ReconnectStream`. It builds each bank from its sysvar writes, drops the banks a `Disconnected` event lists, and skips the duplicates a replay resends. `--no-replay`, `--slots-behind`, `--commitment` and `--max-retries` pick the reconnect options.

## 2026-10-26

- yellowstone-grpc-client 16.0.1
- yellowstone-grpc-napi 0.3.2
- @triton-one/yellowstone-grpc@9.0.2

### Fixes

- client: `DedupStream` prunes slots whose first message is a `BlockMeta`. They were sealed without being added to the retention queue, so with a `blocks_meta` filter and no `slots` filter the dedup state grew by one entry per slot until the process ran out of memory. [#925](https://github.com/rpcpool/yellowstone-grpc/pull/925)

## 2026-10-20

- yellowstone-grpc-client 16.0.0
- yellowstone-grpc-napi 0.3.1
- @triton-one/yellowstone-grpc@9.0.1

### Breaking

- client: `subscribe_with_reconnect` returns `ReconnectGeyserStream` instead of `ReconnectStream<AutoReconnect<Streaming<SubscribeUpdate>, TonicGrpcConnector>>`. It yields the same `ReconnectEvent`s. `ReconnectStream` is public only with the `test-tools` feature.

### Fixes

- client: `DedupStream` drops a replayed `CreatedBank` of a bank it already delivered. It used to read it as a rollback and forget the bank, so the replayed copy of the block reached the client a second time. A `CreatedBank` of a new bank, or one without a `bank_id`, still resets the slot.

### Misc

- client: `ReconnectGeyserStream`, `ReconnectStream`, `ReconnectEvent` and `BankRef` move from `lib.rs` to the `reconnect_geyser_stream` module. `ReconnectEvent` and `BankRef` keep their crate-root paths.
- ts-client: `@triton-one/yellowstone-grpc@9.0.1` depends on the napi 0.3.1 binaries, rebuilt against yellowstone-grpc-client 16.0.0 and the current proto.
- e2e: the reconnect scenarios are faster and no longer fail at random. They cut the first connection after three block metas, mid-bank, instead of on a 4s timer. `reconnect-blockmachine` discards and replaces a partially delivered bank through `ReconnectStream` instead of patching it with `DedupStream`. The bank scenarios narrow their filters to sysvar accounts and vote transactions, and `reconnect-bank-integrity` checks the rebuilt bank against the finalized winner instead of a second full-block stream.

## 2026-10-17

- yellowstone-grpc-geyser 16.1.4

### Misc
- plugin: update agave dependencies to 4.3.2

## 2026-10-16

- yellowstone-grpc-geyser 16.1.3

### Fixes

- plugin: Processed/Confirmed/Finalized slot statuses now go through the geyser loop, in order with the bank data, `CreatedBank` and `Dead` that agave sent before them. They used to go straight to block reconstruction and could overtake everything still queued in the geyser loop, which broke reconstruction in three ways:
  - A slot could be lost entirely. `Dead` carries no bank id, so it discards every bank of its slot. When a dead bank was repaired, the replacement bank's Processed could arrive before the `Dead`, and the `Dead` then discarded the replacement too. The slot was never delivered at any commitment.
  - A duplicate block could be replayed as confirmed. When the winning bank's Confirmed arrived before the losing bank's data, the loser was not discarded, and a Confirmed replay of the slot served both blocks.
  - A slot could miss its Confirmed. A child's commitment is passed up to its parent through the child's parent slot, which was unknown when the status arrived before the child's data.

  The geyser loop hands these statuses to block reconstruction without broadcasting them, so clients still get each status once.
- plugin: a bank dumped as a duplicate before it froze no longer stops its replacement from being delivered at Processed. Agave sends no event for such a bank, so it stayed a second candidate for its slot forever, the slot never resolved, and the replacement's block, block meta and Processed status were held back until the replacement reached Confirmed, or forever if it never did. The only bank of a slot that sealed is now taken as the slot's bank.
- plugin: Processed is delivered per bank. When a duplicate block that was already delivered at Processed is replaced, the replacement is now delivered at Processed too, as soon as it seals and receives its own Processed status. It used to be held back until it reached Confirmed, although its accounts, transactions and entries were already streamed at Processed. A Processed subscriber can therefore get two blocks for one slot, told apart by `bank_id`. Confirmed and Finalized are still delivered once per slot, for the bank that reached them.

### Misc

- deps: update `rustls` to 0.23.46 in `Cargo.lock`.
- deny: drop the `RUSTSEC-2026-0009` ignore. `time` is now 0.3.55 and the toolchain is above the Rust 1.88 the fix needed.
- Add `.claude/rules/geyser-ordering.md`, a reference for the order agave 4.3 delivers geyser callbacks in, for Claude Code. Ignore `.claude/settings.local.json`.

## 2026-10-12

- yellowstone-grpc-geyser 16.1.2

### Fixes

- plugin: a `from_slot` subscription at processed no longer loses the start of a bank that was in progress when the client connected. The client gets that bank whole when it seals, and replay stays sealed-only. A replay with nothing to return no longer ends the subscription.

## 2026-10-07

- yellowstone-grpc-geyser 16.1.1
- @triton-one/yellowstone-grpc@9.0.0

### Breaking

- ts-client: block footer certificates are typed messages (`BlockFooterFinalCert`, `BlockFooterSkipRewardCert`, `BlockFooterNotarRewardCert`) in fields 9, 10 and 11, as in yellowstone-grpc-proto 14.0.1. The wincode bytes fields 6, 7 and 8 are gone. The block footer types are exported, and a `block_footer` filter cannot use the reserved reconnect filter name. To upgrade from 8.x, read the certificates from the typed fields.

### Features
- plugin: tracking of data load for clients, per message weights, configurable scales and weights per type of message

## 2026-09-29

- yellowstone-grpc-proto 14.0.1
- yellowstone-grpc-geyser 16.1.0
- yellowstone-grpc-client 15.0.0
- @triton-one/yellowstone-grpc@8.0.0

### Breaking

- ts-client: reconnecting moves from `subscribe()` to the new `subscribeWithReconnect()`, which yields `Update` and `DiscardBanks` events. It requires processed commitment, no startup snapshot and no `fromSlot`. The constructor's reconnect options take only `backoff`, and `enabled`, `policy` and `slotRetention` are rejected. Requires the napi 0.3.0 binaries. To upgrade from 7.x, remove those three options and call `subscribeWithReconnect()` where you relied on reconnects.

- proto/plugin: block footer certificates are typed proto messages in fields 9, 10 and 11 instead of wincode bytes.

- proto: each `BlockFooterVotesAggregate` carries `signature_kind`, `signature`, `block_id` and the verbatim `signer_bitmap`.

### Features

- plugin: added `convert_from` and `convert_to` helpers between the block footer certificates and the agave types.

- plugin: added block footers to confirmed and finalized subscriptions and `from_slot` replay.

## 2026-09-25

- yellowstone-grpc-proto 14.0.0
- yellowstone-grpc-geyser 16.0.0
- yellowstone-grpc-client 14.0.0

### Breaking

- client: `subscribe` and `subscribe_with_request` no longer reconnect, even when a reconnect config is set. Use `subscribe_with_reconnect`, which requires processed commitment and no startup snapshot.

### Features

- client: added `subscribe_with_reconnect`, a bank-aware reconnecting stream. After a reconnect it emits `ReconnectEvent::DiscardBanks` for partially delivered banks, with the finalized winners, before the replacement updates.

- proto/plugin/client: added standalone Alpenglow block footer updates via the `block_footer` filter.

- proto/plugin: added opt-in Alpenglow block footer certificates via `include_certificates`.

- proto/plugin: added Alpenglow entry and deshred update parent messages, opt-in via `include_update_parent` on the entry and deshred transaction filters. Clients that do not set it get no new message types.

- proto/plugin: added `bank_id` to `SubscribeUpdateBlock`, matching `SubscribeUpdateBlockMeta` and `SubscribeUpdateEntry`.

### Fixes

- plugin: `convert_from::create_tx_meta` respects `inner_instructions_none` and `log_messages_none` instead of always returning empty collections.
- plugin: `convert_from::create_reward` decodes unknown `reward_type` values as `None` instead of failing the whole conversion.
- plugin: gossip contact info stores the startup replay complete flag even with no subscriber waiting, so `contact info startup replay complete` is logged once instead of on every update.
- plugin: block reconstruction drops a bank cleared by an Alpenglow update parent, so the replacement bank's block is still delivered when its commitment is inherited from a descendant.
- client: `subscribe_with_reconnect` resumes after the last finalized slot instead of the first slot of the subscription, so a reconnect later than the server replay window no longer fails with `OutOfRange`.
- client: `subscribe_with_reconnect` forgets banks at or below the last finalized slot, so a long lived stream no longer fails with `bank tracking limit reached` after 65,536 banks.
- client: `DedupStream` keys account writes without a transaction signature by their content, so the second Clock sysvar write per slot on Alpenglow is no longer dropped as a duplicate, and the same write replayed by another endpoint is still recognised.
- client: `DedupStream` reconciles a slot that was only partly delivered before a reconnect and releases only the updates not seen yet, instead of delivering the whole slot again (port of #883 to 4.3).
- client: `subscribe_with_reconnect` only forgets banks below the replay boundary, so a second reconnect during recovery no longer delivers complete banks between the boundary and the finalized slot twice.

## 2026-09-15

- yellowstone-grpc-client 13.5.1

### Fixes

- client: fix duplicate events when replaying partial slots after reconnect.

### Fixes

- plugin: `convert_from::create_tx_meta` respects `inner_instructions_none` and `log_messages_none` instead of always returning empty collections.
- plugin: `convert_from::create_reward` decodes unknown `reward_type` values as `None` instead of failing the whole conversion.
- plugin: block reconstruction drops a bank cleared by an Alpenglow update parent, so the replacement bank's block is still delivered when its commitment is inherited from a descendant.
- client: `subscribe_with_reconnect` resumes after the last finalized slot instead of the first slot of the subscription, so a reconnect later than the server replay window no longer fails with `OutOfRange`.
- client: `subscribe_with_reconnect` forgets banks at or below the last finalized slot, so a long lived stream no longer fails with `bank tracking limit reached` after 65,536 banks.

## 2026-08-31

- yellowstone-grpc-geyser 15.2.1

### Misc

- plugin: removed restrictive (crate) requirements

## 2026-08-28

- yellowstone-grpc-proto 12.7.0
- yellowstone-grpc-geyser 15.2.0
- yellowstone-grpc-client 13.5.0

### Features

- proto/plugin/client: added the `SubscribeGossip` method, which streams the validator's gossip contact info table. 

### Misc

- plugin: `SubscribeGossip` requires the plugin to be loaded when the validator starts. Agave does not replay the table to a plugin loaded later, so a hot-loaded plugin never builds a complete table.

## 2026-08-25

- yellowstone-grpc-client-nodejs 7.0.0
- yellowstone-grpc-client 13.4.0

### Fixes

- Fixes backpressure issue [#854](https://github.com/rpcpool/yellowstone-grpc/issues/854)

### Features

- new `Mock` variant for `GeyserStream` in `yellowstone-grpc-client` when `test-tools` feature-flag is enabled.

### Breaking

- The `napi`'s `DuplexStream` and `DuplexStreamDeshred` `writes_raw` method now returns a `Promise` instead of being synchronous call.

## 2026-08-19

- yellowstone-grpc-client-nodejs-6.0.0

### Features

- added support for compressed transaction filters.
- added support for token owner matching.

### Breaking

- nodejs: `6.0.0` bumps it's dependencies in package.json.


## 2026-08-17

- yellowstone-grpc-geyser 15.1.2

### Fixes

- plugin: performance optimization of account update filtering

## 2026-08-13

- yellowstone-grpc-geyser 15.1.1

### Fixes

- plugin: reconstruct V1 messages in `convert_from::create_message` instead of downgrading them to V0. `convert_to` already emits `Message.config` for V1, but `convert_from` only checked the `versioned` boolean, which is true for both V0 and V1

## 2026-08-10

- yellowstone-grpc-proto 12.6.0
- yellowstone-grpc-geyser 15.1.0

### Features

- proto/plugin: support `cuckoo_account_include` on transaction subscriptions so clients can filter large address sets without sending every pubkey

### Misc

- plugin perf: match transaction `account_include`/`account_exclude` against the shorter of the transaction keys or the filter list, and skip the account path when a subscriber has no account filters

## 2026-08-06

- yellowstone-grpc-geyser 14.2.4

### Misc

- plugin perf: use tonic's vectored writes for less overhead and copying when using TLS

## 2026-08-04

- yellowstone-grpc-geyser 14.2.3

### Fixed

- Fixed queue size metric, previously ignored block_meta message

### Misc

- plugin perf: separated commitment level messages to subscribers into separate channels to reduce wakeups

## 2026-07-31

- yellowstone-grpc-client 13.3.0
- yellowstone-grpc-client-simple-12.3.1
- yellowstone-grpc-client-nodejs-5.1.0

### Features

- Added `ReconnectionPolicy` so a subscription can choose whether or not to auto-reconnect from the tip without paying for replay or dedup.

### Fixes

- Fixed the internal `__autoreconnect` filter being stripped from the stored subscription when a user changed filters mid-stream, which silently prevented data recovery on every subsequent reconnect.

### Breaking
- Changed `AutoReconnect::new` to take the raw stream instead of `DedupStream<S>`; `DedupStream` now wraps `AutoReconnect` rather than being wrapped by it.
- Changed `reconnect_config` to `Option<ReconnectConfig>` and removed `ReconnectConfig::no_reconnect()`; `None` now expresses "no reconnect".
- Moved `slot_retention` from `ReconnectConfig` into `ReconnectionPolicy::Replay`.

## 2026-07-24

- yellowstone-grpc-geyser 14.2.2

### Fixed

- Fixed `yellowstone_grpc_geyser_concurrent_subscribe_per_subscriber_id` when `subscription_limit_enforce` is set to false.
- The `BlockMeta` message is now handle and only sent to geyser loop before being delegated to the block-reconstruction loop, this ensure we see all account updates before block-meta since on block `freeze` new account update are emitted really late, so a race could happen and cause lost account updates.

### Misc

- plugin perf: moved Arc<> to outer objects in Message enum type, reducing overall size of each send() and recv()

## 2026-07-22

- yellowstone-grpc-geyser 14.2.1

### Fixes

- Fixed `from_slot` replay never delivering `Message::Block`: subscribers with a `blocks` filter had their replay request accepted but received zero replayed messages (the filter matches none of the raw Account/Transaction/Entry/BlockMeta messages), silently resuming from the live head with a state gap. Replay now emits the precomputed block message between block content and `BlockMeta`, mirroring the live broadcast path. Regression from [#750](https://github.com/rpcpool/yellowstone-grpc/pull/750); the fix was originally part of [#810](https://github.com/rpcpool/yellowstone-grpc/pull/810) but was not imported by [#809](https://github.com/rpcpool/yellowstone-grpc/pull/809). Closes [#830](https://github.com/rpcpool/yellowstone-grpc/issues/830). Thanks to @zoukba0014

## 2026-07-08

- yellowstone-grpc-geyser 14.2.0

### Features

- Added `yellowstone_grpc_geyser_filter_stats`, a filter-complexity histogram metric labeled by `subscriber_id`, filter `type`, and `condition`.
- Added per-group `len` observations for filter-complexity metrics (`accounts`, `transactions`, `transaction_status`, and `blocks`).
- Added `watch_file` option in configuration for `GrpcTlsConfig` to automatically hot-swap server certificate(s) [#816](https://github.com/rpcpool/yellowstone-grpc/pull/816/changes#diff-3844993256ceeb4ce89d37c67a6be13a8193b0cd2bdbd9bc7a380cb1908cc8fe)
- Added billing metering option in the auth configuration [#817](https://github.com/rpcpool/yellowstone-grpc/pull/817)

### Fixes

- Enabled address lookup table resolution for deshred transactions. The plugin left agave's `deshred_transaction_alt_resolution_enabled` at its default of `false`, so V0 transaction lookups were never resolved and `loaded_addresses` stayed empty. As a result subscribers received no ALT addresses and account filters could not match ALT-loaded keys.
- Fixed a subscription-tracking edge case where counter updates could leak if execution failed before `ClientSession` creation.
- Reworked subscription tracking to use an owned RAII permit with `Drop`, making acquire/release semantics explicit and safer.

### Breaking

- Renamed Prometheus metric prefixes from `yellowstone_grpc_*` to `yellowstone_grpc_geyser_*`.
- Removed `/debug_clients` endpoint from the auxiliary sidecar server.
- Changed client-loop logs to include subscriber context for improved monitoring and troubleshooting.
- Changed `yellowstone_grpc_geyser_subscriber_queue_size` from `IntGaugeVec` to `HistogramVec` to better represent multiple concurrent subscriptions per subscriber.
- Removed 'yellowstone_grpc_geyser_batch_size' metric due to geyser_loop overhead and unnecessary tracking

### Misc
- Introduced a stream which feeds data into the geyser and block reconstruction loops
- Optimizes the geyser_loop processed message feed by moving block reconstruction, block meta and slot messages to a 1hop channel send instead of running through geyser_loop
- Optimizes geyser_loop by lazily encoding messages on a first visit basis instead of encoding them in geyser_loop
- Optimizes block reconstruction message ingress and egress
- Optimizes replay 
- Wrap MessageSlot in an Arc to reduce overall size of 'Message' to 40 bytes down from 80, reducing amount of memory required during copy and allocate

## 2026-07-03

- yellowstone-grpc-geyser 14.1.0

### Fixes

- missing Confirmed/Finalized message when `replay_capacity` was set to 0 [#809](https://github.com/rpcpool/yellowstone-grpc/pull/809)
- missing `parent` value field in `SubscribeSlotUpdate` [#809](https://github.com/rpcpool/yellowstone-grpc/pull/809)
- fixed some edge cases in block reconstruction where bank-reset or forks detection did not properly refresh min slot.
- added new e2e tests in `yellowstone-grpc-e2e-tools` around message ordering guarantees.
- fixed missing `BlockMeta` in `confirmed/finalized` subscription

### Features

- in-plugin authentication resolution [#795](https://github.com/rpcpool/yellowstone-grpc/pull/795)

### Related PRs

- [#809](https://github.com/rpcpool/yellowstone-grpc/pull/809)
    - imports changes from [#810](https://github.com/rpcpool/yellowstone-grpc/pull/810)

## 2026-07-02

- yellowstone-grpc-geyser 14.0.0
- yellowstone-grpc-client 13.2.0

### Features

- Implementation of `SubscribeDeshred` transaction [#801](https://github.com/rpcpool/yellowstone-grpc/pull/801/changes/5bfc22fe9e158db4053e5e456b2bb7d25ef657b4)
- Implements feature-gated `GeyserGrpcBuilder::connect_with_connector` (enabled via `test-tools` feature flag) [#800](https://github.com/rpcpool/yellowstone-grpc/pull/800)

### Breakings

- The `yellowstone-grpc-geyser` plugin compiles to target agava `v4.1.0` using `1.95` rust toolchain.

## 2026-06-26

- yellowstone-grpc-geyser 13.3.1

### Misc

- plugin: Optimize geyser_loop and block_reconstruction_loop, fixed double Slot notifications, fixed Block messages being delayed [#793](https://github.com/rpcpool/yellowstone-grpc/pull/793)

## 2026-06-23

- yellowstone-grpc-geyser 13.3.0

### Features

- plugin: added `listen` configuration fields to replace `address` field that will become deprecated. [#773](https://github.com/rpcpool/yellowstone-grpc/pull/773)
- plugin: supports `cert_dir` in geyser configuration [#773](https://github.com/rpcpool/yellowstone-grpc/pull/773), allowing you to load an HAPROXY-style certificate folder and do multi SNI certificate resolution for TLS connection.

### Misc

- plugin: Optimize filtering using `FoldHash` hash-based containers. [#774](https://github.com/rpcpool/yellowstone-grpc/pull/774)

### Deprecated

- plugin: `address` field in the `grpc` configuration. Use `listen` insteand.


## 2026-06-17

### Fixes

- plugin: turns out block meta may arrive too early, even before all transaction for a given block have been emitted. We now buffer block meta and make sure the block can be sealed comparing transaction count from block meta.

## 2026-06-16

- yellowstone-grpc-geyser 13.2.4

### Fixes

- client: only quarantine slots pending replay verification, not live-sealed slots
- plugin: changed order of sent messages to client such that block_meta arrives 1 index before block message

## 2026-06-15

- yellowstone-grpc-geyser 13.2.3

### Fixes

- client: auto-reconnect now quarantines replayed slots and compares blockhashes to handle the equivocation problem, preventing silent data loss when reconnecting to a node with different block content for the same slot.

## 2026-06-03

- yellowstone-grpc-geyser 13.2.1

### misc

- refactor finalized/confirmed delivery to stay outside the processed message loop in geyser_loop

## 2026-06-02

- yellowstone-grpc-geyser 13.2.0

### misc

- refactor block reconstruction

## 2026-05-29

- yellowstone-grpc-geyser 13.1.1

### misc

- geyser: enabled Jemalloc, optimize geyser event delivery timing and implemented eager flushing 
Referenced PR(s) :[747](https://github.com/rpcpool/yellowstone-grpc/pull/747)

### breaking

- geyser: Removed parallel encoding. It performs 2x worse on transaction encoding and 10x worse on account encoding. The sync encoding function is still exposed in src/plugin/filter/encoder.rs.

## 2026-05-13

- yellowstone-grpc-geyser-13.1.0
- yellowstone-grpc-client-13.1.0
- yellowstone-grpc-proto-12.4.0

### Features
- proto: add `CompressedAccountFilterSet` for sending compact account filters over the wire which works on both account and block subscriptions, with a `CuckooHashAlgorithm` enum so we can swap algorithms later without breaking old clients ([#732](https://github.com/rpcpool/yellowstone-grpc/pull/732))
- geyser: integrate cuckoo matching into account and block filter paths ([#732](https://github.com/rpcpool/yellowstone-grpc/pull/732))

## 2026-04-29

- yellowstone-grpc-geyser-13.0.0
- yellowstone-grpc-proto-12.3.0

### Features
- geyser: bump agave monorepo dependencies to 4.0.0-rc.0
- geyser: bump Solana SDK dependencies to match agave 4.0.0-rc.0
- proto: add `commission_bps` field to `Reward` message in `solana-storage.proto` (SIMD-0291)
- geyser: track gRPC method in metered/bandwidth path metrics ([#735](https://github.com/rpcpool/yellowstone-grpc/pull/735))
- geyser: fall back to a no-op core-affinity wrapper on macOS so the plugin builds and runs on darwin ([#733](https://github.com/rpcpool/yellowstone-grpc/pull/733))

### Breaking
- geyser: requires Rust 1.94.1 toolchain (agave 4.0.0-rc.0 minimum)

## 2026-04-01

- yellowstone-grpc-client-13.1.0
- yellowstone-grpc-client-simple-12.3.0

### Features

- client: auto-reconnect stream for yellowstone-grpc-client ([#717](https://github.com/rpcpool/yellowstone-grpc/pull/717))
- geyser: set replay_stored_slots default to 150, added startup warning for low values ([#717](https://github.com/rpcpool/yellowstone-grpc/pull/717))

## [Triton Extension Patches]

### `deshred-transaction`

- geyser, client, proto: add deshred transaction subscription support with loaded addresses (ALT) via separate `SubscribeDeshred` RPC endpoint (`SubscribeUpdateDeshred` response type, `FilteredUpdateDeshred` server-side encoding, client methods, example CLI command with loaded address output, filtering on static and dynamically loaded account keys via `account_include`, `account_exclude`, `account_required`)
- geyser: add deshred filter tests (vote, account_include with static/loaded keys, account_exclude, account_required, pong generation)
- deps: update solana/agave git dependencies to v3.1.8 (`v3.1-triton-public`)
- deps: add `[patch.crates-io]` for triton fork compatibility

## 2026-04-10

- yellowstone-grpc-proto-12.2.0

### Features

- proto: add `SubscribeUpdateSlot` variant to `SubscribeUpdateDeshred` oneof for slot status updates on the deshred stream (enables client-side reconnection checkpointing)
- proto: add `slots` filter to `SubscribeDeshredRequest` (reuses `SubscribeRequestFilterSlots`)
- proto: add `completed_data_set_starting_shred_index` and `completed_data_set_ending_shred_index_exclusive` fields to `SubscribeUpdateDeshredTransactionInfo` (V2 deshred transaction metadata)

## 2026-03-31

- yellowstone-grpc-client-13.0.0
- yellowstone-grpc-client-nodejs-5.0.7
- yellowstone-grpc-client-simple-12.2.0
- yellowstone-grpc-geyser-12.2.0
- yellowstone-grpc-proto-12.1.0


### Breaking

Introduce API breaking that should facilitate maintenance and compilation errors.

- Removed generic interceptor types from `GeyserGrpcClient`
- Replaced `impl Sink<SubscribeRequest, Error = mpsc::SendError>` with `SubscribeRequestSink` type.
- Replaced `impl Sink<SubscribeDeshredRequest, Error = mpsc::SendError>` with `SubscribeDeshredRequestSink` type.
- Replaced `impl Stream<Item = Result<SubscribeUpdate, Status>>` with `GeyserStream` type.
- Replaced `impl Stream<Item = Result<SubscribeUpdateDeshred, Status>>` with `DeshredStream` type
- `SubscribeRequestSink`now returns `SubscribeRequestSinkError` instead of `mpsc::SendError`.
- Removed `GeyserGrpcClientError::SubscribeSendError` variant as no code branch could raise this error.

Referenced PR(s) :[721](https://github.com/rpcpool/yellowstone-grpc/pull/721)


# 2026-03-31

- yellowstone-grpc-client-12.2.0
- yellowstone-grpc-client-nodejs-5.0.7
- yellowstone-grpc-client-simple-12.2.0
- yellowstone-grpc-geyser-12.2.0
- yellowstone-grpc-proto-12.1.0

### Features
- client: deshred subscriptions support in the TypeScript SDK ([#718](https://github.com/rpcpool/yellowstone-grpc/pull/718))

## 2026-03-16

- yellowstone-grpc-client-12.2.0
- yellowstone-grpc-client-simple-12.2.0
- yellowstone-grpc-geyser-12.2.0
- yellowstone-grpc-proto-12.1.0

### Features
- geyser: add Unix domain socket support for multiple gRPC listener ([#671](https://github.com/rpcpool/yellowstone-grpc/pull/671))
- client: add `connect_uds` method for Unix domain socket connections ([#671](https://github.com/rpcpool/yellowstone-grpc/pull/671))
- client-simple: add `--uds` flag for Unix domain socket connections ([#671](https://github.com/rpcpool/yellowstone-grpc/pull/671))
- geyser: configurable per-subscriber subscription limit with enforce/observe mode ([#680](https://github.com/rpcpool/yellowstone-grpc/pull/680))
- support `drop_list` in geyser's JSON configuration file.

## 2026-02-24

- yellowstone-grpc-client-12.1.0
- yellowstone-grpc-client-simple-12.1.0
- yellowstone-grpc-geyser-12.1.0
- yellowstone-grpc-proto-12.1.0

### Fixes
- geyser: replace Arc::get_mut with OnceLock for pre-encoding to support shared ownership, added metrics for pre-encode hit/miss ([#683](https://github.com/rpcpool/yellowstone-grpc/pull/683))

- geyser: replace `OnDrop` with `ClientSession` RAII guard in `client_loop`, fixing missed cleanup on early-exit paths ([#687](https://github.com/rpcpool/yellowstone-grpc/pull/687)), ([#690](https://github.com/rpcpool/yellowstone-grpc/pull/690))
- geyser: fix ping and traffic metric ([#698](https://github.com/rpcpool/yellowstone-grpc/pull/698))
- geyser: revert encoding optimization commits ([#696](https://github.com/rpcpool/yellowstone-grpc/pull/696))

### Features

- proto: add `SubscribeDeshred` RPC with dedicated `SubscribeUpdateDeshred` response type, deshred transaction messages with loaded addresses (ALT) ([#684](https://github.com/rpcpool/yellowstone-grpc/pull/684))
- client: add `subscribe_deshred`, `subscribe_deshred_with_request`, `subscribe_deshred_once` methods returning `SubscribeUpdateDeshred` stream ([#684](https://github.com/rpcpool/yellowstone-grpc/pull/684))
- geyser: add `SubscribeDeshred` stub (returns `unimplemented` on non-triton-ext servers) ([#684](https://github.com/rpcpool/yellowstone-grpc/pull/684))
- geyser: spy incoming connections ([#697](https://github.com/rpcpool/yellowstone-grpc/pull/697))
- geyser: implemented metered traffic tracking ([#699](https://github.com/rpcpool/yellowstone-grpc/pull/699))

### Breaking

## 2026-02-06

- yellowstone-grpc-client-12.0.0
- yellowstone-grpc-client-simple-12.0.0
- yellowstone-grpc-geyser-12.0.0
- yellowstone-grpc-proto-12.0.0

### Features

- geyser: move plugin module from proto to geyser crate, removing all Solana dependencies from proto ([#675](https://github.com/rpcpool/yellowstone-grpc/pull/675))

### Breaking

- proto: removed `convert`, `plugin`, and `plugin-bench` features, these modules now live in `yellowstone-grpc-geyser` ([#675](https://github.com/rpcpool/yellowstone-grpc/pull/675))

## 2026-02-05

- yellowstone-grpc-client-11.1.0
- yellowstone-grpc-client-simple-11.1.0
- yellowstone-grpc-geyser-11.1.0
- yellowstone-grpc-proto-11.1.0

### Features

- proto: pre-encode account content to reduce serialization overhead ([#657](https://github.com/rpcpool/yellowstone-grpc/pull/657))
- proto: pre-encode transaction content to reduce serialization overhead ([#653](https://github.com/rpcpool/yellowstone-grpc/pull/653))
- geyser: parallel encoding with Rayon threadpool and plugin lifecycle management ([#661](https://github.com/rpcpool/yellowstone-grpc/pull/661))

## 2026-01-29

- yellowstone-grpc-client-11.0.1
- yellowstone-grpc-geyser-11.0.1
- yellowstone-grpc-proto-11.0.1

### Fixes

- geyser: do not skip ping logic even if the channel is full ([#662](https://github.com/rpcpool/yellowstone-grpc/pull/662))
- geyser: keep connection alive on client send half-close ([#670](https://github.com/rpcpool/yellowstone-grpc/pull/670))

### Features

- geyser: add client disconnect metrics ([#663](https://github.com/rpcpool/yellowstone-grpc/pull/663))

## 2026-01-20

- yellowstone-grpc-geyser-10.0.0
- yellowstone-grpc-client-simple-10.0.0
- yellowstone-grpc-client-10.0.0
- yellowstone-grpc-geyser-10.0.0
- yellowstone-grpc-proto-10.0.0
- @triton-one/yellowstone-grpc-5.0.0

### Breaking
- The `@triton-one/yellowstone-grpc` TypeScript SDK client has migrated from `@grpc/grpc-js` to `napi-rs` for gRPC connection and subscription management
- Unary calls via the TypeScript are not supported
- gRPC channnel options changed from snake_case to cameCase

## 2026-01-16

- yellowstone-grpc-client-11.0.0
- yellowstone-grpc-geyser-11.0.0
- yellowstone-grpc-proto-11.0.0

### Breaking

- solana: upgrade dependencies to 3.1.x

## 2025-11-27

- yellowstone-grpc-client-simple-10.1.1
- yellowstone-grpc-client-10.1.1
- yellowstone-grpc-geyser-10.2.0
- yellowstone-grpc-proto-10.1.1

### Features

- Made `GeyserGrpcClient` implements `Clone`


## 2025-10-25

- yellowstone-grpc-client-simple-10.1.1
- yellowstone-grpc-client-10.1.1
- yellowstone-grpc-geyser-10.1.1
- yellowstone-grpc-proto-10.1.1

### Fixes

- deps: use spl-token-2022-interface instead of spl-token-2022

## 2025-10-16

- yellowstone-grpc-proto-10.1.0
- yellowstone-grpc-geyser-10.1.0
- yellowstone-grpc-client-10.1.0

### Features

- Imported patch from 9.1.0 to support Bytes Account data field.

## 2025-10-16

- yellowstone-grpc-proto-10.0.1
- yellowstone-grpc-geyser-10.0.1

### Fixes

- Added missing dynamic address in Message::Transaction's account keys. Since V3 there is not unified `account_keys` field in the transaction info message.

## 2025-10-16

- yellowstone-grpc-geyser-10.0.0
- yellowstone-grpc-client-simple-10.0.0
- yellowstone-grpc-client-10.0.0
- yellowstone-grpc-geyser-10.0.0
- yellowstone-grpc-proto-10.0.0

### Breaking

- Upgraded solana/agave dependencies to agave 3

## 2025-10-03

- yellowstone-grpc-proto 9.1.0
- yellowstone-grpc-client 9.1.0
- yellowstone-grpc-geyser 9.1.0

### Features

- Added optional feature-flag for `yellowstone-grpc-client` and `yellowstone-grpc-proto` to change `SubscribeUpdateAccountInfo::data` field from `Vec<u8>` to `Bytes`.
This feature will eventually become the default and then always `Bytes` as it offers better flexibility for client-side code.

## 2025-09-28

- yellowstone-grpc-proto 9.0.1
- yellowstone-grpc-client 9.0.1

### Fixes

- Removed all dependency version pinning at the workspace level for greater flexibility for users.

## 2025-09-11

- yellowstone-grpc-geyser-9.0.1

### Fixes

- Fixed unload in grpc geyser plugin.

## 2025-08-04

- yellowstone-grpc-geyser-9.0.0
- yellowstone-grpc-client-simple-9.0.0
- yellowstone-grpc-client-9.0.0
- yellowstone-grpc-geyser-9.0.0
- yellowstone-grpc-proto-9.0.0

### Breaking

- Upgaded to tonic 0.14.0 which can break customer code if they rely on tonic to do something else.

## 2025-08-01

- yellowstone-grpc-geyser-8.1.0

### Features

- geyser plugin exposes new metrics to measure subscriber performance such send/recv bandwidth load.
- Added metrics to measure the amount of account update and sizes we are receiving from agave.

## 2025-06-30

- @triton-one/yellowstone-grpc@4.1.0
- yellowstone-grpc-client-simple-8.0.0
- yellowstone-grpc-client-8.0.0
- yellowstone-grpc-geyser-8.0.0
- yellowstone-grpc-proto-8.0.0

### Features

- geyser, plugin, proto: add the new proto proto parameter `cost_units` ([#598](https://github.com/rpcpool/yellowstone-grpc/pull/598))

## 2025-06-01

- @triton-one/yellowstone-grpc@4.1.0
- yellowstone-grpc-client-simple-7.0.0
- yellowstone-grpc-client-7.0.0
- yellowstone-grpc-geyser-7.0.0
- yellowstone-grpc-proto-7.0.0

### Breaking

- geyser, plugin, proto: remove deprecated `solana-sdk` dependency ([#590](https://github.com/rpcpool/yellowstone-grpc/pull/590))

## 2025-05-01

- @triton-one/yellowstone-grpc@4.1.0
- yellowstone-grpc-client-simple-6.1.0
- yellowstone-grpc-client-6.1.0
- yellowstone-grpc-geyser-6.1.0
- yellowstone-grpc-proto-6.1.0

### Features

- proto: add unary method `SubscribeReplayInfo` ([#578](https://github.com/rpcpool/yellowstone-grpc/pull/578))

## 2025-03-17

- yellowstone-grpc-client-simple-6.0.1

### Fixes

- client: fix `SlotStatus` ([#557](https://github.com/rpcpool/yellowstone-grpc/pull/557))

## 2025-03-10

- @triton-one/yellowstone-grpc@4.0.0
- yellowstone-grpc-client-simple-6.0.0
- yellowstone-grpc-client-6.0.0
- yellowstone-grpc-geyser-6.0.0
- yellowstone-grpc-proto-6.0.0

### Breaking

- geyser: upgrade to v2.2 ([#554](https://github.com/rpcpool/yellowstone-grpc/pull/554))

## 2025-02-28

- yellowstone-grpc-geyser-5.0.1

### Fixes

- geyser: deserialize config param `replay_stored_slots` from the `String` ([#541](https://github.com/rpcpool/yellowstone-grpc/pull/541))

## 2025-02-06

- @triton-one/yellowstone-grpc@3.0.0
- yellowstone-grpc-client-simple-5.0.0
- yellowstone-grpc-client-5.0.0
- yellowstone-grpc-geyser-5.0.0
- yellowstone-grpc-proto-5.0.0

### Fixes

- geyser: fix filter with followed ping ([#532](https://github.com/rpcpool/yellowstone-grpc/pull/532))

### Breaking

- proto: add enum `SlotStatus` ([#529](https://github.com/rpcpool/yellowstone-grpc/pull/529))

## 2025-02-05

- yellowstone-grpc-client-simple-4.4.1
- yellowstone-grpc-client-4.2.1
- yellowstone-grpc-geyser-4.3.1
- yellowstone-grpc-proto-4.2.1

### Fixes

- geyser: runtime error on invalid commitment ([#528](https://github.com/rpcpool/yellowstone-grpc/pull/528))

## 2025-02-05

- @triton-one/yellowstone-grpc@2.1.0
- yellowstone-grpc-client-simple-4.4.0
- yellowstone-grpc-client-4.2.0
- yellowstone-grpc-geyser-4.3.0
- yellowstone-grpc-proto-4.2.0

### Features

- proto: add field `interslot_updates` ([#527](https://github.com/rpcpool/yellowstone-grpc/pull/527))

## 2025-01-13

- yellowstone-grpc-client-4.1.1

### Fixes

- client: re-export `ClientTlsConfig` ([#512](https://github.com/rpcpool/yellowstone-grpc/pull/512))

## 2025-01-07

- @triton-one/yellowstone-grpc@2.0.0

### Fixes

- nodejs: fix port for https ([#502](https://github.com/rpcpool/yellowstone-grpc/pull/502))

### Breaking

- nodejs: support ESM environment ([#509](https://github.com/rpcpool/yellowstone-grpc/pull/509))

## 2024-12-16

- yellowstone-grpc-client-simple-4.3.0
- yellowstone-grpc-geyser-4.2.2
- yellowstone-grpc-proto-4.1.1

### Fixes

- geyser: fix `lamports` filter ([#498](https://github.com/rpcpool/yellowstone-grpc/pull/498))

### Features

- example: add `ca_certificate` option ([#497](https://github.com/rpcpool/yellowstone-grpc/pull/497))

## 2024-12-15

- yellowstone-grpc-geyser-4.2.1

### Fixes

- geyser: fix `replay_stored_slots` ([#496](https://github.com/rpcpool/yellowstone-grpc/pull/496))

## 2024-12-13

- yellowstone-grpc-client-simple-4.2.0
- yellowstone-grpc-client-4.1.0
- yellowstone-grpc-geyser-4.2.0
- yellowstone-grpc-proto-4.1.0

### Fixes

- nodejs: fix connector for custom port ([#488](https://github.com/rpcpool/yellowstone-grpc/pull/488))
- nodejs: fix connector for host/hostname ([#491](https://github.com/rpcpool/yellowstone-grpc/pull/491))

### Features

- proto: add tonic feature ([#474](https://github.com/rpcpool/yellowstone-grpc/pull/474))
- proto: add `from_slot` ([#477](https://github.com/rpcpool/yellowstone-grpc/pull/477))
- proto: add field `created_at` to update message ([#479](https://github.com/rpcpool/yellowstone-grpc/pull/479))
- nodejs: add parse err function ([#483](https://github.com/rpcpool/yellowstone-grpc/pull/483))
- geyser: add gRPC server options to config ([#493](https://github.com/rpcpool/yellowstone-grpc/pull/493))

## 2024-12-01

- yellowstone-grpc-client-simple-4.1.0
- yellowstone-grpc-geyser-4.1.0

### Features

- nodejs: add parse tx function ([#471](https://github.com/rpcpool/yellowstone-grpc/pull/471))
- geyser: use default compression as gzip and zstd ([#475](https://github.com/rpcpool/yellowstone-grpc/pull/475))
- example: add connection options to Rust client ([#478](https://github.com/rpcpool/yellowstone-grpc/pull/478))
- geyser: add worker_threads and affinity ([#481](https://github.com/rpcpool/yellowstone-grpc/pull/481))

## 2024-11-28

- yellowstone-grpc-geyser-4.0.1

### Fixes

- geyser: raise default filter name length limit ([#473](https://github.com/rpcpool/yellowstone-grpc/pull/473))

## 2024-11-21

- yellowstone-grpc-client-simple-4.0.0
- yellowstone-grpc-client-4.0.0
- yellowstone-grpc-geyser-4.0.0
- yellowstone-grpc-proto-4.0.0

### Features

- solana: upgrade to v2.1.1 ([#468](https://github.com/rpcpool/yellowstone-grpc/pull/468))

## 2024-11-20

- yellowstone-grpc-client-simple-3.0.0
- yellowstone-grpc-client-3.0.0
- yellowstone-grpc-geyser-3.0.0
- yellowstone-grpc-proto-3.0.0

### Fixes

- examples: fix commitment in TypeScript example ([#440](https://github.com/rpcpool/yellowstone-grpc/pull/440))
- geyser: fix missed status messages ([#444](https://github.com/rpcpool/yellowstone-grpc/pull/444))

### Features

- proto: use `gzip`/`zstd` features by default ([#436](https://github.com/rpcpool/yellowstone-grpc/pull/436))
- geyser: optimize consuming of new filters ([#439](https://github.com/rpcpool/yellowstone-grpc/pull/439))
- proto: add filter by lamports ([#369](https://github.com/rpcpool/yellowstone-grpc/pull/369))
- geyser: use Arc wrapped messages in block message ([#446](https://github.com/rpcpool/yellowstone-grpc/pull/446))
- node: remove generated grpc files ([#447](https://github.com/rpcpool/yellowstone-grpc/pull/447))
- proto: add txn_signature filter ([#445](https://github.com/rpcpool/yellowstone-grpc/pull/445))
- examples: add progress bar to client tool ([#456](https://github.com/rpcpool/yellowstone-grpc/pull/456))
- proto: add mod `plugin` with `FilterNames` cache ([#458](https://github.com/rpcpool/yellowstone-grpc/pull/458))
- proto: move enum Message from geyser crate ([#459](https://github.com/rpcpool/yellowstone-grpc/pull/459))
- proto: move `Filter` from geyser crate ([#466](https://github.com/rpcpool/yellowstone-grpc/pull/466))
- geyser: serialize from custom message istead of generated ([#467](https://github.com/rpcpool/yellowstone-grpc/pull/467))
- proto: implement encoding instead of clone to generated ([#465](https://github.com/rpcpool/yellowstone-grpc/pull/465))

### Breaking

- geyser: limit length of filter name ([#448](https://github.com/rpcpool/yellowstone-grpc/pull/448))
- proto: change error type in mod `convert_from` ([#457](https://github.com/rpcpool/yellowstone-grpc/pull/457))
- geyser: remove option `block_fail_action` ([#463](https://github.com/rpcpool/yellowstone-grpc/pull/463))

## 2024-10-04

- yellowstone-grpc-client-simple-2.0.0
- yellowstone-grpc-client-2.0.0
- yellowstone-grpc-geyser-2.0.0
- yellowstone-grpc-proto-2.0.0

### Features

- solana: relax dependencies ([#430](https://github.com/rpcpool/yellowstone-grpc/pull/430))
- tools: remove ([#431](https://github.com/rpcpool/yellowstone-grpc/pull/431))

## 2024-09-12

- yellowstone-grpc-client-1.16.2+solana.2.0.10
- yellowstone-grpc-geyser-1.16.3+solana.2.0.10
- yellowstone-grpc-proto-1.15.0+solana.2.0.10
- yellowstone-grpc-tools-1.0.0-rc.12+solana.2.0.10

### Features

- solana: update to 2.0.10 ([#427](https://github.com/rpcpool/yellowstone-grpc/pull/427))

## 2024-09-12

- yellowstone-grpc-client-1.16.2+solana.2.0.9
- yellowstone-grpc-geyser-1.16.3+solana.2.0.9
- yellowstone-grpc-proto-1.15.0+solana.2.0.9
- yellowstone-grpc-tools-1.0.0-rc.12+solana.2.0.9

### Features

- solana: update to 2.0.9 ([#425](https://github.com/rpcpool/yellowstone-grpc/pull/425))

## 2024-09-03

- yellowstone-grpc-client-1.16.2+solana.2.0.8
- yellowstone-grpc-geyser-1.16.3+solana.2.0.8
- yellowstone-grpc-proto-1.15.0+solana.2.0.8
- yellowstone-grpc-tools-1.0.0-rc.12+solana.2.0.8

### Features

- solana: update to 2.0.8 ([#419](https://github.com/rpcpool/yellowstone-grpc/pull/419))

## 2024-09-02

- yellowstone-grpc-geyser-1.16.3+solana.2.0.7

### Features

- geyser: wrap message into `Box` in snapshot channel ([#418](https://github.com/rpcpool/yellowstone-grpc/pull/418))

## 2024-08-26

- yellowstone-grpc-client-1.16.2+solana.2.0.7
- yellowstone-grpc-geyser-1.16.2+solana.2.0.7
- yellowstone-grpc-proto-1.15.0+solana.2.0.7
- yellowstone-grpc-tools-1.0.0-rc.12+solana.2.0.7

### Features

- solana: update to 2.0.7 ([#415](https://github.com/rpcpool/yellowstone-grpc/pull/415))

## 2024-08-23

- yellowstone-grpc-client-1.16.2+solana.2.0.5
- yellowstone-grpc-geyser-1.16.2+solana.2.0.5
- yellowstone-grpc-proto-1.15.0+solana.2.0.5
- yellowstone-grpc-tools-1.0.0-rc.12+solana.2.0.5

### Fixes

- geyser: fix `x-request-snapshot` handler ([#413](https://github.com/rpcpool/yellowstone-grpc/pull/413))

## 2024-08-22

- yellowstone-grpc-client-1.16.1+solana.2.0.5
- yellowstone-grpc-geyser-1.16.1+solana.2.0.5
- yellowstone-grpc-proto-1.15.0+solana.2.0.5
- yellowstone-grpc-tools-1.0.0-rc.12+solana.2.0.5

### Fixes

- example: fix tls root issue in rust example ([#404](https://github.com/rpcpool/yellowstone-grpc/pull/404))
- geyser: fix filter update loop on snapshot ([#410](https://github.com/rpcpool/yellowstone-grpc/pull/410))

### Features

- geyser: handle `x-request-snapshot` on client request ([#411](https://github.com/rpcpool/yellowstone-grpc/pull/411))

## 2024-08-09

- yellowstone-grpc-client-1.16.0+solana.2.0.5
- yellowstone-grpc-geyser-1.16.0+solana.2.0.5
- yellowstone-grpc-proto-1.15.0+solana.2.0.5
- yellowstone-grpc-tools-1.0.0-rc.12+solana.2.0.5

### Features

- solana: update to 2.0.5 ([#395](https://github.com/rpcpool/yellowstone-grpc/pull/395))

## 2024-08-07

- yellowstone-grpc-client-1.16.0+solana.2.0.4
- yellowstone-grpc-geyser-1.16.0+solana.2.0.4
- yellowstone-grpc-proto-1.15.0+solana.2.0.4
- yellowstone-grpc-tools-1.0.0-rc.12+solana.2.0.4

### Features

- solana: update to 2.0.4 ([#390](https://github.com/rpcpool/yellowstone-grpc/pull/390))
- geyser: add `zstd` support ([#391](https://github.com/rpcpool/yellowstone-grpc/pull/391))
- deps: update `hyper` to 1 ([#392](https://github.com/rpcpool/yellowstone-grpc/pull/392))

## 2024-07-12

- yellowstone-grpc-client-1.16.0+solana.2.0.2
- yellowstone-grpc-geyser-1.16.0+solana.2.0.2
- yellowstone-grpc-proto-1.15.0+solana.2.0.2
- yellowstone-grpc-tools-1.0.0-rc.12+solana.2.0.2

### Features

- solana: update to 2.0.2 ([#377](https://github.com/rpcpool/yellowstone-grpc/pull/377))

## 2024-07-12

- yellowstone-grpc-client-1.15.0+solana.1.18.18
- yellowstone-grpc-geyser-1.15.0+solana.1.18.18
- yellowstone-grpc-proto-1.14.0+solana.1.18.18
- yellowstone-grpc-tools-1.0.0-rc.11+solana.1.18.18

### Features

- solana: update to 1.18.18 ([#374](https://github.com/rpcpool/yellowstone-grpc/pull/374))

## 2024-06-26

- yellowstone-grpc-client-1.15.0+solana.1.18.17
- yellowstone-grpc-geyser-1.15.0+solana.1.18.17
- yellowstone-grpc-proto-1.14.0+solana.1.18.17
- yellowstone-grpc-tools-1.0.0-rc.11+solana.1.18.17

### Features

- solana: update to 1.18.17 ([#367](https://github.com/rpcpool/yellowstone-grpc/pull/367))

## 2024-06-12

- yellowstone-grpc-client-1.15.0+solana.1.18.16
- yellowstone-grpc-geyser-1.15.0+solana.1.18.16
- yellowstone-grpc-proto-1.14.0+solana.1.18.16
- yellowstone-grpc-tools-1.0.0-rc.11+solana.1.18.16

### Features

- solana: update to 1.18.16 ([#361](https://github.com/rpcpool/yellowstone-grpc/pull/361))

## 2024-06-07

- yellowstone-grpc-geyser-1.15.0+solana.1.18.15

### Features

- geyser: add compression option to config ([#356](https://github.com/rpcpool/yellowstone-grpc/pull/356))
- geyser: add `x-endpoint` to metric `subscriptions_total` ([#358](https://github.com/rpcpool/yellowstone-grpc/pull/358))
- geyser: check `x-token` for health service too ([#359](https://github.com/rpcpool/yellowstone-grpc/pull/359))

## 2024-06-05

- yellowstone-grpc-geyser-1.14.4+solana.1.18.15

### Features

- geyser: add metric `subscriptions_total` ([#355](https://github.com/rpcpool/yellowstone-grpc/pull/355))

## 2024-06-02

- yellowstone-grpc-client-1.15.0+solana.1.18.15
- yellowstone-grpc-geyser-1.14.3+solana.1.18.15
- yellowstone-grpc-proto-1.14.0+solana.1.18.15
- yellowstone-grpc-tools-1.0.0-rc.11+solana.1.18.15

### Fixes

- geyser: fix getLatestBlockhash unary method ([#349](https://github.com/rpcpool/yellowstone-grpc/pull/349))

### Features

- geyser: add optional x_token check in grpc server ([#345](https://github.com/rpcpool/yellowstone-grpc/pull/345))
- solana: update to 1.18.15 ([#354](https://github.com/rpcpool/yellowstone-grpc/pull/354))

## 2024-05-21

- yellowstone-grpc-client-1.15.0+solana.1.18.14
- yellowstone-grpc-geyser-1.14.2+solana.1.18.14
- yellowstone-grpc-proto-1.14.0+solana.1.18.14
- yellowstone-grpc-tools-1.0.0-rc.11+solana.1.18.14

### Features

- solana: update to 1.18.14 ([#343](https://github.com/rpcpool/yellowstone-grpc/pull/343))

## 2024-05-15

- yellowstone-grpc-client-1.15.0+solana.1.18.13
- yellowstone-grpc-geyser-1.14.2+solana.1.18.13
- yellowstone-grpc-proto-1.14.0+solana.1.18.13
- yellowstone-grpc-tools-1.0.0-rc.11+solana.1.18.13

### Features

- geyser: use runtime instaed of unconstrained ([#332](https://github.com/rpcpool/yellowstone-grpc/pull/332))
- solana: update to 1.18.13 ([#339](https://github.com/rpcpool/yellowstone-grpc/pull/339))

## 2024-04-30

- yellowstone-grpc-client-1.15.0+solana.1.18.12
- yellowstone-grpc-geyser-1.14.1+solana.1.18.12
- yellowstone-grpc-proto-1.14.0+solana.1.18.12
- yellowstone-grpc-tools-1.0.0-rc.11+solana.1.18.12

### Features

- solana: update to 1.18.12 ([#330](https://github.com/rpcpool/yellowstone-grpc/pull/330))

## 2024-04-12

- yellowstone-grpc-client-1.15.0+solana.1.18.11
- yellowstone-grpc-geyser-1.14.1+solana.1.18.11
- yellowstone-grpc-proto-1.14.0+solana.1.18.11
- yellowstone-grpc-tools-1.0.0-rc.11+solana.1.18.11

### Features

- solana: update to 1.18.11 ([#321](https://github.com/rpcpool/yellowstone-grpc/pull/321))

## 2024-04-04

- yellowstone-grpc-geyser-1.14.1+solana.1.18.9

### Features

- geyser: allow to skip fields in config for `grpc.filters` ([#319](https://github.com/rpcpool/yellowstone-grpc/pull/319))

## 2024-04-04

- yellowstone-grpc-client-1.15.0+solana.1.18.9
- yellowstone-grpc-geyser-1.14.0+solana.1.18.9
- yellowstone-grpc-proto-1.14.0+solana.1.18.9
- yellowstone-grpc-tools-1.0.0-rc.11+solana.1.18.9

### Fixes

- deps: update `h2` crate (`RUSTSEC-2024-0332`) ([#316](https://github.com/rpcpool/yellowstone-grpc/pull/316))

### Features

- client: add gRPC channel options to Node.js ([#306](https://github.com/rpcpool/yellowstone-grpc/pull/306))
- geyser: add `transactions_status` filter ([#310](https://github.com/rpcpool/yellowstone-grpc/pull/310))
- geyser: add metric `slot_status_plugin` ([#312](https://github.com/rpcpool/yellowstone-grpc/pull/312))
- geyser: wrap `geyser_loop` with `unconstrained` ([#313](https://github.com/rpcpool/yellowstone-grpc/pull/313))
- geyser: handle `/debug_clients` on prometheus endpoint ([#314](https://github.com/rpcpool/yellowstone-grpc/pull/314))
- geyser: wrap messages to `Arc` ([#315](https://github.com/rpcpool/yellowstone-grpc/pull/315))

### Breaking

- client: add `GeyserGrpcBuilder` ([#309](https://github.com/rpcpool/yellowstone-grpc/pull/309))

## 2024-03-20

- yellowstone-grpc-client-1.14.0+solana.1.18.7
- yellowstone-grpc-geyser-1.13.0+solana.1.18.7
- yellowstone-grpc-proto-1.13.0+solana.1.18.7
- yellowstone-grpc-tools-1.0.0-rc.10+solana.1.18.7

### Features

- solana: update to 1.18.7 ([#302](https://github.com/rpcpool/yellowstone-grpc/pull/302))

## 2024-03-04

- yellowstone-grpc-client-1.14.0+solana.1.18.4
- yellowstone-grpc-geyser-1.13.0+solana.1.18.4
- yellowstone-grpc-proto-1.13.0+solana.1.18.4
- yellowstone-grpc-tools-1.0.0-rc.10+solana.1.18.4

### Features

- solana: update to 1.18.4 ([#293](https://github.com/rpcpool/yellowstone-grpc/pull/293))

## 2024-03-04

- yellowstone-grpc-client-1.14.0+solana.1.17.22
- yellowstone-grpc-geyser-1.13.0+solana.1.17.22
- yellowstone-grpc-proto-1.13.0+solana.1.17.22
- yellowstone-grpc-tools-1.0.0-rc.10+solana.1.17.22

### Fixes

- deps: make cargo-deny happy about openssl, unsafe-libyaml, h2, ahash ([#278](https://github.com/rpcpool/yellowstone-grpc/pull/278))
- geyser: allow to set custom filter size in the config ([#288](https://github.com/rpcpool/yellowstone-grpc/pull/288))

### Features

- proto: add `entries_count` to block meta message ([#283](https://github.com/rpcpool/yellowstone-grpc/pull/283))
- geyser: use `Vec::binary_search` instead of `HashSet::contains` in the filters ([#284](https://github.com/rpcpool/yellowstone-grpc/pull/284))
- proto: add `starting_transaction_index` to entry message ([#289](https://github.com/rpcpool/yellowstone-grpc/pull/289))
- geyser: add `hostname` to version response ([#291](https://github.com/rpcpool/yellowstone-grpc/pull/291))
- solana: update to 1.17.22 ([#292](https://github.com/rpcpool/yellowstone-grpc/pull/292))

### Breaking

- tools: add metrics, new config for google-pubsub ([#280](https://github.com/rpcpool/yellowstone-grpc/pull/280))

## 2024-02-27

- yellowstone-grpc-client-1.13.0+solana.1.18.3
- yellowstone-grpc-geyser-1.12.0+solana.1.18.3
- yellowstone-grpc-proto-1.12.0+solana.1.18.3
- yellowstone-grpc-tools-1.0.0-rc.9+solana.1.18.3

### Features

- solana: update to 1.18.3

## 2024-02-06

- yellowstone-grpc-client-1.13.0+solana.1.17.20
- yellowstone-grpc-geyser-1.12.0+solana.1.17.20
- yellowstone-grpc-proto-1.12.0+solana.1.17.20
- yellowstone-grpc-tools-1.0.0-rc.9+solana.1.17.20

### Features

- solana: update to 1.17.20

## 2024-01-26

- yellowstone-grpc-client-1.13.0+solana.1.17.18
- yellowstone-grpc-geyser-1.12.0+solana.1.17.18
- yellowstone-grpc-proto-1.12.0+solana.1.17.18
- yellowstone-grpc-tools-1.0.0-rc.9+solana.1.17.18

### Features

- solana: update to 1.17.18

## 2024-01-26

- yellowstone-grpc-client-1.13.0+solana.1.17.17
- yellowstone-grpc-geyser-1.12.0+solana.1.17.17
- yellowstone-grpc-proto-1.12.0+solana.1.17.17
- yellowstone-grpc-tools-1.0.0-rc.9+solana.1.17.17

### Features

- solana: update to 1.17.17

## 2024-01-15

- yellowstone-grpc-client-1.13.0+solana.1.17.16
- yellowstone-grpc-geyser-1.12.0+solana.1.17.16
- yellowstone-grpc-proto-1.12.0+solana.1.17.16
- yellowstone-grpc-tools-1.0.0-rc.9+solana.1.17.16

### Features

- solana: update to 1.17.16 ([#274](https://github.com/rpcpool/yellowstone-grpc/pull/274))

## 2024-01-08

- yellowstone-grpc-client-1.13.0+solana.1.17.15
- yellowstone-grpc-geyser-1.12.0+solana.1.17.15
- yellowstone-grpc-proto-1.12.0+solana.1.17.15
- yellowstone-grpc-tools-1.0.0-rc.9+solana.1.17.15

### Features

- proto: add more convert functions ([#264](https://github.com/rpcpool/yellowstone-grpc/pull/264))
- geyser: set plugin name to `{name}-{version}` ([#270](https://github.com/rpcpool/yellowstone-grpc/pull/270))

## 2023-12-22

- yellowstone-grpc-client-1.12.0+solana.1.17.12
- yellowstone-grpc-geyser-1.11.2+solana.1.17.12
- yellowstone-grpc-proto-1.11.1+solana.1.17.12
- yellowstone-grpc-tools-1.0.0-rc.9+solana.1.17.12

### Features

- geyser: add name to tokio threads ([#267](https://github.com/rpcpool/yellowstone-grpc/pull/267))

## 2023-12-19

- yellowstone-grpc-client-1.12.0+solana.1.17.12
- yellowstone-grpc-geyser-1.11.1+solana.1.17.12
- yellowstone-grpc-proto-1.11.1+solana.1.17.12
- yellowstone-grpc-tools-1.0.0-rc.9+solana.1.17.12

### Features

- solana: update to 1.17.12 ([#266](https://github.com/rpcpool/yellowstone-grpc/pull/266))

## 2023-12-08

- yellowstone-grpc-tools-1.0.0-rc.9+solana.1.17.6

### Fixes

- tools: fix panic on Ping/Pong messages in google pubsub ([#261](https://github.com/rpcpool/yellowstone-grpc/pull/261))

## 2023-12-06

- yellowstone-grpc-tools-1.0.0-rc.8+solana.1.17.6

### Fixes

- client: include request in initial subscribe to gRPC endpoint to fix LB connection delay ([#252](https://github.com/rpcpool/yellowstone-grpc/pull/252))
- tools: remove `ordering_key` from `PubsubMessage` ([#257](https://github.com/rpcpool/yellowstone-grpc/pull/257))

## 2023-11-24

- yellowstone-grpc-geyser-1.11.1+solana.1.17.6

### Fixes

- geyser: reconstruct blocks with zero entries ([#245](https://github.com/rpcpool/yellowstone-grpc/pull/245))

## 2023-11-21

- yellowstone-grpc-client-1.12.0+solana.1.17.6
- yellowstone-grpc-geyser-1.11.0+solana.1.17.6
- yellowstone-grpc-proto-1.11.0+solana.1.17.6
- yellowstone-grpc-tools-1.0.0-rc.7+solana.1.17.6

### Fixes

- tools: fixes openssl link problem (macos+aarch64) ([#236](https://github.com/rpcpool/yellowstone-grpc/pull/236))

### Features

- use workspace for dependencies ([#240](https://github.com/rpcpool/yellowstone-grpc/pull/240))
- solana: update to 1.17.6 ([#244](https://github.com/rpcpool/yellowstone-grpc/pull/244))

## 2023-11-14

- yellowstone-grpc-client-1.12.0+solana.1.17.5
- yellowstone-grpc-geyser-1.11.0+solana.1.17.5
- yellowstone-grpc-proto-1.11.0+solana.1.17.5
- yellowstone-grpc-tools-1.0.0-rc.6+solana.1.17.5

### Features

- solana: update to 1.17.5 ([#235](https://github.com/rpcpool/yellowstone-grpc/pull/235))

## 2023-11-13

- yellowstone-grpc-client-1.12.0+solana.1.17.4
- yellowstone-grpc-geyser-1.11.0+solana.1.17.4
- yellowstone-grpc-proto-1.11.0+solana.1.17.4
- yellowstone-grpc-tools-1.0.0-rc.6+solana.1.17.4

### Features

- solana: update to 1.17.4 ([#234](https://github.com/rpcpool/yellowstone-grpc/pull/234))

## 2023-11-01

- @triton-one/yellowstone-grpc:0.3.0
- yellowstone-grpc-client-1.12.0+solana.1.17.1
- yellowstone-grpc-geyser-1.11.0+solana.1.17.1
- yellowstone-grpc-proto-1.11.0+solana.1.17.1
- yellowstone-grpc-tools-1.0.0-rc.6+solana.1.17.1

### Fixes

- geyser: trigger end of startup when parent slot 0 seen in `update_slot_status` notification because `notify_end_of_startup` is not triggered when cluster started from genesis ([#207](https://github.com/rpcpool/yellowstone-grpc/pull/207))
- tools: correctly handle SIGINT in kafka ([#219](https://github.com/rpcpool/yellowstone-grpc/pull/219))
- geyser: use Ordering::Relaxed instead of SeqCst ([#221](https://github.com/rpcpool/yellowstone-grpc/pull/221))
- proto: add optional field `ping` to `SubscribeRequest` ([#227](https://github.com/rpcpool/yellowstone-grpc/pull/227))
- geyser: remove startup_status (allow reload plugin) ([#230](https://github.com/rpcpool/yellowstone-grpc/pull/230))

### Features

- proto: add optional field `filter_by_commitment` to Slots filter ([#223](https://github.com/rpcpool/yellowstone-grpc/pull/223))

## 2023-10-19

- yellowstone-grpc-tools-1.0.0-rc.5+solana.1.17.1

### Features

- tools: add Google Pub/Sub ([#211](https://github.com/rpcpool/yellowstone-grpc/pull/211))

### Breaking

- kafka: rename to tools ([#203](https://github.com/rpcpool/yellowstone-grpc/pull/203))

## 2023-10-12

- yellowstone-grpc-geyser-1.10.0+solana.1.16.16

### Features

- geyser: support snapshot data ([#182](https://github.com/rpcpool/yellowstone-grpc/pull/182))

## 2023-10-10

- yellowstone-grpc-client-1.11.1+solana.1.16.16
- yellowstone-grpc-geyser-1.9.1+solana.1.16.16
- yellowstone-grpc-kafka-1.0.0-rc.3+solana.1.16.16
- yellowstone-grpc-proto-1.10.0+solana.1.16.16

### Fixes

- geyser: use `entry_count` from `ReplicaBlockInfoV3` ([#186](https://github.com/rpcpool/yellowstone-grpc/pull/186))

### Features

- client: add `GeyserGrpcClient::subscribe_once2` ([#195](https://github.com/rpcpool/yellowstone-grpc/pull/195))

## 2023-10-09

- yellowstone-grpc-kafka-1.0.0-rc.3+solana.1.16.15

### Features

- kafka: add metrics (stats, sent, recv) ([#196](https://github.com/rpcpool/yellowstone-grpc/pull/196))
- kafka: support YAML config ([#197](https://github.com/rpcpool/yellowstone-grpc/pull/197))
- kafka: support prometheus address in config ([#198](https://github.com/rpcpool/yellowstone-grpc/pull/198))

## 2023-10-06

- yellowstone-grpc-kafka-1.0.0-rc.2+solana.1.16.15

### Fixes

- kafka: fix message size for gRPC client ([#195](https://github.com/rpcpool/yellowstone-grpc/pull/195))

## 2023-10-05

- yellowstone-grpc-client-1.11.0+solana.1.16.15
- yellowstone-grpc-geyser-1.9.0+solana.1.16.15
- yellowstone-grpc-kafka-1.0.0-rc.1+solana.1.16.15
- yellowstone-grpc-proto-1.10.0+solana.1.16.15

### Features

- kafka: support strings for queue size ([#191](https://github.com/rpcpool/yellowstone-grpc/pull/191))
- solana: update to 1.16.15 ([#193](https://github.com/rpcpool/yellowstone-grpc/pull/193))

## 2023-10-03

- yellowstone-grpc-client-1.11.0+solana.1.16.14
- yellowstone-grpc-geyser-1.9.0+solana.1.16.14
- yellowstone-grpc-proto-1.10.0+solana.1.16.14

### Features

- proto: add mod `convert_to`, `convert_from` ([#190](https://github.com/rpcpool/yellowstone-grpc/pull/190))
- client: add tx pretty print to rust ([#189](https://github.com/rpcpool/yellowstone-grpc/pull/189))
- geyser: update deps, tokio=1.32.0 ([#191](https://github.com/rpcpool/yellowstone-grpc/pull/191))

## 2023-10-02

- yellowstone-grpc-client-1.10.0+solana.1.16.14
- yellowstone-grpc-geyser-1.8.0+solana.1.16.14
- yellowstone-grpc-kafka-1.0.0-rc.0+solana.1.16.14
- yellowstone-grpc-proto-1.9.0+solana.1.16.14

### Features

- geyser: add optional TLS to gRPC server config ([#183](https://github.com/rpcpool/yellowstone-grpc/pull/183))
- client: add timeout options to rust ([#187](https://github.com/rpcpool/yellowstone-grpc/pull/187))
- geyser: update solana =1.16.14 ([#188](https://github.com/rpcpool/yellowstone-grpc/pull/188))

### Fixes

- geyser: add `fs` feature to `tokio` dependencies in the plugin ([#184](https://github.com/rpcpool/yellowstone-grpc/pull/184))

## 2023-08-28

- yellowstone-grpc-kafka-1.0.0-rc.0+solana.1.16.1

### Features

- kafka: init ([#170](https://github.com/rpcpool/yellowstone-grpc/pull/170))

## 2023-08-21

- yellowstone-grpc-geyser-1.7.1+solana.1.16.1

### Features

- geyser: add package name to version info ([#173](https://github.com/rpcpool/yellowstone-grpc/pull/173))

### Fixes

- geyser: fix overflow for small slot number ([#171](https://github.com/rpcpool/yellowstone-grpc/pull/171))
- geyser: use Notify instead of AtomicBool in send loop ([#176](https://github.com/rpcpool/yellowstone-grpc/pull/176))
- geyser: update block reconstruction code ([#177](https://github.com/rpcpool/yellowstone-grpc/pull/177))

## 2023-08-10

- @triton-one/yellowstone-grpc:0.2.1
- yellowstone-grpc-client-1.9.0+solana.1.16.1
- yellowstone-grpc-geyser-1.7.0+solana.1.16.1
- yellowstone-grpc-proto-1.9.0+solana.1.16.1

### Features

- geyser: include entries to block message ([#169](https://github.com/rpcpool/yellowstone-grpc/pull/169))

## 2023-07-26

- yellowstone-grpc-geyser-1.6.1+solana.1.16.1

### Fixes

- geyser: fix config example ([#168](https://github.com/rpcpool/yellowstone-grpc/pull/168))

## 2023-07-22

- yellowstone-grpc-geyser-1.6.0+solana.1.16.1

### Features

- geyser: add panic config option on failed block reconstruction ([#165](https://github.com/rpcpool/yellowstone-grpc/pull/165))
- geyser: allow to disable unary methods ([#166](https://github.com/rpcpool/yellowstone-grpc/pull/166))

## 2023-07-20

- @triton-one/yellowstone-grpc:0.2.0
- yellowstone-grpc-client-1.8.0+solana.1.16.1
- yellowstone-grpc-geyser-1.5.0+solana.1.16.1
- yellowstone-grpc-proto-1.8.0+solana.1.16.1

### Features

- geyser: add `Entry` message ([#163](https://github.com/rpcpool/yellowstone-grpc/pull/163))

## 2023-07-18

- yellowstone-grpc-geyser-1.4.0+solana.1.16.1

### Features

- geyser: reduce the amount of locks ([#161](https://github.com/rpcpool/yellowstone-grpc/pull/161))

## 2023-07-17

- @triton-one/yellowstone-grpc:0.1.5
- yellowstone-grpc-client-1.7.0+solana.1.16.1
- yellowstone-grpc-geyser-1.3.0+solana.1.16.1
- yellowstone-grpc-proto-1.7.0+solana.1.16.1

### Features

- geyser: add `accounts` to Block message ([#160](https://github.com/rpcpool/yellowstone-grpc/pull/160))

## 2023-07-07

- @triton-one/yellowstone-grpc:0.1.4
- yellowstone-grpc-client-1.6.0+solana.1.16.1
- yellowstone-grpc-geyser-1.2.0+solana.1.16.1
- yellowstone-grpc-proto-1.6.0+solana.1.16.1

### Features

- geyser: add `account_include` to Blocks filter ([#155](https://github.com/rpcpool/yellowstone-grpc/pull/155))

## 2023-06-29

- @triton-one/yellowstone-grpc:0.1.3
- yellowstone-grpc-client-1.5.0+solana.1.16.1
- yellowstone-grpc-geyser-1.1.0+solana.1.16.1
- yellowstone-grpc-proto-1.5.0+solana.1.16.1

### Features

- geyser: support TokenAccountState in accounts filter ([#154](https://github.com/rpcpool/yellowstone-grpc/pull/154))

## 2023-06-29

- @triton-one/yellowstone-grpc:0.1.2
- yellowstone-grpc-client-1.4.0+solana.1.16.1
- yellowstone-grpc-geyser-1.0.0+solana.1.16.1
- yellowstone-grpc-proto-1.4.0+solana.1.16.1

### Features

- geyser: support data_slice for accounts ([#150](https://github.com/rpcpool/yellowstone-grpc/pull/150))
- client: add TypeScript client ([#142](https://github.com/rpcpool/yellowstone-grpc/pull/142))

### Fixes

- client: set max message size for decode ([#151](https://github.com/rpcpool/yellowstone-grpc/pull/151))
- geyser: remove duplicated account updates for confirmed/finalized ([#152](https://github.com/rpcpool/yellowstone-grpc/pull/152))

## 2023-06-16

- yellowstone-grpc-client-1.3.0+solana.1.16.1
- yellowstone-grpc-geyser-0.8.2+solana.1.16.1
- yellowstone-grpc-proto-1.3.0+solana.1.16.1

### Features

- geyser: update solana =1.16.1 ([#146](https://github.com/rpcpool/yellowstone-grpc/pull/146))

## 2023-06-15

- yellowstone-grpc-client-1.3.0+solana.1.14.18
- yellowstone-grpc-client-1.3.0+solana.1.15.2
- yellowstone-grpc-geyser-0.8.2+solana.1.14.18
- yellowstone-grpc-geyser-0.8.2+solana.1.15.2
- yellowstone-grpc-proto-1.3.0+solana.1.14.18
- yellowstone-grpc-proto-1.3.0+solana.1.15.2

### Features

- geyser: Update `tonic`, `0.8.2` => `0.9.2` ([#145](https://github.com/rpcpool/yellowstone-grpc/pull/145))
- geyser: Add methods `health_check` and `health_watch` ([#145](https://github.com/rpcpool/yellowstone-grpc/pull/145))
- geyser: Add prometheus metric `message_queue_size` ([#145](https://github.com/rpcpool/yellowstone-grpc/pull/145))
- geyser: Send task per connection ([#145](https://github.com/rpcpool/yellowstone-grpc/pull/145))
- geyser: Send processed immediately without `Slot` message ([#145](https://github.com/rpcpool/yellowstone-grpc/pull/145))
