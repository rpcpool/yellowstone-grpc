# TypeScript client example

## DISCLAIMER

This example can contains errors or be behind of the latest stable version, please use it only as an example of how your subscription can looks like. If you want well tested production ready example, please check our implementation on Rust.

<hr>

This is a sample client for Solana geyser gRPC written in TypeScript.

This can be used in the following way:

```shell
npm start -- --endpoint https://api.rpcpool.com \
  --x-token <token> \
  subscribe \
  --accounts --accounts-account SysvarC1ock11111111111111111111111111111111
```

### subscribe to account updates

```shell
npm start -- --endpoint https://api.rpcpool.com \
  --x-token "<token>" \
  subscribe \
  --accounts --accounts-account "<Pubkey>"
```

### subscribe to account updates with a compressed account set

Use the same `subscribe` command and `--accounts-account` inputs. Adding
`--accounts-compressed` sends those pubkeys as a compressed cuckoo filter instead
of an explicit account list. Account updates are still printed as `data ...`;
the example drops cuckoo false positives with the local exact account set before
printing.

```shell
npm start -- --endpoint https://api.rpcpool.com \
  --x-token "<token>" \
  subscribe \
  --accounts \
  --accounts-compressed \
  --accounts-compressed-capacity 100000 \
  --accounts-account "<Pubkey>"
```

### subscribe to slot updates

```shell
npm start -- --endpoint https://api.rpcpool.com \
  --x-token "<token>" \
  subscribe \
  --slots
```

### subscribe to slot updates (public endpoint, no token)

```shell
npm start -- --endpoint http://sg131.rpcpool.wg:10000 \
  subscribe \
  --slots
```

### subscribe with auto-reconnect

Auto-reconnect is opt-in. With `--autoreconnect`, the example subscribes through `subscribeWithReconnect()`, which reconnects after recoverable stream failures and, with the default `Replay` policy, replays from `slotsBehind` slots before the last confirmed slot it saw. Replayed banks can repeat updates you already received, so handle duplicates. Plain `subscribe()` streams never reconnect.

```shell
npm start -- --endpoint https://api.rpcpool.com \
  --x-token "<token>" \
  --autoreconnect \
  subscribe \
  --slots
```

Backoff and the replay policy can be configured from the example CLI:

```shell
npm start -- --endpoint https://api.rpcpool.com \
  --x-token "<token>" \
  --autoreconnect \
  --autoreconnect-initial-interval-ms 100 \
  --autoreconnect-multiplier 2 \
  --autoreconnect-max-retries 10 \
  --autoreconnect-policy Replay \
  --autoreconnect-slots-behind 0 \
  subscribe \
  --slots
```

The same setup in application code passes reconnect options as the fourth `Client` constructor argument and opens the stream with `subscribeWithReconnect(request)`. It sends the initial subscription when the stream opens and again after every reconnect. The stream yields `ReconnectEvent`s: `Update` wraps a `SubscribeUpdate`, and `Disconnected` lists the banks you received only in part.

```ts
import Client, { ReconnectEvent } from "@triton-one/yellowstone-grpc";

const client = new Client(
  "https://api.rpcpool.com",
  "<token>",
  { grpcMaxDecodingMessageSize: 64 * 1024 * 1024 },
  {
    backoff: {
      initialIntervalMs: 100,
      multiplier: 2,
      maxRetries: 10,
    },
    policy: "Replay",
    slotsBehind: 0,
  },
);

await client.connect();

const stream = await client.subscribeWithReconnect({
  accounts: {},
  slots: { client: { filterByCommitment: false } },
  transactions: {},
  transactionsStatus: {},
  entry: {},
  blocks: {},
  blocksMeta: {},
  blockFooter: {},
  accountsDataSlice: [],
  commitment: undefined,
  ping: undefined,
});

stream.on("data", (event: ReconnectEvent) => {
  if (event.type === "Update") {
    console.log("data", event.update);
  } else {
    console.log("disconnected", event.partialBanks, event.replayFromSlot);
  }
});
```

Reconnect options apply only to `subscribeWithReconnect()`: `subscribe()` and `subscribeDeshred()` never reconnect. See [Reconnecting subscriptions](../../yellowstone-grpc-client-nodejs/README.md#reconnecting-subscriptions) for how replay, duplicates, and partial banks work.

### subscribe to slot updates, commitment processed

```shell
npm start -- -e="https://api.rpcpool.com" \
  --x-token "<token>" \
  --commitment processed \
  subscribe \
  --slots
```

### subscribe to transaction updates

```shell
npm start -- -e="https://api.rpcpool.com" \
  --x-token "<token>" \
  subscribe \
  --transactions \
  --transactions-vote false \
  --transactions-failed false \
  --transactions-account-include "<Pubkey>"
```

### subscribe to transaction updates with a compressed account include set

Use the same `subscribe` command and `--transactions-account-include` inputs.
Adding `--transactions-compressed` sends those pubkeys as a compressed cuckoo
filter. The other transaction options keep their existing behavior. Before
printing a full transaction update, the example checks its static and loaded
account keys against the exact local set to discard cuckoo false positives.

```shell
npm start -- -e="https://api.rpcpool.com" \
  --x-token "<token>" \
  subscribe \
  --transactions \
  --transactions-compressed \
  --transactions-compressed-capacity 100000 \
  --transactions-vote false \
  --transactions-failed false \
  --transactions-account-include "<Pubkey>"
```

### subscribe to transactions by token-account owner

`all` matches owners present in any pre/post token balance. `balance-changed`
matches owners whose raw token amount changed or whose token account was created
or closed. Expansion applies to the existing include, exclude, and required
account filters.

```shell
npm start -- -e="https://api.rpcpool.com" \
  --x-token "<token>" \
  subscribe \
  --transactions \
  --transactions-token-accounts balance-changed \
  --transactions-account-include "<OwnerPubkey>"
```

The option can be combined with `--transactions-compressed`. Because compressed
filters can return false positives, applications that require exact matching
should check the returned token-balance owners before processing the update.

### subscribe to transaction status updates

```shell
npm start -- -e="https://api.rpcpool.com" \
  --x-token "<token>" \
  subscribe \
  --transactions-status \
  --transactions-status-vote false \
  --transactions-status-failed false \
  --transactions-status-account-include "<Pubkey>"
```

### subscribe to transaction status updates with a compressed account include set

Use the existing `--transactions-status-account-include` inputs with
`--transactions-status-compressed`. Transaction status updates do not contain
account keys, so cuckoo false positives cannot be removed from the status update
alone. Use a full transaction subscription when exact local matching is
required.

```shell
npm start -- -e="https://api.rpcpool.com" \
  --x-token "<token>" \
  subscribe \
  --transactions-status \
  --transactions-status-compressed \
  --transactions-status-compressed-capacity 100000 \
  --transactions-status-vote false \
  --transactions-status-failed false \
  --transactions-status-account-include "<Pubkey>"
```

### subscribe to transaction status updates by token-account owner

```shell
npm start -- -e="https://api.rpcpool.com" \
  --x-token "<token>" \
  subscribe \
  --transactions-status \
  --transactions-status-token-accounts all \
  --transactions-status-account-include "<OwnerPubkey>"
```

This option can be combined with `--transactions-status-compressed`, but status
updates do not contain account keys or token balances. Cuckoo false positives
therefore cannot be removed from a status update alone.

### subscribe to block updates with a compressed account include set

Use the same `--blocks-account-include` input as the explicit block filter.
Adding `--blocks-compressed` sends the included accounts as a compressed cuckoo
filter.

```shell
npm start -- -e="https://api.rpcpool.com" \
  --x-token "<token>" \
  subscribe \
  --blocks \
  --blocks-compressed \
  --blocks-compressed-capacity 100000 \
  --blocks-account-include "<Pubkey>"
```

### subscribe to deshred transaction updates

```shell
npm start -- -e="http://sg131.rpcpool.wg:10000" \
  subscribeDeshred \
  --deshred-parsed \
  --deshred-vote=false \
  --deshred-account-include "<Pubkey>"
```

### unary Ping

```shell
npm start -- -e="https://api.rpcpool.com" \
  --x-token "<token>" \
  ping
```

```text
response: 1
```

### unary GetLatestBlockhash

```shell
npm start -- -e="https://api.rpcpool.com" \
  --x-token "<token>" \
  get-latest-blockhash
```

```text
response: {
  slot: 5188,
  blockhash: '5N5v1HQq5EFui4yaPRBAN8cF23KWdJWhvvTnNu97JEH8',
  lastValidBlockHeight: 5175
}
```

### unary GetBlockHeight

```shell
npm start -- -e="https://api.rpcpool.com" \
  --x-token "<token>" \
  get-block-height
```

```text
response: 5188
```

### unary GetSlot

```shell
npm start -- -e="https://api.rpcpool.com" \
  --x-token "<token>" \
  get-slot
```

```text
response: 196214563
```

### unary IsBlockhashValid

```shell
npm start -- -e="https://api.rpcpool.com" \
  --x-token "<token>" \
  is-blockhash-valid --blockhash "<blockhash>"
```

```text
response: { slot: 196214563, valid: true }
```

### unary GetVersion

```shell
npm start -- -e="https://api.rpcpool.com" \
  --x-token "<token>" \
  get-version
```

```text
response: { version: "{\"version\":\"0.7.0+solana.1.15.2\",\"proto\":\"1.2.0+solana.1.15.2\",\"solana\":\"1.15.2\",\"git\":\"e03a47c-modified\",\"rustc\":\"1.68.0-nightly\",\"buildts\":\"2023-05-27T08:20:15.440278Z\"}" }
```

### unary SubscribeReplayInfo

```shell
npm start -- -e="https://api.rpcpool.com" \
  --x-token "<token>" \
  subscribe-replay-info
```

```text
response: { firstAvailable: '390356345' }
```
