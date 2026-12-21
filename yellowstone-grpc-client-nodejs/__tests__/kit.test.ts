import { decodeAccount, getStructDecoder, getU16Decoder } from "@solana/kit";
import type { SubscribeUpdateAccountInfo } from "../src/grpc/geyser";
import { toKitAccount } from "../src/kit";

const update: SubscribeUpdateAccountInfo = {
  pubkey: new Uint8Array(32),
  owner: Uint8Array.from([...new Uint8Array(31), 1]),
  data: Uint8Array.of(42, 0),
  lamports: "18446744073709551615",
  executable: false,
  rentEpoch: "0",
  writeVersion: "1",
};

test("decodes a streamed account with Kit without an RPC lookup", () => {
  const account = toKitAccount(update);
  expect(account.address).toBe("1".repeat(32));
  expect(account.programAddress).toBe("1".repeat(31) + "2");
  expect(account.lamports).toBe(18446744073709551615n);
  expect(account.space).toBe(2n);
  expect(account.executable).toBe(false);
  const decoder = getStructDecoder([["count", getU16Decoder()]]);
  expect(decodeAccount(account, decoder).data).toEqual({ count: 42 });
});

test("supports zero-length data and zero lamports", () => {
  const account = toKitAccount({
    ...update,
    lamports: "0",
    data: new Uint8Array(),
  });
  expect(account.lamports).toBe(0n);
  expect(account.space).toBe(0n);
});

test.each(["pubkey", "owner"])("requires an exact %s length", (field) => {
  for (const length of [31, 33]) {
    expect(() =>
      toKitAccount({ ...update, [field]: new Uint8Array(length) }),
    ).toThrow();
  }
});
