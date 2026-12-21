import { getAddressDecoder, lamports, type EncodedAccount } from "@solana/kit";
import type { SubscribeUpdateAccountInfo } from "./grpc/geyser";

const addressDecoder = getAddressDecoder();

/**
 * Convert a complete account update for use with Kit's decodeAccount.
 * Do not use with accountsDataSlice: the update does not carry the full size.
 */
export function toKitAccount(info: SubscribeUpdateAccountInfo): EncodedAccount {
  // Fixed-size decoders can otherwise silently ignore trailing bytes.
  if (
    info.pubkey.length !== addressDecoder.fixedSize ||
    info.owner.length !== addressDecoder.fixedSize
  ) {
    throw new Error("Expected 32-byte account and owner addresses");
  }
  return {
    address: addressDecoder.decode(info.pubkey),
    programAddress: addressDecoder.decode(info.owner),
    executable: info.executable,
    lamports: lamports(BigInt(info.lamports)),
    data: info.data,
    space: BigInt(info.data.byteLength),
  };
}
