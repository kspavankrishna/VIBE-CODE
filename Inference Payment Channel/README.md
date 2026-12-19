# Inference Payment Channel

Paying for LLM inference one request at a time on chain costs more in gas than the request is worth. This Solidity contract lets an AI agent pay a provider per request with signed off chain vouchers against an ERC-20 escrow, so thousands of metered calls settle in one transaction and neither side has to trust the other.

**Language:** Solidity | **Lines:** 651 | **Added:** 2026-12-19

## What this solves

Agents now buy things from other machines: inference from a model host, tool calls from an MCP server, rows from a data API, GPU seconds from a compute market. The prices are tiny and the request rate is high. A single completion might cost a fraction of a cent. An on chain transfer per request is slower than the request itself and costs more than it pays. Prepaid API credits fix the gas problem by asking the agent to trust the provider with a balance. Postpaid invoices fix it by asking the provider to trust the agent. Neither works between two parties that met five seconds ago through a discovery endpoint.

A payment channel is the old answer and it still is the right one. The payer locks a deposit in a contract. For every request it hands the provider a signed message saying "you may now take N tokens in total from my deposit". The provider checks the signature, serves the request and keeps the newest message. Whenever it wants its money it submits that one message on chain. A million requests, one settlement.

The idea is simple. The contracts you find for it mostly are not safe to run with real stablecoins. The usual tutorial version breaks in production in specific ways:

- The payer signs with the wallet that holds the funds, so the agent process needs the treasury key. One prompt injection and the treasury is gone.
- Settlement closes the channel, so the provider either waits and carries credit risk or closes and forces a reopen.
- Vouchers carry a per payment amount and a nonce, so a lost or reordered voucher corrupts the accounting.
- The close pays the provider and refunds the payer in one step. A blocklisted payer makes that step revert. So does a payer contract that rejects transfers. Either way the provider's earned money is stuck.
- `transfer` is called through the standard interface, which reverts on USDT style tokens that return nothing.
- The deposit is credited at the requested amount, so a fee on transfer token leaves the contract owing more than it holds.
- Signatures are checked with a bare `ecrecover`, which accepts both malleable forms and rejects smart contract wallets.
- A provider settling a thousand channels in a batch loses the whole batch to one stale voucher.

`InferencePaymentChannel.sol` is the version that handles all of those. It has no owner, no fee, no admin key and no upgrade path. Channel funds can only ever go to the payee or back to the payer.

## Why I built it

I already had an agent wallet limiter in this repository that caps what an agent's hot key can spend on chain. That stops a runaway agent. It does not make per request payment affordable, because every payment is still a transaction. When I looked at how agent to provider payments are being wired up this year, the pattern everyone reaches for is "sign something off chain, settle later", yet the settlement contracts behind it were single use, tied to one stablecoin's authorization scheme or written as a demo.

The part I cared about most is the split between who owns the money and who signs for it. A treasury or a multisig should fund the channel. A disposable key inside the agent runtime should sign vouchers. If that key leaks, the worst case is that the one named provider collects the one channel's deposit. The key cannot redirect a cent anywhere else, cannot touch other channels and cannot touch the treasury. That is a blast radius you can reason about before you ship.

The second thing I wanted was for every way a counterparty can misbehave to have a defined, tested outcome instead of a stuck balance. Payer disappears, provider disappears, payer signs for more than it deposited, token refuses a transfer, signer is a contract that changes its mind. Each of those is a branch in the code and a line in the notes below.

## When to use it

- An agent pays an inference provider, an MCP server or a data API per request and the per request price is well below the gas cost of a transfer.
- You run an inference gateway and want to accept payment from wallets you have never seen without extending them credit.
- A treasury should fund agents without handing them a key that can move treasury funds.
- You settle many small customer balances and want one batch transaction that does not fail because one entry is bad.
- You need a neutral record of what was paid under which price sheet, without a billing database both sides have to trust.

Do not use it for two way payments, for payments routed across several hops or for tokens that rebase. It is deliberately a one direction channel between exactly two parties.

## How it works

**Opening.** The payer calls `open(payee, token, signer, amount, closeDelay, termsHash)`. The contract pulls the tokens through `_pull`, which measures its own balance before and after and credits the difference, so the `deposited` field always equals what really arrived. The channel id comes from `computeChannelId`: a hash over the chain id, the contract address, a nonce taken from `channelCount`, both parties, the token, the signer, the close delay and `termsHash`. Nothing about a channel can be changed after the fact without changing its id. The id is never reused because the nonce only goes up. `termsHash` is whatever both sides agreed to off chain, normally the hash of a price sheet. It is not stored, it is bound into the id and emitted in `ChannelOpened`, so either party can later prove what the terms were by recomputing the id. `openWithPermit` does the same after an ERC-2612 permit. The permit call sits in a `try` block because anyone can replay a pending permit from the mempool, which would make a strict version revert.

`closeDelay` must sit between `MIN_CLOSE_DELAY` (10 minutes) and `MAX_CLOSE_DELAY` (30 days). The lower bound keeps a payer from opening a channel with a window too short for the payee to react. The upper bound keeps a refund from being locked for years.

**Vouchers.** A voucher is the EIP-712 struct `Voucher(bytes32 channelId, uint128 cumulativeAmount)` under `VOUCHER_TYPEHASH`, signed by the channel's `signer`. The amount is cumulative: it is the total the payee may have taken from this channel so far, not the price of one request. That one choice removes nonces, ordering and replay as problems. A voucher for 500 after a claim of 300 pays 200. Submitting it again pays nothing and reports `Stale`. Losing ten vouchers in a row costs nothing as long as the latest one survives. `voucherDigest` returns the exact digest to sign and `domainSeparator` rebuilds itself if the chain id changes after a fork.

**Checking a signature.** `_isValidSignature` tries ECDSA first through `_tryRecover`, which accepts 65 byte and 64 byte EIP-2098 signatures, rejects high `s` values against `SECP256K1_HALF_N` and rejects any `v` other than 27 or 28. Only if that fails and the signer has code does it fall back to ERC-1271, with the return data capped at one word. Trying recovery first matters now that a plain key can carry delegated code under EIP-7702. A check that looks at code size first would stop honouring that key's ordinary signatures.

**Claiming.** `claim(channelId, cumulativeAmount, signature)` can be called by anyone. The tokens always go to the payee, so a relayer or keeper can settle on the provider's behalf. Internally `_evaluate` returns a `ClaimOutcome` instead of reverting: `Ok`, `UnknownChannel`, `Settled`, `Stale`, `BadSignature`, `Exhausted` or `TransferFailed`. `_claim` writes the new `claimed` total, attempts the transfer through `_tryTransfer` and rolls the total back if the token refuses. The single claim paths turn a failed outcome into a typed error through `_revertOnFailure`. `claimMany` takes up to `MAX_BATCH_CLAIMS` entries (256) and emits `ClaimSkipped` with the outcome for each bad one, then carries on. `claimTo` is restricted to the payee. It sends a payout to a different address.

Claims never close the channel. A provider can settle every hour and keep serving.

**When the payer signs for more than it deposited.** The claim pays what the escrow holds and records the rest as `shortfall` in the `VoucherClaimed` event. The voucher stays good: if the channel is topped up through `topUp`, the same voucher collects the difference.

**Closing.** There are two exits. The payee can call `close(channelId, cumulativeAmount, signature)` at any time. It redeems a last voucher if one is given, then calls `_settle`, which pushes the remainder to the payer. If that push fails, the close still succeeds, `RefundDeferred` is emitted and the remainder waits for `withdraw`. The payer exits with `requestClose`, which sets `closeAt` to now plus `closeDelay`. During that window the payee can still claim. After it, anyone can call `withdraw` to send the remainder to the payer. The payer can also call `withdrawTo` to send it elsewhere. `cancelClose` reverses a pending request while the window is still running. A drained channel settles immediately on `requestClose`.

**Reentrancy and tokens.** Every function that moves tokens carries the `nonReentrant` modifier. `_callToken` is a low level call that reads at most 32 bytes back, accepts an empty return from an address that has code and treats anything else but `true` as failure.

**Pre flight check.** `verifyVoucher` is a view that returns the outcome, the claimable amount, the shortfall, the channel's `closeAt` and whether the signer is a contract. A gateway should call it before serving.

## Usage

Deploy once per chain. The constructor takes no arguments.

```solidity
InferencePaymentChannel channels = new InferencePaymentChannel();
```

The payer approves the token and opens a channel that names the agent's hot key as signer:

```solidity
usdc.approve(address(channels), 50_000000);

bytes32 channelId = channels.open(
    providerAddress,
    address(usdc),
    agentSessionKey,
    50_000000,
    1 hours,
    keccak256(bytes(priceSheetJson))
);
```

The agent signs a voucher off chain after each request. With ethers v6:

```js
const domain = {
  name: "InferencePaymentChannel",
  version: "1",
  chainId,
  verifyingContract: channelsAddress,
};
const types = {
  Voucher: [
    { name: "channelId", type: "bytes32" },
    { name: "cumulativeAmount", type: "uint128" },
  ],
};

spentSoFar += priceOfThisRequest;
const signature = await agentSessionWallet.signTypedData(domain, types, {
  channelId,
  cumulativeAmount: spentSoFar,
});
```

The provider checks the voucher before it serves, with a plain `eth_call`:

```js
const [outcome, claimable, shortfall, closeAt, signerIsContract] =
  await channels.verifyVoucher(channelId, cumulativeAmount, signature);

const serve = outcome === 0n && shortfall === 0n && closeAt === 0n && !signerIsContract;
```

The provider settles when it likes, one channel or many:

```solidity
channels.claim(channelId, cumulativeAmount, signature);

InferencePaymentChannel.ClaimRequest[] memory batch = new InferencePaymentChannel.ClaimRequest[](2);
batch[0] = InferencePaymentChannel.ClaimRequest(channelA, amountA, signatureA);
batch[1] = InferencePaymentChannel.ClaimRequest(channelB, amountB, signatureB);
uint256 paidCount = channels.claimMany(batch);
```

Either side ends it:

```solidity
channels.close(channelId, finalAmount, finalSignature);

channels.requestClose(channelId);
channels.withdraw(channelId);
```

The first line is the payee closing now. The last two are the payer asking to leave, then collecting the remainder once `closeDelay` has passed.

## Notes

- **Tested, not audited.** I compiled this with solc 0.8.24 (optimizer on, Cancun target, no warnings) and ran 757 assertions against it in an EVM: the full lifecycle, every revert path, malleable and compact signatures, cross chain and cross channel replay, blocklisted payer and payee, tokens that return nothing or return false, a fee on transfer token, a token that reenters during payout and a 600 step randomized run checked against a reference model for conservation of funds. That is not a professional audit. Get one before you put serious money behind it.
- **The signer is fixed for the life of a channel.** There is no rotation function on purpose. A payer that could swap the signer could void every voucher the payee is holding. If the session key leaks, the exposure is that one payee collects that one deposit. Close the channel and open a new one.
- **Be careful with contract signers.** ERC-1271 validity is whatever the signer contract says at claim time. A payer who controls that contract can make yesterday's vouchers invalid. `verifyVoucher` returns `signerIsContract` so a provider can refuse such channels or accept only wallet implementations it knows. The usage example refuses them.
- **The payee must watch for `CloseRequested`.** Once it fires the payee has `closeDelay` seconds to submit its latest voucher. A late claim still pays as long as nobody has called `withdraw` yet, but do not rely on that.
- **A voucher above the deposit is a credit decision.** The contract will pay up to the escrow and no further. A gateway that serves on a voucher with a non zero `shortfall` is lending money.
- **Top ups stop once a close is pending.** `topUp` only works on an open channel, so a payee never sees a balance rise on a channel that is already on its way out.
- **Token caveats.** Fee on transfer tokens are credited at the amount received. A fee on the way out comes off the recipient's side. Rebasing tokens are not supported because balances are tracked internally. Native currency is not supported, use the wrapped token. Tokens sent straight to the contract address without `open` or `topUp` cannot be recovered, because there is no owner who could take them.
- **Blocklists cannot trap the other party.** A blocked payer cannot stop the payee's `close`. A blocked payee can use `claimTo`. A blocked payer can use `withdrawTo`.
- **Approximate gas.** A single `claim` used about 46k execution gas in my runs, before the base transaction cost. A six entry `claimMany` with two paying entries used about 60k.
- **Amounts are `uint128`.** That is far beyond any real token supply and it keeps the two running totals in one storage slot.
- **Channel ids depend on the chain id.** A channel opened before a chain split exists on both sides with the same id, but the EIP-712 domain differs, so a voucher signed for one side does not verify on the other.
