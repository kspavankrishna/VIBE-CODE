// SPDX-License-Identifier: MIT
pragma solidity ^0.8.24;

/// @notice Minimal ERC-20 read surface. Transfers go through low level calls so that
///         tokens returning nothing (USDT style) and tokens returning false both work.
interface IERC20Balance {
    function balanceOf(address account) external view returns (uint256);
}

/// @notice ERC-2612 permit, used only by openWithPermit.
interface IERC20Permit {
    function permit(
        address owner,
        address spender,
        uint256 value,
        uint256 deadline,
        uint8 v,
        bytes32 r,
        bytes32 s
    ) external;
}

/// @notice ERC-1271 surface used to validate vouchers signed by contract wallets.
interface IERC1271 {
    function isValidSignature(bytes32 hash, bytes calldata signature) external view returns (bytes4);
}

/// @title InferencePaymentChannel
/// @notice One way ERC-20 payment channels for metered AI inference and other per request APIs.
/// @dev A payer escrows a deposit for one payee and names a signer (normally the agent's hot
///      key). The signer issues EIP-712 vouchers off chain, each carrying the CUMULATIVE amount
///      owed so far. The payee redeems the newest voucher whenever it likes. Only the delta
///      against what was already paid moves, so a voucher can never be double spent and older
///      vouchers are worthless once a newer one lands. The payer exits through a timed close
///      that gives the payee a fixed window to redeem. There is no owner, no fee, no upgrade
///      path and no way for anyone except the two parties to receive channel funds.
contract InferencePaymentChannel {
    // ------------------------------------------------------------------ constants

    /// @notice Shortest dispute window a channel may be opened with.
    uint32 public constant MIN_CLOSE_DELAY = 10 minutes;
    /// @notice Longest dispute window. Caps how long a payer's refund can be held back.
    uint32 public constant MAX_CLOSE_DELAY = 30 days;
    /// @notice Upper bound on entries in one claimMany call, to keep the batch inside a block.
    uint256 public constant MAX_BATCH_CLAIMS = 256;

    bytes32 public constant VOUCHER_TYPEHASH = keccak256("Voucher(bytes32 channelId,uint128 cumulativeAmount)");

    bytes32 private constant DOMAIN_TYPEHASH =
        keccak256("EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)");
    bytes32 private constant NAME_HASH = keccak256("InferencePaymentChannel");
    bytes32 private constant VERSION_HASH = keccak256("1");

    bytes4 private constant ERC1271_MAGIC = 0x1626ba7e;
    bytes4 private constant TRANSFER_SELECTOR = 0xa9059cbb;
    bytes4 private constant TRANSFER_FROM_SELECTOR = 0x23b872dd;
    uint256 private constant SECP256K1_HALF_N = 0x7fffffffffffffffffffffffffffffff5d576e7357a4501ddfe92f46681b20a0;
    bytes32 private constant EIP2098_S_MASK = 0x7fffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff;

    uint256 private constant NOT_ENTERED = 1;
    uint256 private constant ENTERED = 2;

    // ------------------------------------------------------------------ types

    enum Status {
        None,
        Open,
        Closing,
        Settled
    }

    /// @notice Result of evaluating a voucher against a channel. Ok is the only paying outcome.
    enum ClaimOutcome {
        Ok,
        UnknownChannel,
        Settled,
        Stale,
        BadSignature,
        Exhausted,
        TransferFailed
    }

    struct Channel {
        address payer;
        uint64 closeAt;
        uint32 closeDelay;
        address payee;
        Status status;
        address token;
        address signer;
        uint128 deposited;
        uint128 claimed;
    }

    struct ClaimRequest {
        bytes32 channelId;
        uint128 cumulativeAmount;
        bytes signature;
    }

    struct PermitInput {
        uint256 value;
        uint256 deadline;
        uint8 v;
        bytes32 r;
        bytes32 s;
    }

    // ------------------------------------------------------------------ errors

    error ZeroAddress();
    error InvalidPayee();
    error TokenHasNoCode();
    error CloseDelayOutOfRange(uint32 given, uint32 min, uint32 max);
    error NothingReceived();
    error DepositOverflow();
    error TransferInFailed();
    error UnknownChannel(bytes32 channelId);
    error ChannelNotOpen(bytes32 channelId, Status status);
    error ChannelNotClosing(bytes32 channelId, Status status);
    error ChannelSettledAlready(bytes32 channelId);
    error NotPayer(bytes32 channelId);
    error NotPayee(bytes32 channelId);
    error StaleVoucher(bytes32 channelId, uint128 cumulativeAmount, uint128 alreadyClaimed);
    error BadVoucherSignature(bytes32 channelId);
    error ChannelExhausted(bytes32 channelId);
    error PayoutFailed(bytes32 channelId);
    error RefundFailed(bytes32 channelId);
    error CloseWindowActive(bytes32 channelId, uint64 closeAt);
    error CloseWindowElapsed(bytes32 channelId, uint64 closeAt);
    error BatchTooLarge(uint256 given, uint256 max);
    error Reentrancy();

    // ------------------------------------------------------------------ events

    event ChannelOpened(
        bytes32 indexed channelId,
        address indexed payer,
        address indexed payee,
        address token,
        address signer,
        uint128 deposit,
        uint32 closeDelay,
        bytes32 termsHash,
        uint256 nonce
    );
    event ChannelToppedUp(bytes32 indexed channelId, address indexed from, uint128 amount, uint128 deposited);
    event VoucherClaimed(
        bytes32 indexed channelId,
        address indexed to,
        uint128 paid,
        uint128 totalClaimed,
        uint128 voucherAmount,
        uint128 shortfall
    );
    event ClaimSkipped(bytes32 indexed channelId, ClaimOutcome outcome);
    event CloseRequested(bytes32 indexed channelId, uint64 closeAt);
    event CloseCancelled(bytes32 indexed channelId);
    event ClosedByPayee(bytes32 indexed channelId);
    event RefundDeferred(bytes32 indexed channelId, uint128 amount);
    event ChannelSettled(bytes32 indexed channelId, address indexed to, uint128 refund, uint128 totalClaimed);

    // ------------------------------------------------------------------ storage

    /// @notice Number of channels ever opened. Also the nonce mixed into the next channel id.
    uint256 public channelCount;

    mapping(bytes32 channelId => Channel) private _channels;

    uint256 private _guard = NOT_ENTERED;

    uint256 private immutable _CACHED_CHAIN_ID;
    bytes32 private immutable _CACHED_DOMAIN_SEPARATOR;

    // ------------------------------------------------------------------ modifiers

    modifier nonReentrant() {
        if (_guard == ENTERED) revert Reentrancy();
        _guard = ENTERED;
        _;
        _guard = NOT_ENTERED;
    }

    constructor() {
        _CACHED_CHAIN_ID = block.chainid;
        _CACHED_DOMAIN_SEPARATOR = _buildDomainSeparator();
    }

    // ------------------------------------------------------------------ opening and funding

    /// @notice Open a channel funded from msg.sender, who becomes the payer.
    /// @param payee Provider that redeems vouchers.
    /// @param token ERC-20 held in escrow. Rebasing tokens are not supported.
    /// @param signer Key or contract wallet whose vouchers the channel honours. Fixed for life.
    /// @param amount Tokens to pull. The channel is credited with what actually arrives.
    /// @param closeDelay Seconds the payee gets to redeem after the payer asks to close.
    /// @param termsHash Hash of the off chain price sheet both sides agreed to. Bound into the id.
    function open(
        address payee,
        address token,
        address signer,
        uint128 amount,
        uint32 closeDelay,
        bytes32 termsHash
    ) external nonReentrant returns (bytes32 channelId) {
        return _open(payee, token, signer, amount, closeDelay, termsHash);
    }

    /// @notice Same as open, with an ERC-2612 permit applied first so no prior approve is needed.
    /// @dev The permit call is allowed to fail. A third party can replay a pending permit from
    ///      the mempool, which consumes its nonce and would make a strict call revert. If the
    ///      allowance is in place by any route the pull below succeeds, otherwise it reverts.
    function openWithPermit(
        address payee,
        address token,
        address signer,
        uint128 amount,
        uint32 closeDelay,
        bytes32 termsHash,
        PermitInput calldata permit
    ) external nonReentrant returns (bytes32 channelId) {
        if (token.code.length == 0) revert TokenHasNoCode();
        try IERC20Permit(token).permit(
            msg.sender, address(this), permit.value, permit.deadline, permit.v, permit.r, permit.s
        ) {} catch {}
        return _open(payee, token, signer, amount, closeDelay, termsHash);
    }

    /// @notice Add funds to an open channel. Anyone may fund, the payer keeps the refund right.
    /// @dev Refused once a close is pending so a payer cannot be made to look solvent to a
    ///      payee while the exit clock is already running.
    function topUp(bytes32 channelId, uint128 amount) external nonReentrant {
        Channel storage c = _channels[channelId];
        if (c.status == Status.None) revert UnknownChannel(channelId);
        if (c.status != Status.Open) revert ChannelNotOpen(channelId, c.status);

        uint256 received = _pull(c.token, msg.sender, amount);
        if (received == 0) revert NothingReceived();
        uint256 total = uint256(c.deposited) + received;
        if (total > type(uint128).max) revert DepositOverflow();
        c.deposited = uint128(total);

        emit ChannelToppedUp(channelId, msg.sender, uint128(received), uint128(total));
    }

    // ------------------------------------------------------------------ claiming

    /// @notice Redeem a voucher. Callable by anyone, the money always goes to the payee.
    /// @return paid Tokens sent by this call.
    function claim(bytes32 channelId, uint128 cumulativeAmount, bytes calldata signature)
        external
        nonReentrant
        returns (uint128 paid)
    {
        ClaimOutcome outcome;
        (outcome, paid) = _claim(channelId, cumulativeAmount, signature, _channels[channelId].payee);
        _revertOnFailure(outcome, channelId, cumulativeAmount);
    }

    /// @notice Redeem a voucher to another address. Payee only.
    /// @dev Exists so a payee whose own address cannot receive the token (blocklisted, or a
    ///      contract that rejects it) is not locked out of money it has earned.
    function claimTo(bytes32 channelId, uint128 cumulativeAmount, bytes calldata signature, address to)
        external
        nonReentrant
        returns (uint128 paid)
    {
        if (to == address(0) || to == address(this)) revert ZeroAddress();
        Channel storage c = _channels[channelId];
        if (c.status == Status.None) revert UnknownChannel(channelId);
        if (msg.sender != c.payee) revert NotPayee(channelId);

        ClaimOutcome outcome;
        (outcome, paid) = _claim(channelId, cumulativeAmount, signature, to);
        _revertOnFailure(outcome, channelId, cumulativeAmount);
    }

    /// @notice Redeem many vouchers in one transaction. A bad entry is skipped, never fatal.
    /// @dev Each skipped entry emits ClaimSkipped with the reason, so one stale voucher or one
    ///      token that refuses a transfer cannot hold a provider's whole settlement run hostage.
    /// @return paidCount Number of entries that moved tokens.
    function claimMany(ClaimRequest[] calldata requests) external nonReentrant returns (uint256 paidCount) {
        uint256 length = requests.length;
        if (length > MAX_BATCH_CLAIMS) revert BatchTooLarge(length, MAX_BATCH_CLAIMS);

        for (uint256 i = 0; i < length; ++i) {
            ClaimRequest calldata r = requests[i];
            (ClaimOutcome outcome,) =
                _claim(r.channelId, r.cumulativeAmount, r.signature, _channels[r.channelId].payee);
            if (outcome == ClaimOutcome.Ok) {
                ++paidCount;
            } else {
                emit ClaimSkipped(r.channelId, outcome);
            }
        }
    }

    // ------------------------------------------------------------------ closing

    /// @notice Payee closes the channel now, optionally redeeming a last voucher first.
    /// @dev Pass a cumulativeAmount at or below what is already claimed (zero works) to close
    ///      with no voucher. The refund is pushed to the payer in the same transaction. If the
    ///      payer cannot receive it the close still succeeds and the refund waits in withdraw,
    ///      so a payer can never block the payee's final payout by refusing its own refund.
    function close(bytes32 channelId, uint128 cumulativeAmount, bytes calldata signature)
        external
        nonReentrant
        returns (uint128 paid)
    {
        Channel storage c = _channels[channelId];
        if (c.status == Status.None) revert UnknownChannel(channelId);
        if (c.status == Status.Settled) revert ChannelSettledAlready(channelId);
        if (msg.sender != c.payee) revert NotPayee(channelId);

        if (cumulativeAmount > c.claimed) {
            ClaimOutcome outcome;
            (outcome, paid) = _claim(channelId, cumulativeAmount, signature, c.payee);
            if (outcome != ClaimOutcome.Exhausted) _revertOnFailure(outcome, channelId, cumulativeAmount);
        }

        c.status = Status.Closing;
        c.closeAt = uint64(block.timestamp);
        emit ClosedByPayee(channelId);

        if (!_settle(channelId, c, c.payer)) {
            emit RefundDeferred(channelId, c.deposited - c.claimed);
        }
    }

    /// @notice Payer starts the exit clock. The refund unlocks after the channel's closeDelay.
    /// @dev A channel with nothing left to refund settles immediately.
    function requestClose(bytes32 channelId) external nonReentrant returns (uint64 closeAt) {
        Channel storage c = _channels[channelId];
        if (c.status == Status.None) revert UnknownChannel(channelId);
        if (msg.sender != c.payer) revert NotPayer(channelId);
        if (c.status != Status.Open) revert ChannelNotOpen(channelId, c.status);

        if (c.deposited == c.claimed) {
            c.status = Status.Closing;
            c.closeAt = uint64(block.timestamp);
            _settle(channelId, c, c.payer);
            return uint64(block.timestamp);
        }

        closeAt = uint64(block.timestamp) + c.closeDelay;
        c.status = Status.Closing;
        c.closeAt = closeAt;
        emit CloseRequested(channelId, closeAt);
    }

    /// @notice Payer withdraws a pending close and keeps using the channel.
    /// @dev Only while the window is still running. A channel closed by the payee has a window
    ///      that ended the moment it was closed, so it can never be reopened from here.
    function cancelClose(bytes32 channelId) external {
        Channel storage c = _channels[channelId];
        if (c.status == Status.None) revert UnknownChannel(channelId);
        if (msg.sender != c.payer) revert NotPayer(channelId);
        if (c.status != Status.Closing) revert ChannelNotClosing(channelId, c.status);
        if (block.timestamp >= c.closeAt) revert CloseWindowElapsed(channelId, c.closeAt);

        c.status = Status.Open;
        c.closeAt = 0;
        emit CloseCancelled(channelId);
    }

    /// @notice Send the unclaimed remainder to the payer once the close window has elapsed.
    /// @dev Callable by anyone, so a keeper or the payee can finish the lifecycle.
    function withdraw(bytes32 channelId) external nonReentrant returns (uint128 refund) {
        Channel storage c = _channels[channelId];
        _requireWithdrawable(channelId, c);
        refund = c.deposited - c.claimed;
        if (!_settle(channelId, c, c.payer)) revert RefundFailed(channelId);
    }

    /// @notice Payer sends the remainder to another address. For payers that cannot receive.
    function withdrawTo(bytes32 channelId, address to) external nonReentrant returns (uint128 refund) {
        if (to == address(0) || to == address(this)) revert ZeroAddress();
        Channel storage c = _channels[channelId];
        _requireWithdrawable(channelId, c);
        if (msg.sender != c.payer) revert NotPayer(channelId);
        refund = c.deposited - c.claimed;
        if (!_settle(channelId, c, to)) revert RefundFailed(channelId);
    }

    // ------------------------------------------------------------------ views

    function getChannel(bytes32 channelId) external view returns (Channel memory) {
        return _channels[channelId];
    }

    /// @notice Escrow not yet paid out. This is the most any voucher can still collect.
    function remaining(bytes32 channelId) external view returns (uint128) {
        Channel storage c = _channels[channelId];
        return c.deposited - c.claimed;
    }

    /// @notice Dry run a voucher. Meant for a gateway to eth_call before it serves a request.
    /// @return outcome Ok when claim would pay right now.
    /// @return claimable Tokens a claim would move right now.
    /// @return shortfall Amount the voucher promises beyond the escrow. Non zero means the
    ///         payer has signed for more than the channel holds: stop serving until topped up.
    /// @return closeAt Zero while open. Non zero means an exit is pending or done: redeem now.
    /// @return signerIsContract True when the signer has code, so validity rests on ERC-1271
    ///         logic the payer controls and may be able to change after the fact.
    function verifyVoucher(bytes32 channelId, uint128 cumulativeAmount, bytes calldata signature)
        external
        view
        returns (ClaimOutcome outcome, uint128 claimable, uint128 shortfall, uint64 closeAt, bool signerIsContract)
    {
        Channel storage c = _channels[channelId];
        (outcome, claimable, shortfall) = _evaluate(c, channelId, cumulativeAmount, signature);
        closeAt = c.closeAt;
        signerIsContract = c.signer.code.length != 0;
    }

    /// @notice EIP-712 digest a signer must sign for a voucher.
    function voucherDigest(bytes32 channelId, uint128 cumulativeAmount) public view returns (bytes32) {
        bytes32 structHash = keccak256(abi.encode(VOUCHER_TYPEHASH, channelId, cumulativeAmount));
        return keccak256(abi.encodePacked("\x19\x01", domainSeparator(), structHash));
    }

    /// @notice Current EIP-712 domain separator. Rebuilt if the chain id changed after a fork.
    function domainSeparator() public view returns (bytes32) {
        return block.chainid == _CACHED_CHAIN_ID ? _CACHED_DOMAIN_SEPARATOR : _buildDomainSeparator();
    }

    /// @notice Recompute a channel id from its terms. Lets either side prove what was agreed.
    function computeChannelId(
        uint256 nonce,
        address payer,
        address payee,
        address token,
        address signer,
        uint32 closeDelay,
        bytes32 termsHash
    ) public view returns (bytes32) {
        return keccak256(
            abi.encode(block.chainid, address(this), nonce, payer, payee, token, signer, closeDelay, termsHash)
        );
    }

    // ------------------------------------------------------------------ internals

    function _open(
        address payee,
        address token,
        address signer,
        uint128 amount,
        uint32 closeDelay,
        bytes32 termsHash
    ) private returns (bytes32 channelId) {
        if (payee == address(0) || signer == address(0) || token == address(0)) revert ZeroAddress();
        if (payee == address(this) || payee == msg.sender) revert InvalidPayee();
        if (token.code.length == 0) revert TokenHasNoCode();
        if (closeDelay < MIN_CLOSE_DELAY || closeDelay > MAX_CLOSE_DELAY) {
            revert CloseDelayOutOfRange(closeDelay, MIN_CLOSE_DELAY, MAX_CLOSE_DELAY);
        }

        uint256 nonce = ++channelCount;
        channelId = computeChannelId(nonce, msg.sender, payee, token, signer, closeDelay, termsHash);

        uint256 received = _pull(token, msg.sender, amount);
        if (received == 0) revert NothingReceived();
        if (received > type(uint128).max) revert DepositOverflow();

        _channels[channelId] = Channel({
            payer: msg.sender,
            closeAt: 0,
            closeDelay: closeDelay,
            payee: payee,
            status: Status.Open,
            token: token,
            signer: signer,
            deposited: uint128(received),
            claimed: 0
        });

        emit ChannelOpened(
            channelId, msg.sender, payee, token, signer, uint128(received), closeDelay, termsHash, nonce
        );
    }

    /// @dev Never reverts on a bad voucher. Returns the outcome so callers choose to revert
    ///      (single claim) or skip (batch). State is written before the transfer and rolled
    ///      back if the token refuses it, which is safe because every entry point is guarded.
    function _claim(bytes32 channelId, uint128 cumulativeAmount, bytes calldata signature, address to)
        private
        returns (ClaimOutcome outcome, uint128 paid)
    {
        Channel storage c = _channels[channelId];
        uint128 shortfall;
        (outcome, paid, shortfall) = _evaluate(c, channelId, cumulativeAmount, signature);
        if (outcome != ClaimOutcome.Ok) return (outcome, 0);

        uint128 previous = c.claimed;
        uint128 total = previous + paid;
        c.claimed = total;
        if (!_tryTransfer(c.token, to, paid)) {
            c.claimed = previous;
            return (ClaimOutcome.TransferFailed, 0);
        }

        emit VoucherClaimed(channelId, to, paid, total, cumulativeAmount, shortfall);
    }

    /// @dev Order matters. The signature is checked before the escrow cap so that Exhausted
    ///      and shortfall are only ever reported for a voucher the signer really issued.
    function _evaluate(Channel storage c, bytes32 channelId, uint128 cumulativeAmount, bytes calldata signature)
        private
        view
        returns (ClaimOutcome outcome, uint128 claimable, uint128 shortfall)
    {
        Status status = c.status;
        if (status == Status.None) return (ClaimOutcome.UnknownChannel, 0, 0);
        if (status == Status.Settled) return (ClaimOutcome.Settled, 0, 0);

        uint128 claimed = c.claimed;
        if (cumulativeAmount <= claimed) return (ClaimOutcome.Stale, 0, 0);

        if (!_isValidSignature(c.signer, voucherDigest(channelId, cumulativeAmount), signature)) {
            return (ClaimOutcome.BadSignature, 0, 0);
        }

        uint128 deposited = c.deposited;
        uint128 capped = cumulativeAmount;
        if (cumulativeAmount > deposited) {
            capped = deposited;
            shortfall = cumulativeAmount - deposited;
        }
        claimable = capped - claimed;
        outcome = claimable == 0 ? ClaimOutcome.Exhausted : ClaimOutcome.Ok;
    }

    function _revertOnFailure(ClaimOutcome outcome, bytes32 channelId, uint128 cumulativeAmount) private view {
        if (outcome == ClaimOutcome.Ok) return;
        if (outcome == ClaimOutcome.UnknownChannel) revert UnknownChannel(channelId);
        if (outcome == ClaimOutcome.Settled) revert ChannelSettledAlready(channelId);
        if (outcome == ClaimOutcome.Stale) {
            revert StaleVoucher(channelId, cumulativeAmount, _channels[channelId].claimed);
        }
        if (outcome == ClaimOutcome.BadSignature) revert BadVoucherSignature(channelId);
        if (outcome == ClaimOutcome.Exhausted) revert ChannelExhausted(channelId);
        revert PayoutFailed(channelId);
    }

    function _requireWithdrawable(bytes32 channelId, Channel storage c) private view {
        if (c.status == Status.None) revert UnknownChannel(channelId);
        if (c.status != Status.Closing) revert ChannelNotClosing(channelId, c.status);
        if (block.timestamp < c.closeAt) revert CloseWindowActive(channelId, c.closeAt);
    }

    /// @dev Marks the channel settled and pushes the remainder to `to`. On a refused transfer
    ///      the channel is put back exactly as it was and false is returned.
    function _settle(bytes32 channelId, Channel storage c, address to) private returns (bool) {
        uint128 deposited = c.deposited;
        uint128 claimed = c.claimed;
        uint128 refund = deposited - claimed;

        c.status = Status.Settled;
        c.deposited = claimed;
        if (refund != 0 && !_tryTransfer(c.token, to, refund)) {
            c.status = Status.Closing;
            c.deposited = deposited;
            return false;
        }

        emit ChannelSettled(channelId, to, refund, claimed);
        return true;
    }

    /// @dev Credits what actually arrived, so fee on transfer tokens cannot leave a channel
    ///      promising more than this contract holds for it.
    function _pull(address token, address from, uint256 amount) private returns (uint256 received) {
        uint256 balanceBefore = IERC20Balance(token).balanceOf(address(this));
        bytes memory data = abi.encodeWithSelector(TRANSFER_FROM_SELECTOR, from, address(this), amount);
        if (!_callToken(token, data)) revert TransferInFailed();
        uint256 balanceAfter = IERC20Balance(token).balanceOf(address(this));
        if (balanceAfter < balanceBefore) revert TransferInFailed();
        received = balanceAfter - balanceBefore;
    }

    function _tryTransfer(address token, address to, uint256 amount) private returns (bool) {
        return _callToken(token, abi.encodeWithSelector(TRANSFER_SELECTOR, to, amount));
    }

    /// @dev Reads at most one word of return data, so a hostile token cannot burn the caller's
    ///      gas by returning a huge buffer. Accepts an empty return from an address with code.
    function _callToken(address token, bytes memory data) private returns (bool) {
        bool success;
        uint256 returnSize;
        uint256 returnValue;
        assembly ("memory-safe") {
            mstore(0x00, 0)
            success := call(gas(), token, 0, add(data, 0x20), mload(data), 0x00, 0x20)
            returnSize := returndatasize()
            returnValue := mload(0x00)
        }
        if (!success) return false;
        if (returnSize == 0) return token.code.length != 0;
        return returnSize >= 32 && returnValue == 1;
    }

    /// @dev ECDSA first, ERC-1271 second. Trying recovery before looking at code keeps plain
    ///      keys working after they gain code through EIP-7702 delegation.
    function _isValidSignature(address signer, bytes32 digest, bytes calldata signature) private view returns (bool) {
        (address recovered, bool ok) = _tryRecover(digest, signature);
        if (ok && recovered == signer) return true;
        if (signer.code.length == 0) return false;

        bytes memory data = abi.encodeWithSelector(IERC1271.isValidSignature.selector, digest, signature);
        bool success;
        uint256 returnSize;
        bytes32 returnValue;
        assembly ("memory-safe") {
            mstore(0x00, 0)
            success := staticcall(gas(), signer, add(data, 0x20), mload(data), 0x00, 0x20)
            returnSize := returndatasize()
            returnValue := mload(0x00)
        }
        return success && returnSize >= 32 && returnValue == bytes32(ERC1271_MAGIC);
    }

    /// @dev Accepts 65 byte (r, s, v) and 64 byte EIP-2098 signatures. Rejects high s values
    ///      and any v other than 27 or 28, so each voucher has exactly one valid encoding.
    function _tryRecover(bytes32 digest, bytes calldata signature) private pure returns (address, bool) {
        bytes32 r;
        bytes32 s;
        uint8 v;
        if (signature.length == 65) {
            r = bytes32(signature[0:32]);
            s = bytes32(signature[32:64]);
            v = uint8(signature[64]);
        } else if (signature.length == 64) {
            r = bytes32(signature[0:32]);
            bytes32 vs = bytes32(signature[32:64]);
            s = vs & EIP2098_S_MASK;
            v = uint8(uint256(vs) >> 255) + 27;
        } else {
            return (address(0), false);
        }
        if (uint256(s) > SECP256K1_HALF_N) return (address(0), false);
        if (v != 27 && v != 28) return (address(0), false);

        address recovered = ecrecover(digest, v, r, s);
        return (recovered, recovered != address(0));
    }

    function _buildDomainSeparator() private view returns (bytes32) {
        return keccak256(abi.encode(DOMAIN_TYPEHASH, NAME_HASH, VERSION_HASH, block.chainid, address(this)));
    }
}
