// SPDX-License-Identifier: MIT
pragma solidity 0.5.12;
pragma experimental ABIEncoderV2;

// A small shielded TRC-20 pool for the e2e suite. It has the interface, events
// and signing hashes of TRON's shielded TRC-20 contract and uses the same four
// precompiles, so wallets cannot tell the difference. It is written for tests:
// do not hold value in it.
//
// Compiled with solc 0.5.12 into shieldedpool.hex:
//   solc --optimize --bin ShieldedPool.sol

interface TRC20 {
    function transfer(address to, uint256 value) external returns (bool);
    function transferFrom(address from, address to, uint256 value) external returns (bool);
}

contract ShieldedPool {
    address constant VERIFY_MINT = address(0x1000001);
    address constant VERIFY_TRANSFER = address(0x1000002);
    address constant VERIFY_BURN = address(0x1000003);
    address constant MERKLE_HASH = address(0x1000004);

    uint256 public scalingFactor;
    uint256 public leafCount;
    bytes32 public latestRoot;
    mapping(bytes32 => bytes32) public nullifiers;
    mapping(bytes32 => bytes32) public roots;
    mapping(bytes32 => bytes32) public noteCommitment;

    TRC20 token;
    bytes32[33] frontier;
    bytes32[33] empty; // roots of empty subtrees; empty[0] is the empty leaf
    // Roots of complete subtrees by level and index; level 0 holds the leaves.
    mapping(uint256 => mapping(uint256 => bytes32)) nodes;

    event MintNewLeaf(uint256 position, bytes32 cm, bytes32 cv, bytes32 epk, bytes32[21] c);
    event TransferNewLeaf(uint256 position, bytes32 cm, bytes32 cv, bytes32 epk, bytes32[21] c);
    event BurnNewLeaf(uint256 position, bytes32 cm, bytes32 cv, bytes32 epk, bytes32[21] c);
    event TokenMint(address from, uint256 value);
    event TokenBurn(address to, uint256 value, bytes32[3] ciphertext);
    event NoteSpent(bytes32 nf);

    constructor(address trc20, uint256 scalingFactorExponent) public {
        require(scalingFactorExponent < 77, "scaling factor");
        scalingFactor = 10 ** scalingFactorExponent;
        token = TRC20(trc20);
        empty[0] = bytes32(uint256(1) << 248); // the field element 1, little-endian
        for (uint256 level = 0; level < 32; level++) {
            empty[level + 1] = hash(level, empty[level], empty[level]);
        }
    }

    function mint(uint256 rawValue, bytes32[9] calldata output, bytes32[2] calldata bindingSignature, bytes32[21] calldata c) external {
        uint64 value = noteValue(rawValue);
        require(token.transferFrom(msg.sender, address(this), rawValue), "transferFrom");
        bytes32 signHash = sha256(abi.encodePacked(address(this), value, output, c));
        bytes memory result = verify(VERIFY_MINT,
            abi.encodePacked(output, bindingSignature, uint256(value), signHash, frontier, leafCount));
        uint256 position = leafCount;
        addLeaf(output[0]);
        insert(result, 1);
        emit MintNewLeaf(position, output[0], output[1], output[2], c);
        emit TokenMint(msg.sender, rawValue);
    }

    function transfer(bytes32[10][] calldata input, bytes32[2][] calldata spendAuthoritySignature, bytes32[9][] calldata output, bytes32[2] calldata bindingSignature, bytes32[21][] calldata c) external {
        require(input.length == 1 || input.length == 2, "inputs");
        require(output.length == 1 || output.length == 2, "outputs");
        require(input.length == spendAuthoritySignature.length && output.length == c.length, "lengths");
        bytes memory packed = abi.encodePacked(address(this));
        for (uint256 i = 0; i < input.length; i++) packed = abi.encodePacked(packed, input[i]);
        for (uint256 i = 0; i < output.length; i++) packed = abi.encodePacked(packed, output[i]);
        for (uint256 i = 0; i < c.length; i++) packed = abi.encodePacked(packed, c[i]);
        bytes memory result = verify(VERIFY_TRANSFER,
            transferInput(input, spendAuthoritySignature, output, bindingSignature, sha256(packed), 0));
        uint256 position = leafCount;
        for (uint256 i = 0; i < input.length; i++) spend(input[i][0], input[i][1]);
        for (uint256 i = 0; i < output.length; i++) addLeaf(output[i][0]);
        insert(result, output.length);
        for (uint256 i = 0; i < output.length; i++) {
            emit TransferNewLeaf(position + i, output[i][0], output[i][1], output[i][2], c[i]);
        }
    }

    // burn(bytes32[10],bytes32[2],uint256,bytes32[2],address,bytes32[3],bytes32[9][],bytes32[21][])
    // arrives here. Wallets send the address with TRON's 0x41 prefix, which the
    // decoder of the standard compiler rejects, unlike that of TRON's compiler.
    function() external {
        require(msg.sig == 0xcc105875, "function");
        bytes memory data = msg.data;
        bytes4 selector = this.burnTo.selector;
        for (uint256 i = 0; i < 4; i++) data[i] = selector[i];
        data[4 + 15 * 32 + 11] = 0;
        (bool ok, bytes memory result) = address(this).delegatecall(data);
        if (!ok) {
            assembly { revert(add(result, 32), mload(result)) }
        }
    }

    function burnTo(bytes32[10] calldata input, bytes32[2] calldata spendAuthoritySignature, uint256 rawValue, bytes32[2] calldata bindingSignature, address payTo, bytes32[3] calldata burnCipher, bytes32[9][] calldata output, bytes32[21][] calldata c) external {
        uint64 value = noteValue(rawValue);
        require(output.length <= 1 && output.length == c.length, "outputs");
        if (output.length == 0) {
            bytes32 signHash = sha256(abi.encodePacked(address(this), input, payTo, value));
            verify(VERIFY_BURN, abi.encodePacked(input, spendAuthoritySignature, uint256(value), bindingSignature, signHash));
            spend(input[0], input[1]);
        } else {
            bytes32 signHash = sha256(abi.encodePacked(address(this), input, output[0], c[0], payTo, value));
            spendWithChange(input, spendAuthoritySignature, value, bindingSignature, output, signHash);
            emit BurnNewLeaf(leafCount - 1, output[0][0], output[0][1], output[0][2], c[0]);
        }
        require(token.transfer(payTo, rawValue), "transfer");
        emit TokenBurn(payTo, rawValue, burnCipher);
    }

    // spendWithChange spends one note of a burn and adds its change.
    function spendWithChange(bytes32[10] memory input, bytes32[2] memory signature, uint256 value, bytes32[2] memory bindingSignature, bytes32[9][] memory output, bytes32 signHash) private {
        bytes32[10][] memory inputs = new bytes32[10][](1);
        bytes32[2][] memory signatures = new bytes32[2][](1);
        inputs[0] = input;
        signatures[0] = signature;
        bytes memory result = verify(VERIFY_TRANSFER,
            transferInput(inputs, signatures, output, bindingSignature, signHash, value));
        spend(input[0], input[1]);
        addLeaf(output[0][0]);
        insert(result, 1);
    }

    // transferInput lays out the input of the transfer precompile: a head of 41
    // words, then the three arrays.
    function transferInput(bytes32[10][] memory input, bytes32[2][] memory signatures, bytes32[9][] memory output, bytes32[2] memory bindingSignature, bytes32 signHash, uint256 value) private view returns (bytes memory data) {
        uint256 first = 41 * 32;
        uint256 second = first + 32 + input.length * 320;
        data = abi.encodePacked(first, second, second + 32 + signatures.length * 64,
            bindingSignature, signHash, value, frontier, leafCount);
        data = abi.encodePacked(data, input.length);
        for (uint256 i = 0; i < input.length; i++) data = abi.encodePacked(data, input[i]);
        data = abi.encodePacked(data, signatures.length);
        for (uint256 i = 0; i < signatures.length; i++) data = abi.encodePacked(data, signatures[i]);
        data = abi.encodePacked(data, output.length);
        for (uint256 i = 0; i < output.length; i++) data = abi.encodePacked(data, output[i]);
    }

    function verify(address precompile, bytes memory data) private view returns (bytes memory result) {
        bool ok;
        (ok, result) = precompile.staticcall(data);
        require(ok && result.length >= 32 && word(result, 0) == bytes32(uint256(1)), "proof or signature");
    }

    function spend(bytes32 nf, bytes32 anchor) private {
        require(nullifiers[nf] == 0, "already spent");
        require(roots[anchor] != 0, "unknown anchor");
        nullifiers[nf] = nf;
        emit NoteSpent(nf);
    }

    function addLeaf(bytes32 cm) private {
        require(noteCommitment[cm] == 0, "duplicate commitment");
        noteCommitment[cm] = cm;
        nodes[0][leafCount] = cm;
        leafCount++;
    }

    // insert stores what the precompile computed for the last count leaves. For
    // each leaf that is a level, followed by the roots of the subtrees up to that
    // level which the leaf completed. The last word is the new root.
    function insert(bytes memory result, uint256 count) private {
        uint256 at = 1;
        for (uint256 leaf = leafCount - count; leaf < leafCount; leaf++) {
            uint256 top = uint256(word(result, at++));
            for (uint256 level = 1; level <= top; level++) {
                nodes[level][leaf >> level] = word(result, at++);
            }
            frontier[top] = nodes[top][leaf >> top];
        }
        latestRoot = word(result, at);
        roots[latestRoot] = latestRoot;
    }

    // getPath returns the root and the siblings of a leaf, from the root down.
    function getPath(uint256 position) external view returns (bytes32, bytes32[32] memory path) {
        require(position < leafCount, "position");
        for (uint256 level = 0; level < 32; level++) {
            path[31 - level] = node(level, (position >> level) ^ 1);
        }
        return (latestRoot, path);
    }

    function node(uint256 level, uint256 index) private view returns (bytes32) {
        if (index << level >= leafCount) return empty[level];
        if ((index + 1) << level <= leafCount) return nodes[level][index];
        return hash(level - 1, node(level - 1, 2 * index), node(level - 1, 2 * index + 1));
    }

    function hash(uint256 level, bytes32 left, bytes32 right) private view returns (bytes32) {
        (bool ok, bytes memory result) = MERKLE_HASH.staticcall(abi.encodePacked(level, left, right));
        require(ok && result.length == 32, "hash");
        return word(result, 0);
    }

    function word(bytes memory data, uint256 index) private pure returns (bytes32 w) {
        assembly { w := mload(add(add(data, 32), mul(index, 32))) }
    }

    function noteValue(uint256 rawValue) private view returns (uint64) {
        uint256 value = rawValue / scalingFactor;
        require(rawValue > 0 && rawValue % scalingFactor == 0 && value < 2 ** 63 - 1, "value");
        return uint64(value);
    }
}
