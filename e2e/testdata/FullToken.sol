// SPDX-License-Identifier: MIT
pragma solidity ^0.6.12;

// Full TRC-20 used by the e2e suite's cli.Token scenario. The checked-in
// fixture internal/tvm/testdata/Token.sol intentionally implements only
// balanceOf/totalSupply/transfer, which tronlib's cli.Token cannot open
// (it eagerly reads decimals()). This contract implements the complete
// ERC-20 surface Token expects: name/symbol/decimals/totalSupply/
// balanceOf/allowance/transfer/approve/transferFrom plus Transfer and
// Approval events. Constructor takes no arguments so the bytecode is
// deployable as-is; the deployer receives the whole supply.
//
// Compiled with solc 0.6.12 (optimizer on) into fulltoken.hex/fulltoken.abi.json:
//   solc --optimize --bin --abi FullToken.sol
contract FullToken {
    string public name = "E2EToken";
    string public symbol = "E2E";
    uint8 public decimals = 6;
    uint256 public totalSupply = 1000000000000; // 1,000,000 tokens at 6 decimals

    mapping(address => uint256) public balanceOf;
    mapping(address => mapping(address => uint256)) public allowance;

    event Transfer(address indexed from, address indexed to, uint256 value);
    event Approval(address indexed owner, address indexed spender, uint256 value);

    constructor() public {
        balanceOf[msg.sender] = totalSupply;
        emit Transfer(address(0), msg.sender, totalSupply);
    }

    function transfer(address to, uint256 value) public returns (bool) {
        require(balanceOf[msg.sender] >= value, "insufficient balance");
        balanceOf[msg.sender] -= value;
        balanceOf[to] += value;
        emit Transfer(msg.sender, to, value);
        return true;
    }

    function approve(address spender, uint256 value) public returns (bool) {
        allowance[msg.sender][spender] = value;
        emit Approval(msg.sender, spender, value);
        return true;
    }

    function transferFrom(address from, address to, uint256 value) public returns (bool) {
        require(balanceOf[from] >= value, "insufficient balance");
        require(allowance[from][msg.sender] >= value, "insufficient allowance");
        balanceOf[from] -= value;
        balanceOf[to] += value;
        allowance[from][msg.sender] -= value;
        emit Transfer(from, to, value);
        return true;
    }
}
