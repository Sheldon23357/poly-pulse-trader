import fs from "node:fs";
import process from "node:process";
import { createPublicClient, createWalletClient, decodeEventLog, encodeFunctionData, http, zeroAddress, zeroHash } from "viem";
import { privateKeyToAccount } from "viem/accounts";
import { polygon } from "viem/chains";
import relayerPackage from "@polymarket/builder-relayer-client";
import { BuilderConfig } from "@polymarket/builder-signing-sdk";

const { RelayClient, RelayerTxType, deriveSafe } = relayerPackage;
const ROOT = new URL("../../", import.meta.url);
const CTF = "0x4D97DCd97eC945f40cF65F87097ACe5EA0476045";
const COLLATERALS = [
  "0xC011a7E12a19f7B1f670d46F03B03f3342E82DFB",
  "0x2791Bca1f2de4661ED88A30C99A7a9449Aa84174",
];
const SAFE_FACTORY = "0xaacFeEa03eb1561C4e67d661e40682Bd20E3541b";
const RELAYER_URL = process.env.POLYMARKET_RELAYER_URL || "https://relayer-v2.polymarket.com";
const RPC_URL = process.env.POLYGON_RPC_URL || "https://polygon.drpc.org";

function loadEnv() {
  const file = fs.readFileSync(new URL(".env", ROOT), "utf8");
  for (const raw of file.split(/\r?\n/)) {
    const line = raw.trim();
    if (!line || line.startsWith("#") || !line.includes("=")) continue;
    const index = line.indexOf("=");
    const key = line.slice(0, index).trim();
    let value = line.slice(index + 1).trim();
    if ((value.startsWith('"') && value.endsWith('"')) || (value.startsWith("'") && value.endsWith("'"))) {
      value = value.slice(1, -1);
    }
    if (process.env[key] === undefined) process.env[key] = value;
  }
}

async function readInput() {
  let input = "";
  for await (const chunk of process.stdin) input += chunk;
  return JSON.parse(input || "{}");
}

function result(payload) {
  process.stdout.write(`RESULT_JSON=${JSON.stringify(payload)}\n`);
}

const redeemAbi = [{
  type: "function",
  name: "redeemPositions",
  stateMutability: "nonpayable",
  inputs: [
    { name: "collateralToken", type: "address" },
    { name: "parentCollectionId", type: "bytes32" },
    { name: "conditionId", type: "bytes32" },
    { name: "indexSets", type: "uint256[]" },
  ],
  outputs: [],
}];

const balanceAbi = [{
  type: "function", name: "balanceOf", stateMutability: "view",
  inputs: [{ name: "account", type: "address" }, { name: "id", type: "uint256" }],
  outputs: [{ name: "", type: "uint256" }],
}];

const positionIdAbi = [
  {
    type: "function", name: "getCollectionId", stateMutability: "view",
    inputs: [
      { name: "parentCollectionId", type: "bytes32" },
      { name: "conditionId", type: "bytes32" },
      { name: "indexSet", type: "uint256" },
    ],
    outputs: [{ name: "", type: "bytes32" }],
  },
  {
    type: "function", name: "getPositionId", stateMutability: "view",
    inputs: [{ name: "collateralToken", type: "address" }, { name: "collectionId", type: "bytes32" }],
    outputs: [{ name: "", type: "uint256" }],
  },
];

const safeAbi = [
  {
    type: "function", name: "getOwners", stateMutability: "view", inputs: [],
    outputs: [{ name: "", type: "address[]" }],
  },
  {
    type: "function", name: "getThreshold", stateMutability: "view", inputs: [],
    outputs: [{ name: "", type: "uint256" }],
  },
  {
    type: "function", name: "nonce", stateMutability: "view", inputs: [],
    outputs: [{ name: "", type: "uint256" }],
  },
  {
    type: "function", name: "execTransaction", stateMutability: "payable",
    inputs: [
      { name: "to", type: "address" },
      { name: "value", type: "uint256" },
      { name: "data", type: "bytes" },
      { name: "operation", type: "uint8" },
      { name: "safeTxGas", type: "uint256" },
      { name: "baseGas", type: "uint256" },
      { name: "gasPrice", type: "uint256" },
      { name: "gasToken", type: "address" },
      { name: "refundReceiver", type: "address" },
      { name: "signatures", type: "bytes" },
    ],
    outputs: [{ name: "success", type: "bool" }],
  },
  {
    type: "event", name: "ExecutionSuccess", anonymous: false,
    inputs: [
      { indexed: false, name: "txHash", type: "bytes32" },
      { indexed: false, name: "payment", type: "uint256" },
    ],
  },
  {
    type: "event", name: "ExecutionFailure", anonymous: false,
    inputs: [
      { indexed: false, name: "txHash", type: "bytes32" },
      { indexed: false, name: "payment", type: "uint256" },
    ],
  },
];

const safeTxTypes = {
  SafeTx: [
    { name: "to", type: "address" },
    { name: "value", type: "uint256" },
    { name: "data", type: "bytes" },
    { name: "operation", type: "uint8" },
    { name: "safeTxGas", type: "uint256" },
    { name: "baseGas", type: "uint256" },
    { name: "gasPrice", type: "uint256" },
    { name: "gasToken", type: "address" },
    { name: "refundReceiver", type: "address" },
    { name: "nonce", type: "uint256" },
  ],
};

function redeemData(conditionId, collateral) {
  return encodeFunctionData({
    abi: redeemAbi,
    functionName: "redeemPositions",
    args: [collateral, zeroHash, conditionId, [1n, 2n]],
  });
}

async function executeDirectSafe({ account, wallet, publicClient, safe, jobs }) {
  const [owners, threshold, balance] = await Promise.all([
    publicClient.readContract({ address: safe, abi: safeAbi, functionName: "getOwners" }),
    publicClient.readContract({ address: safe, abi: safeAbi, functionName: "getThreshold" }),
    publicClient.getBalance({ address: account.address }),
  ]);
  if (threshold !== 1n || !owners.some((owner) => owner.toLowerCase() === account.address.toLowerCase())) {
    throw new Error("configured signer is not the sole owner of the Safe");
  }
  if (balance < 10_000_000_000_000_000n) throw new Error("EOA has less than 0.01 POL for gas");

  const transactions = [];
  for (const job of jobs) {
    const nonce = await publicClient.readContract({ address: safe, abi: safeAbi, functionName: "nonce" });
    const message = {
      to: CTF,
      value: 0n,
      data: redeemData(job.condition_id, job.collateral),
      operation: 0,
      safeTxGas: 0n,
      baseGas: 0n,
      gasPrice: 0n,
      gasToken: zeroAddress,
      refundReceiver: zeroAddress,
      nonce,
    };
    const signature = await account.signTypedData({
      domain: { chainId: 137, verifyingContract: safe },
      types: safeTxTypes,
      primaryType: "SafeTx",
      message,
    });
    const hash = await wallet.writeContract({
      address: safe,
      abi: safeAbi,
      functionName: "execTransaction",
      args: [
        message.to, message.value, message.data, message.operation, message.safeTxGas,
        message.baseGas, message.gasPrice, message.gasToken, message.refundReceiver, signature,
      ],
    });
    const receipt = await publicClient.waitForTransactionReceipt({ hash, confirmations: 2, timeout: 120_000 });
    let safeSuccess = false;
    for (const log of receipt.logs) {
      if (log.address.toLowerCase() !== safe.toLowerCase()) continue;
      try {
        const decoded = decodeEventLog({ abi: safeAbi, data: log.data, topics: log.topics });
        if (decoded.eventName === "ExecutionFailure") throw new Error(`Safe execution failed: ${hash}`);
        if (decoded.eventName === "ExecutionSuccess") safeSuccess = true;
      } catch (error) {
        if (error instanceof Error && error.message.startsWith("Safe execution failed")) throw error;
      }
    }
    if (!safeSuccess) throw new Error(`Safe execution result was not confirmed: ${hash}`);
    const remainingBalance = await publicClient.readContract({
      address: CTF,
      abi: balanceAbi,
      functionName: "balanceOf",
      args: [safe, BigInt(job.token_id)],
    });
    if (remainingBalance !== 0n) {
      throw new Error(`winner token balance remains after redeem: ${job.condition_id}`);
    }
    transactions.push({ condition_id: job.condition_id, tx_hash: hash });
  }
  return transactions;
}

try {
  loadEnv();
  const armed = process.env.SETTLEMENT_AUTO_REDEEM === "YES_I_UNDERSTAND"
    || process.env.DASHBOARD_AUTO_REDEEM === "YES_I_UNDERSTAND";
  if (!armed) throw new Error("automatic redemption is not armed");
  if (process.env.POLYMARKET_SIGNATURE_TYPE !== "2") {
    throw new Error("Safe redemption requires POLYMARKET_SIGNATURE_TYPE=2");
  }
  const payload = await readInput();
  const requestedJobs = Array.isArray(payload.jobs)
    ? payload.jobs
    : (Array.isArray(payload.conditions) ? payload.conditions.map((condition_id) => ({ condition_id })) : []);
  const uniqueJobs = [...new Map(requestedJobs.map((job) => [job.condition_id, job])).values()];
  if (!uniqueJobs.length || uniqueJobs.length > 20) throw new Error("jobs must contain 1-20 items");
  if (uniqueJobs.some((job) => !/^0x[0-9a-fA-F]{64}$/.test(job.condition_id))) {
    throw new Error("invalid condition id");
  }
  if (uniqueJobs.some((job) => job.token_id !== undefined && !/^\d+$/.test(String(job.token_id)))) {
    throw new Error("invalid token id");
  }

  const privateKey = process.env.POLYMARKET_PRIVATE_KEY;
  const funder = process.env.POLYMARKET_FUNDER || process.env.POLYMARKET_FUNDER_ADDRESS;
  if (!privateKey || !funder) throw new Error("wallet configuration is incomplete");
  const account = privateKeyToAccount(privateKey);
  const expectedSafe = deriveSafe(account.address, SAFE_FACTORY);
  if (expectedSafe.toLowerCase() !== funder.toLowerCase()) {
    throw new Error(`derived Safe ${expectedSafe} does not match configured funder`);
  }

  const builderKey = process.env.POLYMARKET_BUILDER_API_KEY || process.env.BUILDER_API_KEY;
  const builderSecret = process.env.POLYMARKET_BUILDER_SECRET || process.env.BUILDER_SECRET;
  const builderPassphrase = process.env.POLYMARKET_BUILDER_PASSPHRASE || process.env.BUILDER_PASS_PHRASE;
  const hasBuilderCredentials = Boolean(builderKey && builderSecret && builderPassphrase);
  const builderConfig = hasBuilderCredentials
    ? new BuilderConfig({ localBuilderCreds: { key: builderKey, secret: builderSecret, passphrase: builderPassphrase } })
    : undefined;
  const wallet = createWalletClient({ account, chain: polygon, transport: http(RPC_URL) });
  const publicClient = createPublicClient({ chain: polygon, transport: http(RPC_URL) });
  const client = new RelayClient(RELAYER_URL, 137, wallet, builderConfig, RelayerTxType.SAFE, { chain: polygon });
  const deployed = await client.getDeployed(expectedSafe);
  if (!deployed) throw new Error(`configured Safe is not deployed: ${expectedSafe}`);
  const transactions = [];
  const actionableJobs = [];
  for (const job of uniqueJobs) {
    if (job.token_id !== undefined) {
      const balance = await publicClient.readContract({
        address: CTF,
        abi: balanceAbi,
        functionName: "balanceOf",
        args: [expectedSafe, BigInt(job.token_id)],
      });
      if (balance === 0n) {
        transactions.push({ condition_id: job.condition_id, tx_hash: "", status: "no_balance" });
        continue;
      }
      let collateral = "";
      for (const indexSet of [1n, 2n]) {
        const collectionId = await publicClient.readContract({
          address: CTF,
          abi: positionIdAbi,
          functionName: "getCollectionId",
          args: [zeroHash, job.condition_id, indexSet],
        });
        for (const candidate of COLLATERALS) {
          const positionId = await publicClient.readContract({
            address: CTF,
            abi: positionIdAbi,
            functionName: "getPositionId",
            args: [candidate, collectionId],
          });
          if (positionId === BigInt(job.token_id)) collateral = candidate;
        }
      }
      if (!collateral) throw new Error(`could not derive collateral for token ${job.token_id}`);
      actionableJobs.push({ ...job, collateral });
      continue;
    }
    throw new Error("token_id is required for collateral verification");
  }
  const conditions = actionableJobs.map((job) => job.condition_id);

  if (hasBuilderCredentials && conditions.length) {
    const relayTransactions = actionableJobs.map((job) => ({
      to: CTF,
      value: "0",
      data: redeemData(job.condition_id, job.collateral),
    }));
    const response = await client.execute(relayTransactions, `auto redeem ${conditions.length} resolved conditions`);
    const confirmed = await response.wait();
    if (!confirmed?.transactionHash) throw new Error("relayer transaction failed or timed out");
    const remainingBalances = await Promise.all(actionableJobs.map((job) => publicClient.readContract({
      address: CTF,
      abi: balanceAbi,
      functionName: "balanceOf",
      args: [expectedSafe, BigInt(job.token_id)],
    })));
    if (remainingBalances.some((balance) => balance !== 0n)) {
      throw new Error("winner token balance remains after relayer redeem");
    }
    result({
      success: true,
      transport: "builder_relayer",
      safe: expectedSafe,
      conditions,
      transaction_id: response.transactionID,
      tx_hash: confirmed.transactionHash,
      transactions: [
        ...transactions,
        ...conditions.map((condition_id) => ({ condition_id, tx_hash: confirmed.transactionHash, status: "confirmed" })),
      ],
      state: confirmed.state,
    });
  } else if (conditions.length) {
    const directTransactions = await executeDirectSafe({ account, wallet, publicClient, safe: expectedSafe, jobs: actionableJobs });
    result({
      success: true,
      transport: "direct_safe",
      safe: expectedSafe,
      conditions,
      tx_hash: directTransactions.at(-1).tx_hash,
      transactions: [...transactions, ...directTransactions.map((item) => ({ ...item, status: "confirmed" }))],
      state: "CONFIRMED",
    });
  } else {
    result({
      success: true,
      transport: "chain_balance",
      safe: expectedSafe,
      conditions: [],
      tx_hash: "",
      transactions,
      state: "ALREADY_HANDLED",
    });
  }
} catch (error) {
  result({ success: false, error: error instanceof Error ? error.message : String(error) });
  process.exitCode = 1;
}
