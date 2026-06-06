/**
 * Worker process — pulls jobs from the ZeroMQ push socket and processes them.
 *
 * Transport: ZeroMQ pull socket connecting to QUEUE_ENDPOINT.
 * The API server binds the push socket; this process connects to it.
 * Multiple worker processes can run in parallel — ZeroMQ distributes
 * jobs round-robin across all connected pull sockets.
 */

import { Pull } from "zeromq";
import { ethers } from "ethers";
import { analyzeWallet, countUniqueInteractors } from "./tasks.js";
import { QUEUE_ENDPOINT, CHAIN_RPC_URLS } from "./config.js";
import { ensureIndexes, saveJobResult } from "./db.js";
import { setEnrichmentHandler, setEVMTransactionHandler } from "./queues.js";
import { sendEVMTransaction, startTransactionWatcher } from "./txRelayer.js";

// ─── Startup ──────────────────────────────────────────────────────────────────

// Signer setup for Server-side transactions
const privateKey = process.env.ATTESTER_PRIVATE_KEY;
const isZeroKey = !privateKey || /^0x0+$/.test(privateKey) || privateKey === "0x0000000000000000000000000000000000000000000000000000000000000000";
let wallet = null;

if (privateKey && !isZeroKey) {
  try {
    const provider = new ethers.JsonRpcProvider(CHAIN_RPC_URLS[11155111]); // default to Sepolia for test relayer
    wallet = new ethers.Wallet(privateKey, provider);
    console.info(`[worker] EVM Signer loaded for address: ${wallet.address}`);
    
    // Start the stuck transaction watcher (repricer)
    startTransactionWatcher(wallet);
  } catch (err) {
    console.warn(`[worker] Failed to instantiate wallet: ${err.message}. Relayer will run in Simulation Mode.`);
    wallet = null;
  }
} else {
  console.warn("[worker] ATTESTER_PRIVATE_KEY not set or is zero key. EVM transaction relayer will operate in Simulation Mode.");
}

// Register EVM transaction queue handler
async function handleEVMTransaction(job) {
  const { to, data, value = "0" } = job;
  if (!wallet) {
    console.info(`[worker] [Simulation] Broadcasting transaction to ${to} with data: ${data}`);
    // Simulate transaction hash for testing without keys
    const mockHash = "0x" + Array.from({length: 64}, () => Math.floor(Math.random()*16).toString(16)).join("");
    console.info(`[worker] [Simulation] Transaction broadcasted. Hash: ${mockHash}`);
    return;
  }
  
  console.info(`[worker] Processing EVM transaction to ${to}`);
  await sendEVMTransaction(wallet, {
    to,
    data,
    value: BigInt(value)
  });
}

setEVMTransactionHandler(handleEVMTransaction);

// Try to ensure indexes but don't crash if MongoDB is unavailable
ensureIndexes().then(() => {
  console.info("[worker] MongoDB ready");
}).catch(() => {
  // already warned inside ensureIndexes
});

// Register the enrichment handler (non-hot-path, in-process queue)
setEnrichmentHandler(countUniqueInteractors);
console.info("[worker] Enrichment handler registered");

// ─── ZeroMQ pull socket ───────────────────────────────────────────────────────

const pull = new Pull();
pull.connect(QUEUE_ENDPOINT);
console.info(`[worker] Connected to queue on ${QUEUE_ENDPOINT}`);

// ─── Graceful shutdown ────────────────────────────────────────────────────────

function shutdown() {
  console.info("[worker] Shutting down...");
  pull.close();
  process.exit(0);
}

process.on("SIGTERM", shutdown);
process.on("SIGINT",  shutdown);

async function run() {
  console.info("[worker] Ready — waiting for jobs on ZeroMQ pull socket");

  for await (const [raw] of pull) {
    let job;
    try {
      job = JSON.parse(raw.toString());
    } catch (err) {
      console.error("[worker] Failed to parse job message:", err.message);
      continue;
    }

    const { jobId, type } = job;

    if (type === "EVM_TX") {
      console.info(`[worker] Received EVM_TX job ${jobId}: to=${job.to} value=${job.value}`);
      try {
        await handleEVMTransaction(job);
        await saveJobResult(jobId, { status: "SUCCESS" });
        console.info(`[worker] EVM_TX job ${jobId} completed`);
      } catch (err) {
        console.error(`[worker] EVM_TX job ${jobId} failed: ${err.message}`);
        await saveJobResult(jobId, { status: "FAILURE", error: err.message }).catch(() => {});
      }
    } else {
      const { walletAddress, network, includeEns } = job;
      console.info(`[worker] Received analysis job ${jobId}: address=${walletAddress} chain=${network}`);

      try {
        const result = await analyzeWallet({ walletAddress, network, includeEns });
        await saveJobResult(jobId, { status: "SUCCESS", result });
        console.info(`[worker] Analysis job ${jobId} completed`);
      } catch (err) {
        console.error(`[worker] Analysis job ${jobId} failed: ${err.message}`);
        await saveJobResult(jobId, { status: "FAILURE", error: err.message }).catch(() => {});
      }
    }
  }
}

run().catch((err) => {
  console.error("[worker] Pull loop failed:", err.message);
  process.exit(1);
});
