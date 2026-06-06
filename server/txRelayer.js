/**
 * Transaction Relayer — server-side EVM transaction relay service.
 * Handles dynamic gas pricing (EIP-1559), transaction broadcasting,
 * error classification, and automatic repricing (gas bumping) for stuck transactions.
 */

import { ethers } from "ethers";
import { getNextNonce, setLocalNonce } from "./nonceManager.js";
import { getDb } from "./db.js";

// Active watch loops
let watcherIntervalId = null;

/**
 * Send an EVM transaction with EIP-1559 dynamic gas estimation.
 * @param {ethers.Wallet} wallet The server-side signer wallet
 * @param {ethers.TransactionRequest} txRequest The transaction details
 * @returns {Promise<string>} The transaction hash
 */
export async function sendEVMTransaction(wallet, txRequest) {
  const provider = wallet.provider;
  const fromAddress = wallet.address;

  // 1. Fetch dynamic gas prices
  let feeData;
  try {
    feeData = await provider.getFeeData();
  } catch (err) {
    throw new Error(`Failed to fetch gas fees from RPC: ${err.message}`);
  }

  // Set EIP-1559 gas fees with a 25% safety buffer on baseFee
  const maxPriorityFeePerGas = feeData.maxPriorityFeePerGas ?? ethers.parseUnits("1.5", "gwei");
  // maxFeePerGas = (baseFee * 1.25) + maxPriorityFeePerGas
  // ethers v6 getFeeData gives pre-calculated values, but we can apply a buffer
  const maxFeePerGas = feeData.maxFeePerGas 
    ? (feeData.maxFeePerGas * 125n) / 100n 
    : maxPriorityFeePerGas * 2n;

  // 2. Fetch sequential nonce
  const nonce = await getNextNonce(fromAddress, provider);

  // 3. Construct raw transaction
  const finalTxRequest = {
    ...txRequest,
    nonce,
    maxPriorityFeePerGas,
    maxFeePerGas,
    type: 2, // EIP-1559 transaction type
  };

  // Estimate gas limit if not specified
  if (!finalTxRequest.gasLimit) {
    try {
      finalTxRequest.gasLimit = await provider.estimateGas(finalTxRequest);
    } catch (err) {
      // Classification: Fatal error (contract execution reverted)
      // We free the nonce since the transaction didn't go to the mempool
      await setLocalNonce(fromAddress, nonce);
      throw new Error(`Gas estimation failed (likely execution revert): ${err.message}`);
    }
  }

  console.info(`[TxRelayer] Sending tx with nonce ${nonce}, maxFee: ${ethers.formatUnits(maxFeePerGas, "gwei")} Gwei, priorityFee: ${ethers.formatUnits(maxPriorityFeePerGas, "gwei")} Gwei`);

  // 4. Sign and broadcast transaction
  let response;
  try {
    response = await wallet.sendTransaction(finalTxRequest);
  } catch (err) {
    // If the transaction failed to broadcast, clean up local nonce state
    await setLocalNonce(fromAddress, nonce);
    
    // Classify error type
    if (err.message.includes("nonce too low") || err.message.includes("replacement transaction underpriced")) {
      throw new Error(`Transient blockchain state error: ${err.message}`);
    }
    throw new Error(`Fatal broadcast error: ${err.message}`);
  }

  // 5. Persist transaction record to MongoDB for tracking/repricing
  const db = await getDb();
  if (db) {
    await db.collection("evm_transactions").updateOne(
      { transaction_hash: response.hash },
      {
        $set: {
          transaction_hash: response.hash,
          from: fromAddress.toLowerCase(),
          to: txRequest.to.toLowerCase(),
          data: txRequest.data || "0x",
          value: txRequest.value ? txRequest.value.toString() : "0",
          nonce,
          maxFeePerGas: maxFeePerGas.toString(),
          maxPriorityFeePerGas: maxPriorityFeePerGas.toString(),
          gasLimit: finalTxRequest.gasLimit.toString(),
          status: "PENDING",
          attempts: 1,
          created_at: new Date(),
          updated_at: new Date()
        }
      },
      { upsert: true }
    );
  }

  return response.hash;
}

/**
 * Active Watcher: scans for stuck transactions and bumps gas if necessary.
 * @param {ethers.Wallet} wallet The signer wallet to send repriced transactions
 */
export function startTransactionWatcher(wallet) {
  if (watcherIntervalId) return;

  const provider = wallet.provider;
  const checkIntervalMs = 15000; // Check every 15 seconds

  console.info("[TxRelayer] Transaction Watcher started");

  watcherIntervalId = setInterval(async () => {
    try {
      const db = await getDb();
      if (!db) return;

      // Find pending transactions older than 30 seconds
      const threshold = new Date(Date.now() - 30000);
      const pendingTxs = await db.collection("evm_transactions")
        .find({ status: "PENDING", created_at: { $lt: threshold } })
        .toArray();

      for (const tx of pendingTxs) {
        console.info(`[TxWatcher] Verifying pending transaction ${tx.transaction_hash} (nonce: ${tx.nonce})...`);

        // Check if mined on-chain
        const receipt = await provider.getTransactionReceipt(tx.transaction_hash);
        if (receipt) {
          const status = receipt.status === 1 ? "MINED" : "REVERTED";
          await db.collection("evm_transactions").updateOne(
            { transaction_hash: tx.transaction_hash },
            { $set: { status, updated_at: new Date() } }
          );
          console.info(`[TxWatcher] Tx ${tx.transaction_hash} is confirmed on-chain (status: ${status})`);
          continue;
        }

        // If not mined, check if the network fees have spiked and we need to reprice
        console.warn(`[TxWatcher] Tx ${tx.transaction_hash} is stuck. Preparing repricing...`);

        // Bump gas by 15% (must be at least 10% to be accepted by the node as a replacement)
        const oldMaxFee = BigInt(tx.maxFeePerGas);
        const oldPriorityFee = BigInt(tx.maxPriorityFeePerGas);
        
        const newMaxFee = (oldMaxFee * 115n) / 100n;
        const newPriorityFee = (oldPriorityFee * 115n) / 100n;

        const bumpedTxRequest = {
          to: tx.to,
          data: tx.data,
          value: BigInt(tx.value),
          nonce: tx.nonce,
          maxFeePerGas: newMaxFee,
          maxPriorityFeePerGas: newPriorityFee,
          gasLimit: BigInt(tx.gasLimit),
          type: 2,
        };

        try {
          const response = await wallet.sendTransaction(bumpedTxRequest);
          console.info(`[TxWatcher] Stuck tx ${tx.transaction_hash} replaced successfully by ${response.hash} (Gas bumped by 15%)`);

          // Update DB with the new tx hash and status
          await db.collection("evm_transactions").updateOne(
            { transaction_hash: tx.transaction_hash },
            {
              $set: {
                transaction_hash: response.hash,
                maxFeePerGas: newMaxFee.toString(),
                maxPriorityFeePerGas: newPriorityFee.toString(),
                attempts: tx.attempts + 1,
                updated_at: new Date()
              }
            }
          );
        } catch (err) {
          console.error(`[TxWatcher] Failed to reprice transaction ${tx.transaction_hash}: ${err.message}`);
          
          // If the network tells us the transaction was actually already mined or nonce is used
          if (err.message.includes("nonce too low")) {
            // Check if it's already mined or something else, set to processed for safety
            await db.collection("evm_transactions").updateOne(
              { transaction_hash: tx.transaction_hash },
              { $set: { status: "CHECK_REQUIRED", error: err.message, updated_at: new Date() } }
            );
          }
        }
      }
    } catch (err) {
      console.error(`[TxWatcher] Watcher error: ${err.message}`);
    }
  }, checkIntervalMs);
}

/**
 * Stop the transaction watcher loop.
 */
export function stopTransactionWatcher() {
  if (watcherIntervalId) {
    clearInterval(watcherIntervalId);
    watcherIntervalId = null;
    console.info("[TxRelayer] Transaction Watcher stopped");
  }
}
