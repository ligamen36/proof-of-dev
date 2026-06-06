/**
 * Nonce Manager — double-tracking nonce manager with memory locks.
 * Tracks local transaction nonces to prevent collisions and gaps.
 */

import { getDb } from "./db.js";

// In-memory locks to prevent race conditions within the same Node.js process
const _locks = new Map();

/**
 * Acquire a lock for a specific address.
 * @param {string} address
 * @returns {Promise<void>}
 */
async function acquireLock(address) {
  while (_locks.get(address)) {
    await new Promise((resolve) => setImmediate(resolve));
  }
  _locks.set(address, true);
}

/**
 * Release the lock for a specific address.
 * @param {string} address
 */
function releaseLock(address) {
  _locks.delete(address);
}

/**
 * Get the next nonce for an address, persisting it to MongoDB if available.
 * @param {string} address
 * @param {import('ethers').Provider} provider
 * @returns {Promise<number>}
 */
export async function getNextNonce(address, provider) {
  const normalizedAddr = address.toLowerCase();
  await acquireLock(normalizedAddr);

  try {
    const db = await getDb();
    let localNonce = null;

    if (db) {
      const doc = await db.collection("nonce_tracker").findOne({ address: normalizedAddr });
      if (doc) {
        localNonce = doc.next_nonce;
      }
    }

    // Fetch the pending transaction count on-chain (including mempool)
    const onChainPendingNonce = await provider.getTransactionCount(normalizedAddr, "pending");

    let finalNonce;
    if (localNonce === null || localNonce < onChainPendingNonce) {
      // Local tracking is empty or lagging behind, sync with blockchain
      finalNonce = onChainPendingNonce;
    } else {
      finalNonce = localNonce;
    }

    // Increment and persist the next nonce locally
    if (db) {
      await db.collection("nonce_tracker").updateOne(
        { address: normalizedAddr },
        { $set: { next_nonce: finalNonce + 1, updated_at: new Date() } },
        { upsert: true }
      );
    }

    console.info(`[NonceManager] Assigned nonce ${finalNonce} to ${normalizedAddr} (on-chain pending: ${onChainPendingNonce})`);
    return finalNonce;
  } finally {
    releaseLock(normalizedAddr);
  }
}

/**
 * Manually update the local nonce to a specific value (e.g. after a failure or re-sync).
 * @param {string} address
 * @param {number} nonce
 */
export async function setLocalNonce(address, nonce) {
  const normalizedAddr = address.toLowerCase();
  await acquireLock(normalizedAddr);

  try {
    const db = await getDb();
    if (db) {
      await db.collection("nonce_tracker").updateOne(
        { address: normalizedAddr },
        { $set: { next_nonce: nonce, updated_at: new Date() } },
        { upsert: true }
      );
      console.info(`[NonceManager] Reset local nonce for ${normalizedAddr} to ${nonce}`);
    }
  } finally {
    releaseLock(normalizedAddr);
  }
}
