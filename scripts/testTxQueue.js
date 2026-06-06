// We use standard global fetch since Node 18+ has it.

const API_URL = "http://127.0.0.1:8000";

async function main() {
  console.log("=== EVM TRANSACTION QUEUE TEST ===");
  console.log("Checking api health...");

  try {
    const healthResp = await fetch(`${API_URL}/health`);
    const health = await healthResp.json();
    console.log("API status:", health.status);
  } catch (err) {
    console.error("Error: Make sure the API server is running (npm run dev) before running this script.");
    process.exit(1);
  }

  const testRecipient = "0xf39Fd6e51aad88F6F4ce6aB8827279cffFb92266"; // Hardhat / Anvil account 0
  console.log(`Sending 5 transactions concurrently to ${testRecipient}...`);

  const requests = Array.from({ length: 5 }, (_, i) => {
    return fetch(`${API_URL}/relay-tx`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        to: testRecipient,
        data: "0x", // empty data
        value: (1000n + BigInt(i)).toString() // varying value slightly
      })
    }).then(async (res) => {
      const body = await res.json();
      console.log(`Tx ${i + 1} enqueue response:`, body);
      return body;
    });
  });

  await Promise.all(requests);
  console.log("\nAll transactions enqueued. Check the [worker] logs to observe the sequential execution and nonce assignment.");
}

main().catch((err) => {
  console.error(err);
});
