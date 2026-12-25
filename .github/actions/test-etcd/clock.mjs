// Keeps the Store clock of one test namespace: key <namespace>\0c, 8-byte big-endian milliseconds.
const [endpoint, namespace] = process.argv.slice(2);
const key = Buffer.from(`${namespace}\0c`).toString('base64');

async function tick() {
  const value = Buffer.alloc(8);
  value.writeBigInt64BE(BigInt(Date.now()));
  const response = await fetch(`${endpoint}/v3/kv/put`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ key, value: value.toString('base64') }),
  });
  if (!response.ok) throw new Error(`clock put failed: ${response.status}`);
}

await tick();
console.log('READY');
for (;;) {
  await new Promise((resolve) => setTimeout(resolve, 50));
  await tick();
}
