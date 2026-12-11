import { createServer } from 'node:http';
import { createInterface } from 'node:readline';
import { readFile } from 'node:fs/promises';
import { join } from 'node:path';
import { chromium } from 'playwright';

const line = (event, value = '') => process.stdout.write(`${event}\t${value}\n`);
const module = await readFile(join(process.env.XLANG_RUN_DIR, 'kind6-browser-page.js'));
const http = createServer((req, res) => {
  if (req.url === '/probe.js') {
    res.writeHead(200, { 'Content-Type': 'text/javascript' });
    res.end(module);
  } else {
    res.writeHead(200, { 'Content-Type': 'text/html' });
    res.end('<script type="module" src="/probe.js"></script>');
  }
});
await new Promise((resolve, reject) => {
  http.once('error', reject);
  http.listen(0, '127.0.0.1', resolve);
});
const input = createInterface({ input: process.stdin, crlfDelay: Infinity });
try {
  const browser = await chromium.launch();
  try {
    const page = await browser.newPage();
    page.on('pageerror', error => line('ERROR', error.message));
    await page.exposeFunction('observe', line);
    await page.goto(`http://127.0.0.1:${http.address().port}`);
    await page.waitForFunction(() => typeof window.attach === 'function');
    await page.evaluate(endpoint => window.attach(endpoint), process.argv[2]);
    line('READY');
    for await (const message of input) {
      const [command, value] = message.split('\t');
      if (command === 'CLOSE') {
        await page.evaluate(() => window.disconnect());
        break;
      }
      await page.evaluate(value => window.echo(value), value);
    }
  } finally {
    await browser.close();
  }
} finally {
  input.close();
  await new Promise(resolve => http.close(resolve));
}
