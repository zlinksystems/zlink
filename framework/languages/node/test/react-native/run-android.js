// Installs the release APK on the connected device, serves its connector and waits for the one
// result line the app writes to the device log.
const { spawn, execFileSync } = require('node:child_process');
const path = require('node:path');
const readline = require('node:readline');
const { stopChild } = require('../support/bounded-cleanup');

const apk = process.argv[2];
const serverScript = path.join(__dirname, '../browser/support/stream-server.js');
const application = 'com.helloworld';
const resultMark = 'ZLINK_REACT_NATIVE_RESULT ';
const deadlineMs = 120_000;

let server;
let log;

async function main() {
  await startServer();
  adb('install', '-r', apk);
  adb('logcat', '-c');
  const result = await runApplication();
  console.log(`${resultMark}${JSON.stringify(result)}`);
  const { hermes, textDecoder } = result.runtime ?? {};
  if (result.ok !== true || hermes !== true || textDecoder !== 'undefined') process.exitCode = 1;
}

function runApplication() {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(
      () => reject(new Error(`No result line within ${deadlineMs} ms.`)),
      deadlineMs
    );
    log = spawn('adb', ['logcat', '-v', 'raw', 'ReactNativeJS:V', 'AndroidRuntime:E', '*:S']);
    readline.createInterface({ input: log.stdout }).on('line', (line) => {
      console.log(`device: ${line}`);
      if (!line.startsWith(resultMark)) return;
      clearTimeout(timer);
      resolve(JSON.parse(line.slice(resultMark.length)));
    });
    adb('shell', 'am', 'start', '-n', `${application}/.MainActivity`);
  });
}

function startServer() {
  const child = spawn(process.execPath, [serverScript, '--endpoint', 'ws://127.0.0.1:18831'], {
    stdio: ['ignore', 'pipe', 'inherit']
  });
  server = child;
  return new Promise((resolve, reject) => {
    child.once('exit', (code) => reject(new Error(`Stream server exited with ${code}.`)));
    readline.createInterface({ input: child.stdout }).on('line', (line) => {
      console.log(`server: ${line}`);
      const { event, value } = JSON.parse(line);
      if (event === 'ready') resolve();
      if (event === 'replied' && value === 'restart-server') void restartServer(child);
    });
  });
}

async function restartServer(child) {
  await stopChild(child);
  await startServer();
}

function adb(...args) {
  execFileSync('adb', args, { stdio: 'inherit' });
}

main()
  .catch((error) => {
    console.error(error);
    process.exitCode = 1;
  })
  .finally(async () => {
    log?.kill();
    await stopChild(server);
  });
