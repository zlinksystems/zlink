const { execFile } = require('node:child_process');
const { readFileSync } = require('node:fs');
const { join } = require('node:path');
const { promisify } = require('node:util');

const execute = promisify(execFile);
const seconds = Number(readFileSync(join(__dirname, 'container-setup-seconds'), 'utf8'));

async function setupContainer(args) {
  try {
    const result = await execute('docker', args, { timeout: seconds * 1000, killSignal: 'SIGKILL' });
    return result.stdout.trim();
  } catch (error) {
    if (error.killed) {
      throw new Error(`Container ${args[0]} did not finish within ${seconds} seconds (exit=124)`, { cause: error });
    }
    throw new Error(`Container ${args[0]} failed (exit=${error.code}): ${error.stderr || error.message}`, { cause: error });
  }
}

module.exports = { setupContainer, seconds };
