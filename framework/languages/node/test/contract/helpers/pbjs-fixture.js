const { execFileSync } = require('node:child_process');
const fs = require('node:fs');
const path = require('node:path');

const protobufCli = require.resolve('protobufjs-cli/bin/pbjs');
const probeSchema = `
  syntax = "proto3";
  package zlink.codec.generated;
  message Ping {}
  message Defaults { uint32 count = 1; string label = 2; }
  message Probe { string text = 1; uint32 number = 2; }
  message GetStatusRequest {}
  message BytesProbe { bytes data = 1; bytes extra = 2; }
  message Kept {
    repeated uint32 ids = 1;
    oneof choice { string text = 2; uint32 number = 3; }
  }
`;

/** Returns a function that generates a static module and gives its path. */
function createPbjsFixture(t) {
  const directory = fs.mkdtempSync(path.join(__dirname, '../../../node_modules/.protobufjs-pbjs-'));
  t.after(() => fs.rmSync(directory, { recursive: true, force: true }));
  const schema = path.join(directory, 'probe.proto');
  fs.writeFileSync(schema, probeSchema);
  return (filename, options = []) => {
    const output = path.join(directory, filename);
    execFileSync(process.execPath, [
      protobufCli,
      '-t',
      'static-module',
      '-w',
      'commonjs',
      ...options,
      '-o',
      output,
      schema
    ]);
    return output;
  };
}

module.exports = { createPbjsFixture };
