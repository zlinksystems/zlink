#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TEMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TEMP_DIR"' EXIT

PACK_DIR="$TEMP_DIR/npm"
BROWSER_DIR="$TEMP_DIR/browser-consumer"
SERVER_DIR="$TEMP_DIR/server-consumer"
GENERATED_BROWSER="$TEMP_DIR/framework-json-schema-browser.mjs"
GENERATED_SERVER="$TEMP_DIR/framework-json-schema-server.cjs"
ETCD_PROTO_SOURCE="$(realpath "$ROOT_DIR/../../runtime/protocol/etcd/v3.6.16")"
mkdir -p "$PACK_DIR" "$BROWSER_DIR" "$SERVER_DIR"
# Packet contracts of test/contract/fixtures/framework-json-schema-fixture.ts, sorted.
EXPECTED_PACKETS='ClassPacket,FixturePacket,RequiredPresence'

packages=(
  framework
  nestjs
  stream-connector
  framework-codec-protobuf
  framework-codec-msgpack
  framework-locations-redis
  framework-locations-etcd
  stream-wire
)

expected=(
  '@zlink-systems/framework'
  '@zlink-systems/nestjs'
  '@zlink-systems/stream-connector'
  '@zlink-systems/framework-codec-protobuf'
  '@zlink-systems/framework-codec-msgpack'
  '@zlink-systems/framework-locations-redis'
  '@zlink-systems/framework-locations-etcd'
  '@zlink-systems/stream-wire'
)

cd "$ROOT_DIR"
BINDING_SPEC="$(node -p "require('./package.json').dependencies['@zlink-systems/zlink']")"
if [[ "$BINDING_SPEC" == file:* ]]; then
  BINDING_TGZ="$(realpath "$ROOT_DIR/${BINDING_SPEC#file:}")"
elif [[ "$BINDING_SPEC" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
  npm pack --silent "@zlink-systems/zlink@$BINDING_SPEC" \
    --pack-destination "$TEMP_DIR" >/dev/null
  BINDING_TGZ="$TEMP_DIR/zlink-systems-zlink-$BINDING_SPEC.tgz"
else
  echo "Node binding dependency must be an exact registry version or local package file" >&2
  exit 1
fi
HTTP_CLIENT_SPEC="$(node -p "require('./package.json').dependencies['@zlink-systems/http-client']")"
if [[ "$HTTP_CLIENT_SPEC" != file:* ]]; then
  echo "Node HTTP client dependency must use the central local-package file pin" >&2
  exit 1
fi
HTTP_CLIENT_TGZ="$(realpath "$ROOT_DIR/${HTTP_CLIENT_SPEC#file:}")"
npm run build
for package_dir in "${packages[@]}"; do
  npm pack --silent "./packages/$package_dir" --pack-destination "$PACK_DIR" >/dev/null
done

node "$ROOT_DIR/scripts/generate-framework-json-schemas.mjs" \
  --project "$ROOT_DIR/test/contract/fixtures/framework-json-schema-fixture.tsconfig.json" \
  --out "$GENERATED_SERVER" \
  --browser-out "$GENERATED_BROWSER" >/dev/null

ETCD_PROTO_SOURCE="$ETCD_PROTO_SOURCE" node - "$PACK_DIR" "${expected[@]}" <<'NODE'
const fs = require('node:fs');
const path = require('node:path');
const { execFileSync } = require('node:child_process');
const [packDir, ...expected] = process.argv.slice(2);
function sourceFiles(root, relative = '') {
  return fs.readdirSync(path.join(root, relative), { withFileTypes: true }).flatMap((entry) => {
    const name = path.posix.join(relative, entry.name);
    return entry.isDirectory() ? sourceFiles(root, name) : [name];
  });
}
const names = [];
for (const file of fs.readdirSync(packDir)) {
  const archive = path.join(packDir, file);
  const manifest = JSON.parse(execFileSync('tar', ['-xOf', archive, 'package/package.json'], { encoding: 'utf8' }));
  if (manifest.private === true) throw new Error(`${manifest.name} is still private`);
  names.push(manifest.name);
  if (manifest.name === '@zlink-systems/stream-connector') {
    if (manifest.exports['./browser'] !== undefined) throw new Error('connector tarball still exports ./browser');
    if (manifest.exports['.'].require !== undefined) throw new Error('connector tarball still exports CommonJS runtime');
    const listing = execFileSync('tar', ['-tzf', archive], { encoding: 'utf8' });
    if (/Node(Socket|Duplex|WebSocket|Zlink)|WebSocketHandshake|WebSocketFrameCodec/.test(listing)) {
      throw new Error('connector tarball contains removed Node runtime');
    }
  }
  if (manifest.name === '@zlink-systems/framework-locations-etcd') {
    const bin = manifest.bin?.['zlink-location-etcd-admin'];
    if (typeof bin !== 'string' || bin.replace(/^\.\//, '') !== 'dist/admin.js') {
      throw new Error('etcd tarball does not expose zlink-location-etcd-admin from dist/admin.js');
    }
    const listing = new Set(execFileSync('tar', ['-tzf', archive], { encoding: 'utf8' }).split('\n'));
    const required = [
      'package/LICENSE',
      'package/dist/index.js',
      'package/dist/index.d.ts',
      'package/dist/options.d.ts',
      'package/dist/location-store.d.ts',
      'package/dist/admin.js',
      ...sourceFiles(process.env.ETCD_PROTO_SOURCE).map((file) => `package/dist/proto/v3.6.16/${file}`)
    ];
    const missing = required.filter((file) => !listing.has(file));
    if (missing.length > 0) throw new Error(`etcd tarball is missing:\n${missing.join('\n')}`);
  }
}
if (JSON.stringify(names.sort()) !== JSON.stringify([...expected].sort())) {
  throw new Error(`artifact manifest mismatch\nactual=${names.join(',')}\nexpected=${expected.join(',')}`);
}
NODE

cd "$BROWSER_DIR"
npm init -y >/dev/null
npm install --ignore-scripts \
  "$PACK_DIR"/zlink-systems-stream-wire-*.tgz \
  "$PACK_DIR"/zlink-systems-stream-connector-*.tgz \
  "$PACK_DIR"/zlink-systems-framework-codec-protobuf-*.tgz \
  "$PACK_DIR"/zlink-systems-framework-codec-msgpack-*.tgz >/dev/null

cat > index.ts <<'TS'
import {
  zlinkStreamConnectorFactory,
  ZlinkStreamDispatchMode,
  type ZlinkStreamMessage,
  type ZlinkStreamSendCall
} from '@zlink-systems/stream-connector';
// @ts-expect-error the connector keeps wire headers internal.
import type { ZlinkStreamHeader } from '@zlink-systems/stream-connector';
import { zlinkStreamMessagePackCodec } from '@zlink-systems/framework-codec-msgpack';
import { createZlinkStreamProtobufCodec } from '@zlink-systems/framework-codec-protobuf';

const connector = zlinkStreamConnectorFactory.create({
  endpoint: 'wss://browser.example.test/stream',
  codec: zlinkStreamMessagePackCodec,
  dispatchMode: ZlinkStreamDispatchMode.Immediate
});
void connector;
void createZlinkStreamProtobufCodec;

function checkUnreliableContract(message: ZlinkStreamMessage, call: ZlinkStreamSendCall) {
  const unreliable: ZlinkStreamSendCall = call.unreliable(0);
  void unreliable;
  // @ts-expect-error receive channel is internal to the connector.
  void message.unreliableChannel;
  // @ts-expect-error wire channel is internal to the connector.
  void message.channel;
  // @ts-expect-error binding generation is internal to the connector.
  void message.bindingGeneration;
}
void checkUnreliableContract;
TS
cat > tsconfig.json <<'JSON'
{
  "compilerOptions": {
    "target": "ES2022",
    "lib": ["ES2022", "DOM", "DOM.Iterable"],
    "types": [],
    "module": "ESNext",
    "moduleResolution": "Bundler",
    "strict": true,
    "skipLibCheck": true,
    "noEmit": true
  },
  "include": ["index.ts"]
}
JSON
"$ROOT_DIR/node_modules/.bin/tsc" -p tsconfig.json
"$ROOT_DIR/node_modules/.bin/esbuild" index.ts --bundle --platform=browser --format=esm \
  --outfile=browser.mjs --metafile=browser-meta.json >/dev/null
cp "$GENERATED_BROWSER" generated-framework-json-schemas.mjs
EXPECTED_PACKETS="$EXPECTED_PACKETS" node - <<'NODE'
const fs = require('node:fs');
const graph = JSON.parse(fs.readFileSync('browser-meta.json', 'utf8'));
const inputs = Object.keys(graph.inputs).join('\n');
const bundle = fs.readFileSync('browser.mjs', 'utf8');
if (inputs.includes('node_modules/@zlink-systems/framework/')) {
  throw new Error('browser graph contains @zlink-systems/framework runtime');
}
for (const forbidden of ['node:net', 'node:tls', 'node:crypto', 'node:async_hooks']) {
  if (inputs.includes(forbidden) || bundle.includes(forbidden)) throw new Error(`browser graph contains ${forbidden}`);
}
if (/\b(Buffer|process|__dirname)\b/.test(bundle)) throw new Error('browser bundle contains Node ambient runtime');
import('@zlink-systems/stream-connector/browser').then(
  () => { throw new Error('removed /browser export unexpectedly resolved'); },
  (error) => {
    if (error.code !== 'ERR_PACKAGE_PATH_NOT_EXPORTED') throw error;
  }
);
import('./generated-framework-json-schemas.mjs').then((registry) => {
  const packetNames = Object.keys(registry.packetContracts).sort();
  if (packetNames.join(',') !== process.env.EXPECTED_PACKETS) {
    throw new Error('browser generated schema registry was not consumable');
  }
});
NODE

cd "$SERVER_DIR"
npm init -y >/dev/null
npm install --ignore-scripts "$BINDING_TGZ" "$HTTP_CLIENT_TGZ" "$PACK_DIR"/*.tgz >/dev/null
npm ls --all >/dev/null
cp "$GENERATED_SERVER" generated-framework-json-schemas.cjs
cat > index.cjs <<'JS'
const { zlinkFramework } = require('@zlink-systems/nestjs');
const { zlinkMessagePackCodec } = require('@zlink-systems/framework-codec-msgpack/framework');
const wire = require('@zlink-systems/stream-wire');

const options = zlinkFramework().codecs()
  .use(zlinkMessagePackCodec())
  .build();
if (options === undefined || wire.ZlinkStreamCodec.Protobuf !== 3) {
  throw new Error('CommonJS framework codec registration failed');
}
try {
  require('@zlink-systems/framework-codec-protobuf/framework');
  throw new Error('Protobuf package unexpectedly exposes a server entry point');
} catch (error) {
  if (error.code !== 'ERR_PACKAGE_PATH_NOT_EXPORTED') throw error;
}
JS
node index.cjs
EXPECTED_PACKETS="$EXPECTED_PACKETS" node - <<'NODE'
const registry = require('./generated-framework-json-schemas.cjs');
const packetNames = Object.keys(registry.packetContracts).sort();
if (packetNames.join(',') !== process.env.EXPECTED_PACKETS) {
  throw new Error('server generated schema registry was not consumable from packed packages');
}
NODE

# The etcd provider must load its packed proto files from the consumer install:
# no NODE_PATH, no workspace sources and no runtime/protocol checkout fallback.
env -u NODE_PATH node - <<'NODE'
const fs = require('node:fs');
const path = require('node:path');
const consumer = fs.realpathSync(process.cwd());
const entry = fs.realpathSync(require.resolve('@zlink-systems/framework-locations-etcd'));
const root = path.join(consumer, 'node_modules/@zlink-systems/framework-locations-etcd');
if (entry !== path.join(root, 'dist/index.js')) throw new Error(`etcd provider resolved outside the consumer: ${entry}`);
const framework = fs.realpathSync(require.resolve('@zlink-systems/framework', { paths: [root] }));
if (!framework.startsWith(path.join(consumer, 'node_modules') + path.sep)) {
  throw new Error(`etcd provider resolved @zlink-systems/framework outside the consumer: ${framework}`);
}
if (!fs.existsSync(path.join(root, 'dist/proto/v3.6.16/etcd/api/etcdserverpb/rpc.proto'))) {
  throw new Error('installed etcd provider has no packed proto files');
}
const checkoutFallback = path.resolve(root, 'dist/internal', '../../../../../../runtime/protocol/etcd/v3.6.16');
if (fs.existsSync(checkoutFallback)) throw new Error(`proto checkout fallback is reachable: ${checkoutFallback}`);
const { ZLinkEtcdLocationStore } = require('@zlink-systems/framework-locations-etcd');
const store = new ZLinkEtcdLocationStore({
  endpoints: ['http://127.0.0.1:2379'],
  namespace: 'packed-contract'
});
store.dispose().catch((error) => {
  process.exitCode = 1;
  console.error(error);
});
NODE

ADMIN_BIN="$SERVER_DIR/node_modules/.bin/zlink-location-etcd-admin"
if [[ "$(realpath "$ADMIN_BIN")" != "$(realpath "$SERVER_DIR/node_modules/@zlink-systems/framework-locations-etcd/dist/admin.js")" ]]; then
  echo "zlink-location-etcd-admin is not linked to the installed etcd provider" >&2
  exit 1
fi
if admin_stderr="$(env -u NODE_PATH "$ADMIN_BIN" --help 2>&1 >/dev/null)"; then
  admin_status=0
else
  admin_status=$?
fi
if [[ "$admin_status" -ne 1 || "$admin_stderr" != 'Invalid command or configuration' ]]; then
  echo "zlink-location-etcd-admin --help: expected exit 1 with the usage error, got exit $admin_status: $admin_stderr" >&2
  exit 1
fi

cat > contract.ts <<'TS'
import {
  ZLinkFrameworkErrorKind,
  ZLinkPacket,
  type ZLinkLocationRuntimeQuery,
  type ZLinkLocationStore,
  type ZLinkMessageFlowLogMode,
  type ZLinkSessionSendCall,
  type ZLinkSpotManager
} from '@zlink-systems/framework';
import {
  ZLinkEtcdLocationStore,
  type ZLinkEtcdLocationOptions
} from '@zlink-systems/framework-locations-etcd';

const diagnosticsLevels: readonly ZLinkMessageFlowLogMode[] = [
  'off',
  'errors',
  'normal',
  'detailed'
];
declare const locations: ZLinkLocationRuntimeQuery;
declare const send: ZLinkSessionSendCall;

// A Spot handler that waits for another Spot creation must release its owner
// turn explicitly. Compile this migration path from the packed public types so
// the clean consumer cannot fall back to workspace sources.
async function createFromSpotTurn(spots: ZLinkSpotManager) {
  return await spots
    .getOrCreate('packed-room', 'PackedRoomSpot')
    .inMesh('packed-mesh')
    .yield();
}

const etcdOptions: ZLinkEtcdLocationOptions = {
  endpoints: ['https://etcd.example.test:2379'],
  namespace: 'packed-contract',
  tls: { trustedCaPem: 'ca' },
  credentials: { user: 'zlink', password: 'secret' },
  operationTimeoutMs: 5000
};
const etcdStore: ZLinkLocationStore = new ZLinkEtcdLocationStore(etcdOptions);

void diagnosticsLevels;
void etcdStore;
void locations.findActorLocation('actor-a');
void locations.findSpotLocation('spot-a');
void send.metadata('trace', 'packed').compress(true);
void createFromSpotTurn;
void ZLinkFrameworkErrorKind.NotConfigured;
void ZLinkPacket('FixturePacket');
// @ts-expect-error generated schema registration is not a public overload.
void ZLinkPacket('FixturePacket', { payload: { type: 'string' } });
TS
cat > tsconfig.json <<'JSON'
{
  "compilerOptions": {
    "target": "ES2022",
    "module": "Node16",
    "moduleResolution": "Node16",
    "strict": true,
    "skipLibCheck": false,
    "noEmit": true
  },
  "include": ["contract.ts"]
}
JSON
"$ROOT_DIR/node_modules/.bin/tsc" -p tsconfig.json

node - "$BROWSER_DIR/node_modules/@zlink-systems/stream-wire" <<'NODE'
const path = require('node:path');
const { pathToFileURL } = require('node:url');
const root = process.argv[2];
const commonjs = require(root);
import(pathToFileURL(path.join(root, 'dist/esm/index.mjs')).href).then((esm) => {
  const header = {
    kind: 2,
    codec: commonjs.ZlinkStreamCodec.Json,
    flags: 0,
    requestSeq: 9n,
    name: 'Fixture',
    metadata: new Map([['key', 'value']]),
    correlationId: 'c-1',
    flowId: '018f0f7c-7b4d-7abc-8def-0123456789ab',
    flowOrigin: 3
  };
  const left = commonjs.encodeStreamWireHeader(header);
  const right = esm.encodeStreamWireHeader(header);
  if (Buffer.compare(Buffer.from(left), Buffer.from(right)) !== 0) {
    throw new Error('stream-wire ESM/CommonJS byte fixture mismatch');
  }
});
NODE

echo "NODE_PACKAGED_CONTRACT_PASS packages=${#expected[@]} browser=esm+generated-registry server=commonjs+generated-registry etcd=types+proto+admin-bin"
