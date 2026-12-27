#!/usr/bin/env node
import assert from 'node:assert/strict';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { readFile, realpath } from 'node:fs/promises';
import { resolve, sep } from 'node:path';
import { args, main, readJson } from './common.mjs';

const root = fileURLToPath(new URL('../../', import.meta.url));
const repoRoot = await realpath(root);
const languageRoots = {
  cpp: 'framework/languages/cpp/',
  dotnet: 'framework/languages/dotnet/',
  jvm: 'framework/languages/java/',
  node: 'framework/languages/node/',
};
const dedicatedObservations = {
  'etcd.refused-reconnect-recovery': 'Endpoint 하나만 쓰는 provider instance로 read를 계속 보내면서 그 endpoint가 60초 동안 연결을 거부하게 한다. Endpoint가 다시 연결을 받고 read를 처리할 수 있게 된 때부터 2초 안에, 그 instance로 계속 보내는 read가 성공한다.',
  'etcd.unresponsive-overlapping-reads': 'Endpoint 하나만 쓰는 provider instance로 1초마다 새 read를 보낸다. 앞의 read가 끝나기를 기다리지 않는다. 이미 맺은 연결만 닫지 않은 채 양방향 데이터를 모두 버리고 새 연결은 정상으로 처리한다. 그 연결로 마지막 데이터를 받은 때부터 16초 안에 read가 성공한다.',
  'etcd.unresponsive-serial-reads': '같은 방법으로 read를 하나씩, 앞의 read가 끝난 뒤에 이어서 보내도 옛 연결은 마지막 데이터를 받은 때부터 14초 안에 닫힌다.',
  'etcd.unresponsive-initial-connection': '같은 방법으로 1초마다 새 read를 보내면서, 연결 하나를 받아들이기만 하고 아무것도 보내지 않으며 그다음 연결부터 정상으로 처리한다. 첫 연결이 맺어진 때부터 16초 안에 read가 성공한다.',
  'etcd.unresponsive-connect-outage': '같은 방법으로 1초마다 새 read를 보내면서, 60초 동안 이미 맺은 연결의 데이터를 모두 버리고 TCP 연결 요청에도 응답하지 않는다. 옛 연결은 끝까지 되살리지 않는다. 새 연결을 받고 read를 처리할 수 있게 된 때부터 6초 안에 read가 성공한다.',
  'etcd.lost-write-response-no-replay': '쓰기 하나가 etcd에 도달한 뒤 그 응답부터 버린다. Provider가 그 연결을 닫고 새로 연결해 read가 다시 성공한 뒤에도, 프록시가 받은 그 쓰기 요청은 한 번이다.',
};
const escapeRegExp = (value) => value.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
const testDeclarationPatterns = {
  cpp: (test) => new RegExp(`TEST\\s*\\([^,]+,\\s*${escapeRegExp(test)}\\s*\\)`),
  dotnet: (test) => new RegExp(`public\\s+(?:async\\s+)?(?:Task|void)\\s+${escapeRegExp(test)}\\s*\\(`),
  jvm: (test) => new RegExp(`void\\s+${escapeRegExp(test)}\\s*\\(`),
  node: (test) => new RegExp(`test\\(\\s*(?:\\r?\\n\\s*)?['"\x60]${escapeRegExp(test)}['"\x60]`),
};
export const specDirectory = 'framework/doc/framework/common/spec/server/05-location-relocation';
export const requiredSections = [
  { name: '07-location-store-etcd.ko.md', section: '12', override: 'etcd-spec' },
  { name: '02-location-store.ko.md', section: '9', override: 'spi-spec', allowExclusions: true },
];
const decode = (hex) => {
  assert.equal(typeof hex, 'string'); assert.match(hex, /^(?:[a-f0-9]{2})*$/);
  return Buffer.from(hex, 'hex');
};
export async function validateEtcdFixtures(
  options = {},
  fixtureFile = resolve(root, 'framework/runtime/conformance/location-store-provider-v1.json'),
) {
  const golden = await readJson(options['golden-file'] ?? resolve(root, 'framework/runtime/wire/golden/location-store-etcd-v1.json'));
  assert.equal(golden.format, 'location-store-etcd-v1'); assert.equal(golden.version, 1);
  assert.ok(golden.keyVectors.length >= 9);
  for (const entry of golden.keyVectors) {
    const namespace = Buffer.from(entry.namespace);
    const key = decode(entry.frameworkKeyHex);
    assert.ok(namespace.length >= 1 && namespace.length <= 64 && !namespace.includes(0));
    assert.ok(key.length >= 1 && key.length <= 1024);
    for (const [field, suffix] of [['metadataKeyHex', '006d00'], ['payloadKeyHex', '007000']]) {
      assert.equal(entry[field], namespace.toString('hex') + suffix + entry.frameworkKeyHex);
      assert.ok(decode(entry[field]).length <= 1091);
    }
    assert.equal(entry.clockKeyHex, namespace.toString('hex') + '0063');
    if (entry.inputRef) {
      const [file, pointer] = entry.inputRef.split('#/');
      const source = await readJson(resolve(root, 'framework/runtime/wire/golden', file));
      assert.equal(pointer.split('/').reduce((value, key) => value[key], source), entry.frameworkKeyHex);
    }
  }
  assert.ok(golden.keyVectors.some((v) => decode(v.metadataKeyHex).length === 1091));
  assert.ok(golden.keyVectors.some((v) => decode(v.frameworkKeyHex).includes(0)));
  assert.deepEqual(new Set(golden.metadataVectors.map((v) => `${v.hasExpiry}:${v.payloadLength}`)),
    new Set(['false:0', 'false:1048576', 'true:0', 'true:1048576']));
  const maximumTimeMs = 9223372036854n;
  for (const vector of golden.metadataVectors) {
    const bytes = decode(vector.metadataHex);
    assert.equal(bytes.length, 14); assert.equal(bytes[0], 1); assert.equal(bytes[1], Number(vector.hasExpiry));
    assert.equal(bytes.readBigUInt64BE(2).toString(), vector.expiresAtMs);
    assert.equal(bytes.readUInt32BE(10), vector.payloadLength);
    assert.ok(BigInt(vector.expiresAtMs) <= maximumTimeMs, vector.name);
    if (!vector.hasExpiry) assert.equal(vector.expiresAtMs, '0');
  }
  assert.ok(golden.metadataVectors.some((v) => BigInt(v.expiresAtMs) === maximumTimeMs));
  assert.deepEqual(golden.clockVectors.map((v) => v.value), ['0', '1', String(maximumTimeMs)]);
  for (const vector of golden.clockVectors) {
    assert.ok(BigInt(vector.value) >= 0n && BigInt(vector.value) <= maximumTimeMs);
    const bytes = decode(vector.hex); assert.equal(bytes.length, 8); assert.equal(bytes.readBigUInt64BE().toString(), vector.value);
  }
  const versionSyntax = (value) => /^e1:[0-9a-f]{16}:[1-9][0-9]*$/.test(value) && value.trim() === value;
  for (const vector of golden.storeVersions.accepted) {
    assert.ok(versionSyntax(vector.value));
    assert.equal(vector.value, `e1:${BigInt(vector.clusterIdDecimal).toString(16).padStart(16, '0')}:${vector.modRevision}`);
  }
  for (const value of golden.storeVersions.rejected) assert.equal(versionSyntax(value), false, JSON.stringify(value));
  for (const name of ['expiry-above-cap', 'clock-above-cap', 'clock-wrong-length', 'expiry-uint64-max', 'clock-uint64-max'])
    assert.ok(golden.corruptRecords.some((v) => v.name === name), name);
  for (const vector of golden.corruptRecords) {
    if (vector.clockHex !== undefined) {
      const clock = decode(vector.clockHex);
      assert.ok(clock.length !== 8 || clock.readBigUInt64BE() > maximumTimeMs, vector.name);
      assert.equal(vector.expected, 'storeFailure');
      continue;
    }
    const metadata = vector.metadataHex === null ? null : decode(vector.metadataHex);
    const payload = vector.payloadHex === null ? null : decode(vector.payloadHex);
    const broken = !metadata || !payload || metadata.length !== 14 || metadata[0] !== 1 || (metadata[1] & 0xfe) !== 0
      || metadata.readBigUInt64BE(2) > maximumTimeMs
      || metadata.readUInt32BE(10) !== payload.length || vector.metadataModRevision !== vector.payloadModRevision;
    assert.ok(broken, vector.name); assert.equal(vector.expected, 'storeFailure');
  }
  const fixture = await readJson(fixtureFile);
  assert.equal(fixture.fixture, 'zlink.framework.location-store-provider'); assert.equal(fixture.version, 1);
  assert.deepEqual(fixture.languages, golden.consumers);
  assert.equal(new Set(fixture.cases.map((v) => v.id)).size, fixture.cases.length);
  for (const item of fixture.excludedRequirements) {
    const { file, section } = item.spec;
    assert.ok(
      requiredSections.some((entry) =>
        entry.allowExclusions && file === `${specDirectory}/${entry.name}` && section === entry.section),
      `excluded requirement from unsupported section: ${file} section ${section}`,
    );
    assert.ok(item.reason);
    assert.equal(item.id, undefined);
  }
  for (const item of fixture.cases) {
    assert.match(item.id, /^(etcd|spi)\.[a-z][a-z0-9-]+$/);
    if (dedicatedObservations[item.id] !== undefined) {
      assert.equal(item.expectedObservation, dedicatedObservations[item.id], `${item.id}: expectedObservation must match pinned §12 observation`);
    }
    assert.ok(['unit', 'contract', 'cross-language', 'fault-injection'].includes(item.level));
    assert.equal(item.requiresStoreManager, item.infrastructure.includes('store-manager-process'));
    if (item.notApplicableByLanguage !== undefined) {
      assert.equal(typeof item.notApplicableByLanguage, 'object');
      assert.ok(item.notApplicableByLanguage && !Array.isArray(item.notApplicableByLanguage));
      const entries = Object.entries(item.notApplicableByLanguage);
      assert.ok(entries.length > 0 && entries.length < fixture.languages.length, `${item.id}: invalid notApplicableByLanguage`);
      for (const [language, reason] of entries) {
        assert.ok(fixture.languages.includes(language), `${item.id}: unknown not-applicable language: ${language}`);
        assert.ok(typeof reason === 'string' && reason.length > 0, `${item.id}: ${language} needs not-applicable reason`);
      }
    }
    const sharedRunnerCase = item.infrastructure.includes('etcd-cluster');
    if (sharedRunnerCase) {
      assert.equal(item.sharedRunnerExclusionReason, undefined, `${item.id}: shared runner case cannot have an exclusion reason`);
      assert.equal(item.verifiedBy, undefined, `${item.id}: shared runner case cannot have verifiedBy`);
    } else {
      assert.equal(item.spec.file, `${specDirectory}/07-location-store-etcd.ko.md`, `${item.id}: language-specific case must target etcd spec`);
      assert.equal(item.spec.section, '12', `${item.id}: language-specific case must target section 12`);
      assert.ok(typeof item.sharedRunnerExclusionReason === 'string' && item.sharedRunnerExclusionReason.trim().length > 0, `${item.id}: missing sharedRunnerExclusionReason`);
      assert.deepEqual(Object.keys(item.verifiedBy ?? {}).sort(), [...fixture.languages].sort(), `${item.id}: verifiedBy must cover every language`);
      for (const language of fixture.languages) {
        const verification = item.verifiedBy[language];
        assert.ok(verification && typeof verification.file === 'string' && verification.file.length > 0, `${item.id}: ${language} file is required`);
        assert.ok(typeof verification.test === 'string' && verification.test.trim().length > 0, `${item.id}: ${language} test is required`);
        const languagePrefix = languageRoots[language];
        assert.ok(languagePrefix, `${item.id}: unsupported verification language: ${language}`);
        assert.ok(verification.file.startsWith(languagePrefix), `${item.id}: ${language} file must start with ${languagePrefix}`);
        const testFile = resolve(repoRoot, verification.file);
        assert.ok(testFile.startsWith(`${repoRoot}${sep}`), `${item.id}: ${language} file must be inside the repository`);
        const resolvedTestFile = await realpath(testFile);
        assert.ok(resolvedTestFile.startsWith(`${repoRoot}${sep}`), `${item.id}: ${language} file must be inside the repository`);
        const resolvedLanguageRoot = await realpath(resolve(repoRoot, languagePrefix));
        assert.ok(resolvedTestFile.startsWith(`${resolvedLanguageRoot}${sep}`), `${item.id}: ${language} file resolves outside ${languagePrefix}`);
        const source = await readFile(resolvedTestFile, 'utf8');
        assert.match(source, testDeclarationPatterns[language](verification.test), `${item.id}: ${language} test declaration not found in ${verification.file}: ${verification.test}`);
      }
    }
  }
  const requirements = [...fixture.cases, ...fixture.excludedRequirements];
  const specSections = new Map();
  for (const { name, section, override } of requiredSections) {
    const file = `${specDirectory}/${name}`;
    const source = (override && options[override]) ?? resolve(root, file);
    const reference = `${file} section ${section}`;
    const lines = (await readFile(source, 'utf8')).split(/\r?\n/);
    const start = lines.findIndex((line) => line.startsWith(`## ${section}.`));
    assert.ok(start >= 0, `missing section: ${reference}`);
    const bullets = [];
    for (let index = start + 1; index < lines.length; index++) {
      if (lines[index] === '---' || lines[index].startsWith('## ')) break;
      if (!lines[index].startsWith('- ')) continue;
      let text = lines[index].slice(2);
      while (lines[index + 1]?.startsWith('  ')) text += ` ${lines[++index].trim()}`;
      bullets.push(text);
    }
    assert.ok(bullets.length > 0);
    specSections.set(reference, { bullets, observations: [] });
  }
  for (const item of requirements) {
    assert.deepEqual(Object.keys(item.spec).sort(), ['file', 'section']);
    const reference = `${item.spec.file} section ${item.spec.section}`;
    const section = specSections.get(reference);
    assert.ok(section, reference);
    assert.ok(section.bullets.includes(item.expectedObservation), `${reference}: unknown observation: ${item.expectedObservation}`);
    section.observations.push(item.expectedObservation);
  }
  for (const [reference, { bullets, observations }] of specSections) {
    assert.equal(observations.length, bullets.length, reference);
    for (const bullet of bullets) {
      assert.equal(observations.filter((text) => text === bullet).length, 1, `${reference}: requirement must appear exactly once: ${bullet}`);
    }
  }
  const sharedCases = fixture.cases.filter(({ infrastructure }) => infrastructure.includes('etcd-cluster'));
  assert.equal(sharedCases.length, 38, 'shared runner must retain all 38 common cases');
  const runnerSource = await readFile(resolve(root, 'scripts/etcd/conformance-cases.cjs'), 'utf8');
  const runnerIds = [...runnerSource.matchAll(/^cases\["((?:etcd|spi)\.[a-z][a-z0-9-]+)"\]\s*=/gm)].map((match) => match[1]);
  assert.equal(new Set(runnerIds).size, runnerIds.length, 'shared runner case IDs must be unique');
  assert.deepEqual(new Set(sharedCases.map(({ id }) => id)), new Set(runnerIds), 'shared runner cases must match conformance-cases.cjs');
  return { cases: fixture.cases.length, keyVectors: golden.keyVectors.length };
}
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) main(async () => console.log('etcd fixtures: PASS', await validateEtcdFixtures(args({ 'etcd-spec': 'string', 'spi-spec': 'string', 'golden-file': 'string' }))));
