/* SPDX-License-Identifier: Elastic-2.0 */

const fs = require('node:fs');
const assert = require('node:assert/strict');
const path = require('node:path');
const { ZLinkLocationStoreRepository } = require('../packages/framework/dist/runtime/locations/location-store-repository');
const { encodeAuthorityKey } = require('../packages/framework/dist/runtime/locations/authority-key-codec');
const { opaqueRecordPreimage, routingIdHexSegment } = require('../packages/framework/dist/runtime/locations/opaque-record-key');

function readProfile() {
  const file = process.env.ZLINK_OUTAGE_LEASE_PROFILE
    ?? path.resolve(__dirname, '../../cpp/cross-language/outage-lease-profile.properties');
  const values = Object.fromEntries(fs.readFileSync(file, 'utf8').split(/\r?\n/)
    .map(line => line.trim()).filter(line => line && !line.startsWith('#'))
    .map(line => line.split('=').map(part => part.trim())));
  const profile = {};
  for (const key of ['fencingMarginMs', 'renewIntervalMs', 'ttlMs', 'renewTimeoutMs', 'storeFailureGraceMs']) {
    assert.match(values[key] ?? '', /^\d+$/, `invalid outage profile ${key}`);
    profile[key] = Number(values[key]);
    assert(Number.isSafeInteger(profile[key]) && profile[key] > 0, `invalid outage profile ${key}`);
  }
  return Object.freeze(profile);
}

async function until(observe, label, timeoutMs = 60_000) {
  const deadline = timeoutMs === null ? undefined : Date.now() + timeoutMs;
  for (;;) {
    const value = await observe();
    if (value) return value;
    if (deadline !== undefined && Date.now() >= deadline) throw new Error(`outage phase timed out: ${label}`);
    await new Promise(resolve => setTimeout(resolve, 10));
  }
}

class OutageStore {
  constructor(delegate, args, emit, target) {
    this.delegate = delegate;
    this.args = args;
    this.emit = emit;
    this.target = target;
    this.authorityKey = encodeAuthorityKey('actor', args['actor-id']);
    this.descriptorKey = opaqueRecordPreimage('mesh-node', args['mesh-name'], routingIdHexSegment(args['node-rid']));
    this.observer = new ZLinkLocationStoreRepository(delegate);
    this.holds = new Map();
    this.released = new Set();
  }

  failIfOutage() {
    if (!this.outage) return;
    this.failed = true;
    throw new Error('cross-language injected Location Store outage');
  }

  async read(key, signal) {
    this.failIfOutage();
    return this.delegate.read(key, signal);
  }

  async scan(request, signal) {
    this.failIfOutage();
    return this.delegate.scan(request, signal);
  }

  async hold(name, signal) {
    if (this.released.has(name)) return;
    assert(!this.holds.has(name), `duplicate held ${name} operation`);
    await new Promise((resolve, reject) => {
      const aborted = () => {
        this.holds.delete(name);
        reject(signal.reason ?? new Error(`${name} aborted`));
      };
      signal?.throwIfAborted();
      this.holds.set(name, () => {
        signal?.removeEventListener('abort', aborted);
        this.holds.delete(name);
        resolve();
      });
      signal?.addEventListener('abort', aborted, { once: true });
    });
  }

  async write(request, signal) {
    this.failIfOutage();
    // The repository projects the candidate transaction with its own codecs.
    // This also recognizes aggregate commit without duplicating its encoding.
    if (this.target && this.armed && !this.released.has('commit')) {
      const overlay = new ZLinkLocationStoreRepository({
        read: async key => {
          const mutation = request.mutations.find(item => item.key.value === key.value);
          const before = await this.delegate.read(key);
          if (!mutation) return before;
          if (mutation.kind === 'delete') return { kind: 'missing', storeNow: before.storeNow ?? before.value.storeNow };
          return { kind: 'found', value: {
            bytes: mutation.bytes,
            version: before.kind === 'found' ? before.value.version : { value: 'outage-observation' },
            storeNow: before.storeNow ?? before.value.storeNow
          } };
        },
        write: () => { throw new Error('observation repository must not write'); },
        scan: (...values) => this.delegate.scan(...values)
      });
      const candidate = await overlay.readAuthority(this.authorityKey);
      if (candidate.kind === 'snapshot' && candidate.ownerId === this.owner.ownerId) {
        const before = await this.observer.readAuthority(this.authorityKey);
        if (before.kind === 'snapshot' && before.ownerId !== candidate.ownerId) {
          this.stagedAuthority = before;
          await this.hold('commit', signal);
        }
      }
    }
    const result = await this.delegate.write(request, signal);
    if (result.kind !== 'applied' || !this.recovering) return result;
    const lease = await this.observer.readOwnerLease(this.owner.ownerId);
    if (!this.newOwner && lease.kind === 'found' && lease.token.leaseGeneration !== this.owner.leaseGeneration) {
      this.newOwner = lease.token;
    }
    const descriptorWrite = request.mutations.some(item =>
      item.kind === 'put' && item.key.value === this.descriptorKey);
    if (this.newOwner && descriptorWrite && !this.descriptorConfirmed) {
      const page = await this.observer.listMeshNodes(this.args['mesh-name']);
      const descriptor = page.items.find(item => String(item.rid) === this.args['node-rid']);
      assert.equal(descriptor?.leaseGeneration, this.newOwner.leaseGeneration);
      this.emit(`outage-descriptor|lease=${descriptor.leaseGeneration}`);
      await this.hold('descriptor', signal);
      this.descriptorConfirmed = true;
    }
    return result;
  }

  async release(name) {
    await until(() => this.holds.has(name), `${name} held`);
    this.released.add(name);
    this.holds.get(name)();
  }

  async commands(handle) {
    let sequence = 0;
    for (;;) {
      const command = await until(() => {
        const file = `${this.args['outage-control-prefix']}.command`;
        if (!fs.existsSync(file)) return undefined;
        const [run, seq, phase] = fs.readFileSync(file, 'utf8').trim().split('\t');
        if (run !== this.args['outage-run-id'] || Number(seq) <= sequence) return undefined;
        assert.equal(Number(seq), sequence + 1, 'outage command sequence gap');
        return { seq: Number(seq), phase };
      }, 'command', null).catch(error => {
        this.emit(`outage-error|run=${this.args['outage-run-id']}|seq=${sequence + 1}|phase=waiting-command|error=${String(error?.message ?? error)}`);
        throw error;
      });
      try {
        await handle(command.phase);
      } catch (error) {
        this.emit(`outage-error|run=${this.args['outage-run-id']}|seq=${command.seq}|phase=${command.phase}|error=${String(error?.message ?? error)}`);
        throw error;
      }
      sequence = command.seq;
      this.emit(`outage-ack|run=${this.args['outage-run-id']}|seq=${sequence}|phase=${command.phase}`);
      if (command.phase === 'completed') return;
    }
  }

  async dispose() { await this.delegate.dispose(); }
}

function configureOutage(builder) {
  const profile = readProfile();
  builder.configureLocations().ownerLeaseTtlMs(profile.ttlMs).ownerLeaseRenewIntervalMs(profile.renewIntervalMs)
    .ownerLeaseFencingMarginMs(profile.fencingMarginMs).ownerLeaseRenewTimeoutMs(profile.renewTimeoutMs)
    .storeFailureGraceMs(profile.storeFailureGraceMs);
}

module.exports = { OutageStore, until, configureOutage };
