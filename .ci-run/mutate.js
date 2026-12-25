// node mutate.js <name> on|off : takes one rule out of the built files (or puts them back).
const fs = require('fs');
const R = 'packages/framework/dist/runtime/';
const reloc = R + 'host/service-relocation-host-runtime.js', state = R + 'foundation/service-stateful-runtime.js';
const act = R + 'spots/spot-activation.js', spots = R + 'spots/index.js', sub = R + 'spots/spot-subscription-dispatch.js';
const raw = R + 'backend/node/node-raw-mesh-backend.js', codec = R + 'foundation/service-stateful-wire-codec.js';
const M = {
  // part 1
  p1_never_open: [[reloc, /activation\.actorDispatch\?\.openSubscriptions\(\);(\s*\}\s*: undefined)/, '$1']],
  p1_open_after_commit: [[reloc, /return this\.openTargetIngress\(stage, signal\)\.catch\(\(\) => undefined\);/, '']],
  p1_open_while_restoring: [[act, /(await this\.configureSpot\(staged\);)/, '$1 staged.actorDispatch?.openSubscriptions();']],
  p1_handlers_not_configured: [[act, /await this\.configureSpot\(staged\);/, 'await staged.spot.configure?.();']],
  p1_refuse_publish: [[reloc, /return \(publish !== undefined \|\|/, 'return (']],
  p1_refuse_send_request: [[reloc, /return \(publish !== undefined \|\|/, 'return publish !== undefined && (true ||']],
  p1_accept_any_spot: [[reloc, /target\.spotId === spotId &&/, '']],
  p1_accept_any_owner: [[reloc, /target\.authorityOwnerGeneration === participant\.authorityOwnerGeneration/, 'true']],
  p1_accept_truncated: [[reloc, /\(0, [\w.]+\.decodeMultipartParts\)\(payload\.bytes, \(part\) => part\);(\s*hidden\.replayPackets)/, '$1']],
  p1_no_metadata: [[raw, /applicationMetadata: frozen\.metadataFrame,/, '']],
  p1_relay_dropped: [[reloc, /await this\.applyRelocationData\(stage, relay, signal\);/, '']],
  p1_discard_keeps_subscription: [[spots, /activation\.actorDispatch\?\.closeSubscriptions\(\);/, '']],
  p1_discard_keeps_queue: [[spots, /record\.operation = \(\) => undefined;/, ''], [reloc, /hidden\.confirmReplay\?\.\(false\);/, 'hidden.confirmReplay?.(true);']],
  // part 2
  p2_accepted_not_taken: [[state, /for \(const publish of this\.acceptedPublishes\.get\(source\.spot\.spotId\) \?\? \[\]\)/, 'for (const publish of [])']],
  p2_hold_not_used: [[state, /if \(relocation !== undefined && relocation\.target === undefined\)/, 'if (false)']],
  p2_publish_not_frozen: [[state, /if \(publish !== undefined\)\s*records\.push\(publish\);/, 'if (publish !== undefined) {}']],
  p2_no_metadata: [[codec, /metadata: metadataFrame,(\s*body: \{\s*case_7)/, '$1']],
  p2_boundary_keeps_subscription: [[reloc, /activation\.actorDispatch\?\.closeSubscriptions\(\);/, '']],
  p2_return_keeps_closed: [[reloc, /finally \{\s*activation\.actorDispatch\?\.openSubscriptions\(\);/, 'finally {']],
  p2_turn_ignored: [[sub, /if \(turn\?\.take\(\) === false\)\s*return;/, ''], [sub, /if \(turn\?\.pending === false\)\s*return;/, '']],
  p2_publish_follows: [[state, /if \(wire\.kind === 'logicalMulticast'\)\s*continue;/, ''], [state, /wire\.kind === 'instanceSpot' \? 0 : wire\.messageFollowHopCount/, 'wire.messageFollowHopCount ?? 0']],
  p2_unowned_sender_fails: [[state, /catch \{\s*return undefined;\s*\}(\s*const source = ingress\.requestSource)/, 'catch (e) { throw e; }$1']],
  p2_held_counted: [[state, /applicationJob\.close\(\);(\s*return true;)/, '$1']],
  p2_returned_uncounted: [[state, /this\.raw\.takeResidentIngress\(retained\.bytes\)/, 'this.raw.takeResidentIngress(0)']],
  p2_relocation_admission_ignored: [[sub, /relocationAdmission === undefined/, 'true']],
  // review fixes
  r1_report_at_freeze: [[state, /untransferable \+= 1;/, "this.mailboxDropHandler?.({ kind: 'spot_multicast', owner: state.source.spot.spotId });"]],
  r2_failed_record_kept: [[raw, /record\.stateful\?\.publishTurn\?\.take\(\);/, '']],
  r2_earlier_records_kept: [[raw, /decoded\.publishTurn\?\.take\(\);/, '']],
  r3_refused_record_kept: [[spots, /const dispatch = \(\) => activation\.actorDispatch\.dispatchSubscriptionRecord\(/, 'record.started = true; $&'], [spots, /record\.publishTurn\?\.take\(\);/, 'if (record.started) record.publishTurn?.take();']]
};
const [name, mode] = process.argv.slice(2);
if (name === 'list') { console.log(Object.keys(M).filter((n) => n.startsWith(mode ?? '')).join(' ')); process.exit(); }
if (name === 'check') {
  for (const [n, edits] of Object.entries(M)) for (const [f, re] of edits) {
    const c = [...fs.readFileSync(f, 'utf8').matchAll(new RegExp(re, 'g'))].length; if (c !== 1) console.log('PATTERN', n, f, c);
  }
  process.exit();
}
for (const [f, re, to] of M[name]) {
  if (mode === 'off') { if (fs.existsSync(f + '.keep')) fs.renameSync(f + '.keep', f); continue; }
  if (!fs.existsSync(f + '.keep')) fs.copyFileSync(f, f + '.keep');
  const s = fs.readFileSync(f, 'utf8'); const c = [...s.matchAll(new RegExp(re, 'g'))].length;
  if (c !== 1) { console.log('PATTERN', name, f, c); process.exitCode = 3; continue; }
  fs.writeFileSync(f, s.replace(re, to));
}
