// revert.js <n> <of>: takes one rule at a time out of the built files and shows which tests notice
const fs = require('fs'), cp = require('child_process'), path = require('path');
const R = 'packages/framework/dist/runtime/';
const A = R + 'host/instance-activation-authority.js', S = R + 'foundation/service-stateful-runtime.js';
const L = R + 'locations/location-store-repository.js', M = R + 'locations/in-memory-authority-store.js';
const H = R + 'host/index.js', C = R + 'foundation/service-authority-payload-codec.js';
const rules = [
  ['예약에 요청 필드를 쓰지 않음', L, /pendingCreation: \{ reservationId, \.\.\.content \}/, "pendingCreation: { reservationId, requestContentReference: 'x', ...content }"],
  ['Instance 예약의 다른 필드는 DataLost', L, /intent === 'read' && Object\.keys\(pending\)\.length !== 1/, 'false'],
  ['비어 있지 않은 복구 구역은 읽지 않음', C, /\|\| body\.bool8\(\) \|\| body\.u32\(\) !== 0\)\s*return undefined/, '|| (body.bool8(), body.skip(body.u32()), false)) return undefined'],
  ['응답을 잃은 예약을 reservationId로 알아봄', A, /current\.pendingCreation\?\.reservationId === reservationId/, 'false'],
  ['다시 낼 때 같은 reservationId', A, /resultUnknown = true;/, "resultUnknown = true; request.reservationId = (0, node_crypto_1.randomUUID)();"],
  ['쓰지 못한 예약을 다시 냄', A, /if \(submittedAttempt !== attempt \|\| /, 'if (true || '],
  ['다른 node의 기록이면 거절', A, /refused \?\?= \{ kind: 'conflict', current \};/, 'return this.reserved(owner, { ...current, pendingCreation: { reservationId } });'],
  ['owner token이 바뀐 예약은 잇지 않음', A, /if \(sameOwner\(this\.options\.owner\(\), owner\)\)\s*return reserved;/, 'return reserved;'],
  ['commit 응답을 잃으면 기록으로 판정', A, /return this\.judgeCommit\(target, reservation, failure\);/, 'throw failure;'],
  ['Missing 한 번으로 늦은 예약을 끝내지 않음', A, /return !mayArrive;/, 'return true;'],
  ['지우지 못한 예약을 갱신 때 지움', A, /deadlineUnixMs: 0n,/, 'deadlineUnixMs: 1n << 62n,'],
  ['기한 전 예약은 그 요청이 판정', A, /if \(entry\.deadlineUnixMs > BigInt\(Date\.now\(\)\)\)\s*continue;/, ''],
  ['lease 갱신이 남은 예약을 정리', H, /const settling = authority\.settleReservations\(\);/, 'const settling = undefined;'],
  ['Ready 기록 뒤에만 실행', S, /const committed = await authority\.commit\(/, 'open({ spot: activation.spot, route: {} }); const committed = await authority.commit('],
  ['Ready 제출 직전에 기한을 다시 봄', S, /if \(deadlineUnixMs <= BigInt\(Date\.now\(\)\)\)\s*expire\(\);\s*controller/, 'controller'],
  ['Ready를 낸 뒤에는 기한이 이기지 못함', S, /controller\.signal\.throwIfAborted\(\);\s*close\(\);/, 'controller.signal.throwIfAborted();'],
  ['기한이 끝난 활성화는 열지 않음', S, /requestDeadline\?\.signal\.throwIfAborted\(\);/, ''],
  ['만드는 동안 되풀이된 operation은 한 번', S, /if \(pending\?\.has\(operation\) === true\)\s*return Promise\.resolve\(\);/, ''],
  ['Ready 꼴 message가 열리기 전 목록에 합류', S, /if \(this\.pendingInstanceActivations\.size === 0\)\s*return false;/, 'return false;'],
  ['합류한 message는 저장소를 읽지 않고 같은 차례에 들어감', S, /admitParticipant\(participant, stableType, activation\)\);/, 'setImmediate(() => setImmediate(() => admitParticipant(participant, stableType, activation))));'],
  ['다른 type의 합류는 거절', S, /participant\.stableType !== undefined && participant\.stableType !== stableType/, 'false'],
];
const [n, of] = process.argv.slice(2).map(Number);
const near = fs.readFileSync(path.join(process.env.D, 'near.txt'), 'utf8').trim().split('\n');
const run = () => {
  const out = cp.spawnSync(process.execPath, ['--test', '--test-timeout=60000', '--test-reporter=tap', ...near], { encoding: 'utf8', maxBuffer: 1 << 28 }).stdout;
  return new Set([...out.matchAll(/^ *not ok \d+ - (.*)$/gm)].map((m) => (m[1].endsWith('.test.js') ? m[1].replace(/.*[\\/]/, '') + ' (파일)' : m[1])));
};
const before = run();
console.log('REVERT 0 되돌리기 전 실패: ' + [...before].join(' | '));
rules.forEach(([name, file, from, to], i) => {
  if (process.env.ONLY ? !process.env.ONLY.split(',').includes(String(i + 1)) : i % of !== n) return;
  const text = fs.readFileSync(file, 'utf8');
  const hits = text.match(new RegExp(from.source, 'g'))?.length ?? 0;
  if (hits !== 1) return console.log(`REVERT ${i + 1} ${name}: 자리 ${hits}개, 돌리지 않음`);
  fs.writeFileSync(file, text.replace(from, () => to));
  const bad = [...run()].filter((x) => !before.has(x));
  fs.writeFileSync(file, text);
  console.log(`REVERT ${i + 1} ${name}: 새로 실패 ${bad.length}`);
  for (const x of bad) console.log(`    - ${x}`);
});
