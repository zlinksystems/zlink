// node mutate.js <name> on|off | check | list <prefix>: takes one rule out of the built files (or puts them back).
const fs = require('fs');
const R = 'packages/framework/dist/runtime/';
const state = R + 'foundation/service-stateful-runtime.js';
const M = {
  p1_not_handed_over: [[state, /(continueReadyInstanceMaterialization\(ownedIngress, record, payloadFrame, )localReply/, '$1undefined']],
  p1_success_without_reply: [[state, /(payloadFrame, spot, )localReply(, this\.instanceApplicationTerminalCompletion\(this\.instanceApplicationTarget\(refreshedRecord\)\))/, '$1undefined$2']],
  p1_failure_without_reply: [[state, /if \(localReply !== undefined\) \{(\s*localReply\(result\.terminalResult, result\.failureCode\);\s*\}\s*else if \(ingress\.requestSequence)/, 'if (false) {$1']],
  p1_reply_error_thrown: [[state, /catch \(replyError\) \{/, 'catch (replyError) { throw replyError;']]
};
const [name, mode] = process.argv.slice(2);
if (name === 'list') console.log(Object.keys(M).filter((k) => k.startsWith(mode)).join('\n'));
else if (name === 'check') for (const [k, list] of Object.entries(M)) for (const [f, re] of list) { if (!re.test(fs.readFileSync(f, 'utf8'))) console.log('PATTERN NOT FOUND', k); }
else for (const f of new Set(M[name].map(([f]) => f))) {
  if (mode === 'off') { fs.copyFileSync(f + '.orig', f); fs.unlinkSync(f + '.orig'); continue; }
  fs.copyFileSync(f, f + '.orig'); let s = fs.readFileSync(f, 'utf8');
  for (const [g, re, to] of M[name]) if (g === f) s = s.replace(re, to);
  fs.writeFileSync(f, s);
}
