// node mutate.js <name> on|off | check | list <prefix>: takes one rule out of the built files (or puts them back).
const fs = require('fs');
const R = 'packages/framework/dist/runtime/';
const state = R + 'foundation/service-stateful-runtime.js', loc = R + 'locations/runtime.js', spots = R + 'spots/index.js', actors = R + 'actors/index.js', iso = R + 'locations/authority-isolation.js';
const M = {
  p1_not_handed_over: [[state, /(continueReadyInstanceMaterialization\(ownedIngress, record, payloadFrame, )localReply/, '$1undefined']],
  p1_success_without_reply: [[state, /(payloadFrame, spot, )localReply(, this\.instanceApplicationTerminalCompletion\(this\.instanceApplicationTarget\(refreshedRecord\)\))/, '$1undefined$2']],
  p1_failure_without_reply: [[state, /if \(localReply !== undefined\) \{(\s*localReply\(result\.terminalResult, result\.failureCode\);\s*\}\s*else if \(ingress\.requestSequence)/, 'if (false) {$1']],
  p1_reply_error_thrown: [[state, /catch \(replyError\) \{/, 'catch (replyError) { throw replyError;']],
  p1b_expiry_ends_forwarded: [[state, / \|\| record === state\.forwarding\)/, ')']],
  p1c_waiting_left_without_follow: [[state, /(if \(durationMs === 0\) \{[^}]*?this\.)failExpiredSpotMessageFollow\(state, [^;]*;/, '$1removeSpotMessageFollow(state);']],
  p2_lease_waits_for_cleanup: [[loc, /if \(!this\.started\)(\s*throw this\.executionFailure\(\);\s*return unfinished;)/, 'if (unfinished.size > 0 || !this.started)$1']],
  p2_ack_before_cleanup_ends: [[iso, /if \(unfinished\.has\(authority\.value\)\)\s*continue;/, '']],
  p2_failed_cleanup_not_repeated: [[loc, /if \(record\.settled === 'failed' && keys\.has\(recovery\.key\.value\)\)\s*record\.dispose\(\);/, ';']],
  p2_failed_cleanup_counts_as_done: [[loc, /if \(record\.settled !== undefined && keys/, "if (record.settled instanceof Promise && keys"]],
  p2_admission_open_while_unfinished: [[loc, /this\.discardedExecutions\.add\(owner\);(\s*this\.wakeExecution\(\);\s*unfinished\.add\(key\);)/, '$1']],
  p2_spot_cleanup_not_resumed: [[spots, /if \(!discarding && !steadyReady\(\)\)/, 'if (!steadyReady())']],
  p2_actor_cleanup_not_resumed: [[actors, /if \(first && !state\.isSteadyReady\)/, 'if (!state.isSteadyReady)']],
  p2_preparation_kept_after_failed_read: [[state, /authorityReleased =\s*\(await this\.instanceApplicationLifecycle\?\.completeTerminal\(applicationTarget\)\) \?\? false;/, 'if (released !== undefined) $&']],
  p2_claim_needs_every_ack: [[iso, /if \(ack\.kind === 'found' && !confirms/, "if (ack.kind === 'missing' || !confirms"]],
  p624_preparation_kept: [[spots, /await activation\.serialExecutor\.finishPreparation\(\);(\s*const pending = this\.pendingInstanceTerminals)/, '$1']],
  p2_user_spot_reply_error_thrown: [[state, /if \(!this\.closed\)(\s*)this\.replyFailure\(ingress, record\.correlation, error\);/, 'throw error;']]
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
