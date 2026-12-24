'use strict';

/** Waits for the terminal of an Actor's running destroy, which no destroy caller receives. */
async function destroyTerminal(manager, actorId) {
  const state = manager.getState(actorId);
  if (state?.isDestroying !== true) return;
  await state.getOrStartDestroy(state.entryNodeRid, () => {
    throw new Error('The running destroy is missing.');
  }).terminal;
}

/** Destroys an Actor, which returns once Closing is stored, and waits for the terminal. */
async function destroyToTerminal(manager, node, entryNodeRid, actor) {
  const returned = manager.destroyActor(node, entryNodeRid, actor);
  const terminal = destroyTerminal(manager, actor.context.actorId);
  terminal.catch(() => undefined);
  await returned;
  await terminal;
}

module.exports = { destroyTerminal, destroyToTerminal };
