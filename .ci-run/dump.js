// Prints the records that Node stores for one activation.
const { fixture } = require(process.cwd() + '/test/contract/fixtures/instance-activation-host');
(async () => {
  const f = await fixture({ after() {} }, true, { meshName: 'mesh-a', stableTypes: ['TenantWorker'] });
  const host = await f.start('node-a', 'owner-a');
  const text = async () => Buffer.from((await f.rows.read({ value: 'authority\0spot\0tenant:42' })).value.bytes).toString('utf8');
  host.onFactory = async () => console.log('NODE_RECORD creating ' + (await text()));
  await host.activate('tenant:42');
  console.log('NODE_RECORD ready ' + (await text()));
  process.exit(0);
})();
