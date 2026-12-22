const {
  ZLinkChannelOutboundOperations
} = require('../../../packages/framework/dist/runtime/channels/channel-outbound-operations');
const {
  wrapSocket
} = require('../../../packages/framework/dist/runtime/backend/node/node-socket-backend-adapter');

/** The runtime's ClientServer and fanout outbound path on the given binding sockets. */
function clientServerTransport(dealer, publisher, runtime) {
  const outbound = new ZLinkChannelOutboundOperations(
    {
      clientDealerForOutbound: () => wrapSocket(dealer),
      publisher: () => wrapSocket(publisher)
    },
    undefined,
    { flowCreationEnabled: () => true, beginOutbound: () => undefined },
    runtime
  );
  return {
    send: (...args) => outbound.send(...args),
    request: (...args) => outbound.requestResult(...args),
    publish: (...args) => outbound.publish(...args)
  };
}

module.exports = { clientServerTransport };
