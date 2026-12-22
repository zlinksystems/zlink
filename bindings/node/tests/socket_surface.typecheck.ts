import * as zlink from '@zlink-systems/zlink';

const ctx = zlink.createContext();
const shared = zlink.sharedContext();
const sharedPair: zlink.PairSocket = zlink.createPairSocket(shared);
// @ts-expect-error A Worker cannot terminate the process-wide context.
shared.close();
// @ts-expect-error A Worker cannot shut down the process-wide context.
shared.shutdown();
void sharedPair;
const routingId = zlink.RoutingId.from(Buffer.from('peer'));
const pair = zlink.createPairSocket(ctx);
const pub = zlink.createPubSocket(ctx);
const dealer = zlink.createDealerSocket(ctx);
const router = zlink.createRouterSocket(ctx);
const stream = zlink.createStreamSocket(ctx);
const readableHandler: zlink.ZLinkReadableHandler = () => {};
const baseSocket: zlink.BaseSocket = pair;
const readableRegistration: void = baseSocket.setReadableHandler(readableHandler);
dealer.setReadableHandler(readableHandler);
router.setReadableHandler(readableHandler);
stream.setReadableHandler(readableHandler);
void readableRegistration;
const monitor = pair.monitorOpen();
const monitorSource: zlink.SocketMonitor = monitor;
const pollableMonitor: zlink.Pollable = monitorSource;
void pollableMonitor;
const poller = zlink.createPoller();
const events = zlink.createPollEvents(8);
const timer = zlink.createTimer();
const writableCompletion: zlink.CompletionKindValue = zlink.CompletionKind.Writable;
void writableCompletion;

const messageSource = zlink.Message.from('message-source');
const messageCopy: zlink.Message = messageSource.copy();
const messageClone: zlink.Message = messageSource.clone();
const messageDestination = zlink.Message.allocate(0);
const messageMoveResult: void = messageSource.move(messageDestination);
void messageMoveResult;
messageDestination.close(); messageClone.close(); messageCopy.close(); messageSource.close();

const pairSend: zlink.SendSubmission = pair.send().message('one').message('two').submit();
const pairSync: void = pair.send().message('sync').submit_sync();
const dealerSend: zlink.SendSubmission = dealer.send().message('dealer').submit();
const dealerSync: void = dealer.send().message('dealer').submit_sync();
const routerSend: zlink.SendSubmission = router.send(routingId).message('router').submit();
const routerSync: void = router.send(routingId).message('router').submit_sync();
const streamSend: zlink.SendSubmission = stream.send(routingId).message('stream').submit();
const streamSync: void = stream.send(routingId).message('stream').submit_sync();
void pairSend; void pairSync; void dealerSend; void dealerSync;
void routerSend; void routerSync; void streamSend; void streamSync;

const dealerRequest: zlink.RequestSubmission = dealer.request()
  .message('request').timeout(1000).submit();
const dealerRequestSync: zlink.Message[] = dealer.request()
  .message('request').submit_sync();
const routerRequest: zlink.RequestSubmission = router.request(routingId)
  .message('request').timeout(1000).submit();
void dealerRequest; void dealerRequestSync; void routerRequest;
const submitResult: zlink.SubmitResult = pairSend.result;
const sendAdmitted: Promise<void> = pairSend.admitted;
const requestAdmitted: Promise<void> = dealerRequest.admitted;
const requestReply: Promise<zlink.Message[]> = dealerRequest.reply;
void submitResult; void sendAdmitted; void requestAdmitted; void requestReply;

const received = new zlink.Received();
router.recv(received, zlink.RecvFlags.DontWait);
if (received.routingId && received.replyToken) {
  const reply: void = router.reply(received.routingId, received.replyToken)
    .message('reply').submit();
  const same: boolean = received.replyToken.equals(received.replyToken);
  const hash: number = received.replyToken.hashCode();
  void reply; void same; void hash;
}

stream.options.recvMode = zlink.StreamRecvMode.Packet;
dealer.options.tcpKeepalive = 1;
dealer.options.tcpKeepaliveIdle = 5;
dealer.options.tcpKeepaliveInterval = 5;
dealer.options.tcpKeepaliveCount = 2;
dealer.options.tcpMaxrt = 15000;
router.options.tcpKeepalive = 1;
router.options.tcpKeepaliveIdle = 5;
router.options.tcpKeepaliveInterval = 5;
router.options.tcpKeepaliveCount = 2;
router.options.tcpMaxrt = 15000;
const packet = new zlink.StreamPacket();
const packetReceived: boolean = stream.recvPacket(packet, zlink.RecvFlags.DontWait);
packet.routingId;
packet.header;
packet.body;
packet.close();
void packetReceived;

monitor.recv(zlink.RecvFlags.DontWait);
monitor.status();
poller.add(monitor, [zlink.PollEventFlag.PollIn], 3);
poller.modify(monitor, [zlink.PollEventFlag.PollIn]);
poller.remove(monitor);
poller.add(pair, [zlink.PollEventFlag.PollCompletion], 1);
poller.add(timer, 2);
poller.wait(events, 0);
const readySource: zlink.Pollable = events.source(0);
void readySource;

// @ts-expect-error send has no timeout stage
pair.send().message('legacy').timeout(1);
// @ts-expect-error send terminal is flag-free
pair.send().message('legacy').submit_sync(zlink.SendFlags.DontWait);
// @ts-expect-error request has no flags stage
dealer.request().message('legacy').flags(zlink.SendFlags.DontWait);
// @ts-expect-error request submit accepts no callback
dealer.request().message('legacy').submit(() => {});
// @ts-expect-error request sync terminal is flag-free and callback-free
dealer.request().message('legacy').submit_sync(zlink.SendFlags.None, () => {});
// @ts-expect-error pair/generation request selector was removed
router.requestTransportPair(routingId, 1n, 1n);
// @ts-expect-error pair/generation send selector was removed
router.sendTransportPair(routingId, 1n, 1n, 'legacy');
// @ts-expect-error immediate STREAM send family was removed
stream.trySend(routingId);
// @ts-expect-error STREAM callback receive was removed
stream.setPacketHandler(() => {});
// @ts-expect-error monitor is pull-only
monitor.onEvent(() => {});
// @ts-expect-error readable handlers have no error argument
pair.setReadableHandler((error: Error) => {});
// @ts-expect-error readiness has no separate removal surface
pair.removeReadableHandler();
// @ts-expect-error timer is pull-only
timer.onFire(() => {});
// @ts-expect-error reply tokens have no public constructor
new zlink.ReplyToken();
// @ts-expect-error reply requires a ReplyToken, not a raw integer
router.reply(routingId, 1n);
// @ts-expect-error request sequence is no longer public
received.requestSeq;
// @ts-expect-error pair identity is no longer public
received.transportPairId;

ctx.shutdown();
packet.close(); timer.close(); events.close(); poller.close(); monitor.close();
stream.close(); router.close(); dealer.close(); pub.close(); pair.close(); ctx.close();

const connectionRows: readonly zlink.ConnectionAttempt[] = dealer.connectionAttemptsSnapshot();
poller.modify(dealer, [zlink.PollEventFlag.PollConnect]);
for (const row of connectionRows) {
  const token: bigint = row.intentId;
  const state: zlink.ConnectionAttemptState = row.state;
  const failure: zlink.ConnectionFailure = row.lastFailure;
  const kind: zlink.ConnectionFailureKind = failure.kind;
  const stage: zlink.ConnectionFailureStage = failure.stage;
  void token; void state; void kind; void stage;
  // @ts-expect-error Snapshot tokens are readonly.
  row.intentId = 1n;
  // @ts-expect-error Failure diagnostics are readonly.
  failure.normalizedErrno = 0;
}
// @ts-expect-error The returned snapshot is readonly.
connectionRows.push(connectionRows[0]);
// @ts-expect-error STREAM does not initiate connections.
stream.connectionAttemptsSnapshot();
// @ts-expect-error State is a closed enum.
const unknownConnectionState: zlink.ConnectionAttemptState = 999;
void unknownConnectionState;
