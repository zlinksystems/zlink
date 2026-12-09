import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { appendFileSync } from 'node:fs';
import {
  zlinkStreamConnectorFactory,
  zlinkStreamJsonCodec,
  ZlinkStreamDispatchMode,
  type ZlinkStreamConnector
} from '@zlink-systems/stream-connector';
import { Game, Limits, PacketNames, Reasons } from '../server/shared/constants.js';
import {
  HandResult,
  BetRequest,
  CancelMatch,
  FindMatch,
  type MatchCancelled,
  type MatchFound,
  type MatchQueued,
  JoinTableRequest,
  MaxContractInteger,
  SessionInfoRequest,
  StartHandRequest,
  TableViewRequest,
  type ActionRejected,
  type HandDealt,
  type SessionInfo,
  type TableView
} from '../server/shared/messages.js';
interface Received {
  name: string;
  payload: unknown;
}
function contractInteger(value: unknown, field: string): bigint {
  assert(
    typeof value === 'string' && /^(?:0|[1-9][0-9]*)$/u.test(value),
    `${field} must use a canonical int64 decimal string on the JSON wire`
  );
  return BigInt(value);
}
function seatViews(value: unknown, field: string): TableView['seats'] {
  assert(Array.isArray(value), `${field} must be an array`);
  return (value as unknown[]).map((seat, index) => {
    assert(seat !== null && typeof seat === 'object', `${field}[${index}] must be an object`);
    const fields = seat as Record<string, unknown>;
    return {
      ...fields,
      chips: contractInteger(fields.chips, `${field}[${index}].chips`)
    };
  }) as TableView['seats'];
}
function decodeWirePayload(name: string, payload: unknown): unknown {
  if (payload === null || typeof payload !== 'object' || Array.isArray(payload)) return payload;
  const fields = payload as Record<string, unknown>;
  if (name === PacketNames.tableView) {
    return {
      ...fields,
      handNumber: contractInteger(fields.handNumber, `${name}.handNumber`),
      pot: contractInteger(fields.pot, `${name}.pot`),
      seats: seatViews(fields.seats, `${name}.seats`)
    } as TableView;
  }
  if (name === PacketNames.handDealt) {
    return {
      ...fields,
      handNumber: contractInteger(fields.handNumber, `${name}.handNumber`)
    } as HandDealt;
  }
  if (name === PacketNames.handResult) {
    return {
      ...fields,
      handNumber: contractInteger(fields.handNumber, `${name}.handNumber`),
      pot: contractInteger(fields.pot, `${name}.pot`),
      seats: seatViews(fields.seats, `${name}.seats`)
    } as HandResult;
  }
  return payload;
}
export interface NodeControl {
  restartTables(): Promise<void>;
  stopTable(id: string): Promise<void>;
  drain(id: string): Promise<void>;
  replace(id: string): Promise<void>;
}
class PlayerClient {
  readonly connector: ZlinkStreamConnector;
  readonly messages: Received[] = [];
  private readonly changed = new EventEmitter();
  private failure?: Error;
  disconnects = 0;
  constructor(
    endpoint: string,
    private readonly log: string
  ) {
    this.connector = zlinkStreamConnectorFactory.create({
      endpoint,
      codec: zlinkStreamJsonCodec,
      dispatchMode: ZlinkStreamDispatchMode.Immediate,
      waitTimeoutMs: Limits.messageMs,
      requestTimeoutMs: Limits.messageMs,
      reconnect: { enabled: false }
    });
    for (const name of [
      PacketNames.tableView,
      PacketNames.handDealt,
      PacketNames.handResult,
      PacketNames.actionRejected,
      PacketNames.matchQueued,
      PacketNames.matchCancelled,
      PacketNames.matchFound
    ])
      this.connector.on(name, (message) => {
        const payload = decodeWirePayload(name, message.payload);
        this.messages.push({ name, payload });
        appendFileSync(
          log,
          JSON.stringify({ name, payload }, (_, v) => (typeof v === 'bigint' ? v.toString() : v)) +
            '\n'
        );
        this.changed.emit('change');
      });
    this.connector.onDisconnected(() => {
      this.disconnects++;
      this.changed.emit('change');
    });
    this.connector.onErrorReceived((error) => {
      this.failure = new Error(`Connector error: ${error.code}: ${error.message}`);
      this.changed.emit('change');
    });
  }
  async wait<T>(
    name: string,
    from: number,
    predicate: (payload: T) => boolean = () => true
  ): Promise<T> {
    const find = (): T | undefined =>
      this.messages.find(
        (m, index) => index >= from && m.name === name && predicate(m.payload as T)
      )?.payload as T | undefined;
    const result = find();
    if (result !== undefined) return result;
    return new Promise<T>((resolve, reject) => {
      const cleanup = (): void => {
        clearTimeout(timer);
        this.changed.off('change', check);
      };
      const check = (): void => {
        const value = find();
        if (value !== undefined) {
          cleanup();
          resolve(value);
        } else if (this.failure) {
          cleanup();
          reject(this.failure);
        } else if (!this.connector.isConnected) {
          cleanup();
          reject(new Error(`Disconnected waiting for ${name}`));
        }
      };
      const timer = setTimeout(() => {
        cleanup();
        reject(new Error(`Timeout waiting for ${name}; log=${this.log}`));
      }, Limits.messageMs);
      this.changed.on('change', check);
      check();
    });
  }
  async sendJoin(playerId: string, tableId: string, reconnect: boolean): Promise<void> {
    await this.connector.connect();
    await this.connector.send(new JoinTableRequest(playerId, tableId, reconnect)).submit();
  }
  async join(playerId: string, tableId: string, reconnect = false): Promise<TableView> {
    const index = this.messages.length;
    await this.sendJoin(playerId, tableId, reconnect);
    const view = await this.wait<TableView>(
      PacketNames.tableView,
      index,
      (v) => v.tableId === tableId
    );
    assert.equal(view.tableId, tableId);
    assert.equal((await this.sessionInfo()).actorId, playerId);
    return view;
  }
  async queue(playerId: string): Promise<MatchQueued> {
    await this.connector.connect();
    const from = this.messages.length;
    await this.connector.send(new FindMatch(playerId)).submit();
    const reply = await this.wait<MatchQueued>(PacketNames.matchQueued, from);
    assert(reply.ticketId);
    assert.equal((await this.sessionInfo()).actorId, playerId);
    return reply;
  }
  async assigned(ticketId: string): Promise<TableView> {
    const found = await this.wait<MatchFound>(PacketNames.matchFound, 0);
    const view = await this.wait<TableView>(PacketNames.tableView, 0);
    const index = (name: string): number => this.messages.findIndex((event) => event.name === name);
    assert(index(PacketNames.matchQueued) < index(PacketNames.matchFound));
    assert(index(PacketNames.matchFound) < index(PacketNames.tableView));
    assert.equal(found.ticketId, ticketId);
    assert.match(found.roomId, /^room-[0-9a-f-]+$/);
    assert.equal(view.tableId, found.roomId);
    assert.equal(view.yourSeat, found.seat);
    return view;
  }
  async sessionInfo(): Promise<SessionInfo> {
    const response = await this.connector.request(new SessionInfoRequest()).submit<SessionInfo>();
    const fields = response as unknown as Record<string, unknown>;
    return {
      ...response,
      objectGeneration: contractInteger(fields.objectGeneration, 'SessionInfo.objectGeneration')
    };
  }
  async view(): Promise<TableView> {
    const index = this.messages.length;
    await this.connector.send(new TableViewRequest()).submit();
    return this.wait<TableView>(PacketNames.tableView, index);
  }
  async close(): Promise<void> {
    await this.connector.close();
  }
}
function chips(view: { seats: { chips: bigint }[] }): bigint {
  return view.seats.reduce((sum, s) => sum + s.chips, 0n);
}
function identity(before: TableView, after: TableView): void {
  for (const key of ['yourSeat', 'handNumber', 'inHand', 'turnSeat', 'pot'] as const)
    assert.equal(after[key], before[key], `Preserved ${key}`);
  assert.deepEqual(after.seats, before.seats);
}
function privacy(client: PlayerClient, cards: number[]): void {
  for (const message of client.messages) {
    if (message.name === PacketNames.handResult) continue;
    if (message.name === PacketNames.handDealt) {
      const dealt = message.payload as HandDealt;
      if (dealt.cards.length) assert.deepEqual(dealt.cards, cards);
      continue;
    }
    function inspect(value: unknown): void {
      if (!value || typeof value !== 'object') return;
      for (const [key, v] of Object.entries(value)) {
        assert.notEqual(key, 'cards', 'Private cards outside owner HandDealt');
        inspect(v);
      }
    }
    inspect(message.payload);
  }
}
function settlement(
  result: HandResult,
  first: HandDealt,
  second: HandDealt,
  amounts: bigint[]
): void {
  assert.equal(result.handNumber, first.handNumber);
  assert.equal(
    result.pot,
    amounts.reduce((a, b) => a + b, 0n)
  );
  assert.deepEqual(
    result.hands.map((h) => h.seat),
    [0, 1]
  );
  assert.deepEqual(
    result.hands.map((h) => h.cards),
    [first.cards, second.cards]
  );
  const scores = [first.cards, second.cards].map((cards) =>
    cards.reduce((sum, c) => sum + (c % Game.ranks) + Game.lowestRank, 0)
  );
  const high = Math.max(...scores);
  const winners = scores.flatMap((score, i) => (score === high ? [i] : []));
  assert.deepEqual(result.winners, winners);
  const expected = amounts.map((amount) => Game.initialChips - amount);
  const divisor = BigInt(winners.length);
  for (const winner of winners) expected[winner] += result.pot / divisor;
  expected[winners[0]] += result.pot % divisor;
  assert.deepEqual(
    result.seats.map((s) => s.chips),
    expected
  );
  assert(result.seats.every((s) => s.cardCount === 0));
  assert.equal(chips(result), 2n * Game.initialChips);
}
function sendBet(client: PlayerClient, handNumber: bigint, amount: bigint): Promise<void> {
  return client.connector
    .send({ handNumber: handNumber.toString(10), amount: amount.toString(10) }, BetRequest)
    .submit();
}
export async function scenario(
  name: string,
  endpoint: string,
  runId: string,
  logDir: string,
  control?: NodeControl,
  expectedNode?: string
): Promise<void> {
  const tableId = `table-${name}-${runId}`,
    ids = [`p1-${name}-${runId}`, `p2-${name}-${runId}`];
  const clients: PlayerClient[] = [];
  const create = (suffix: string): PlayerClient => {
    const client = new PlayerClient(endpoint, `${logDir}/${name}-${suffix}.jsonl`);
    clients.push(client);
    return client;
  };
  let p1 = create('p1');
  let p2 = create('p2');
  const failures: unknown[] = [];
  try {
    const matching = name === 'match' || name === 'match-cancel';
    if (name === 'match-cancel') {
      const playerId = `p0-${name}-${runId}`;
      const original = create('cancelled-original');
      await original.sendJoin(playerId, tableId, true);
      const stale = await original.wait<ActionRejected>(PacketNames.actionRejected, 0);
      assert.equal(stale.reason, Reasons.seated);
      const start = original.messages.length;
      await original.connector.send(new FindMatch(playerId)).submit();
      const ticket = await original.wait<MatchQueued>(PacketNames.matchQueued, start);
      assert(ticket.ticketId);
      assert.equal((await original.sessionInfo()).actorId, playerId);
      await original.close();
      const cancelled = create('cancelled-reconnected');
      assert.equal((await cancelled.queue(playerId)).ticketId, ticket.ticketId);
      const duplicate = cancelled.messages.length;
      await cancelled.connector.send(new FindMatch(playerId)).submit();
      const queuedAgain = await cancelled.wait<MatchQueued>(PacketNames.matchQueued, duplicate);
      assert.equal(queuedAgain.ticketId, ticket.ticketId);
      const wrong = cancelled.messages.length;
      await cancelled.connector.send(new CancelMatch(ticket.ticketId + '-wrong')).submit();
      const rejected = await cancelled.wait<ActionRejected>(PacketNames.actionRejected, wrong);
      assert.equal(rejected.reason, Reasons.matchNotWaiting);
      const pending = cancelled.messages.length;
      await cancelled.connector.send(new CancelMatch(ticket.ticketId)).submit();
      const reply = await cancelled.wait<MatchCancelled>(PacketNames.matchCancelled, pending);
      assert.equal(reply.ticketId, ticket.ticketId);
      assert.equal(reply.reason, 'cancelled');
    }
    let first: TableView;
    let second: TableView;
    if (matching) {
      const ticket1 = await p1.queue(ids[0]);
      const ticket2 = await p2.queue(ids[1]);
      assert.notEqual(ticket1.ticketId, ticket2.ticketId);
      [first, second] = await Promise.all([
        p1.assigned(ticket1.ticketId),
        p2.assigned(ticket2.ticketId)
      ]);
      assert.equal(first.tableId, second.tableId);
      assert.deepEqual(first.seats.map((seat) => seat.playerId).sort(), [...ids].sort());
      if (first.yourSeat !== 0) {
        [p1, p2] = [p2, p1];
        [first, second] = [second, first];
      }
    } else {
      first = await p1.join(ids[0], tableId);
      second = await p2.join(ids[1], tableId);
    }
    if (expectedNode !== undefined) {
      assert.equal(first.nodeId, expectedNode, 'Replacement node did not host new work');
      assert.equal(second.nodeId, expectedNode, 'Replacement node did not host new work');
    }
    assert.equal(first.yourSeat, 0);
    assert.equal(second.yourSeat, 1);
    assert.deepEqual(
      second.seats.map((s) => s.chips),
      [Game.initialChips, Game.initialChips]
    );
    const session1 = await p1.sessionInfo(),
      session2 = await p2.sessionInfo();
    assert.notEqual(session1.sessionId, session2.sessionId);
    if (name === 'table') {
      const rejectedAt = p2.messages.length;
      await p2.connector
        .send({ handNumber: '0', pot: '0', winners: [], hands: [], seats: [] }, HandResult)
        .submit();
      const rejected = await p2.wait<ActionRejected>(PacketNames.actionRejected, rejectedAt);
      assert.equal(rejected.reason, Reasons.packetNotAllowed);
      assert.equal(rejected.retryAfterMs, 0);
      const idleViewAt = p2.messages.length;
      assert.deepEqual(await p2.view(), second);
      const emptyBeforeHand = await p2.wait<HandDealt>(
        PacketNames.handDealt,
        idleViewAt,
        (dealt) => dealt.handNumber === second.handNumber && dealt.cards.length === 0
      );
      assert.deepEqual(emptyBeforeHand.cards, []);
    }
    const start1 = matching ? 0 : p1.messages.length,
      start2 = matching ? 0 : p2.messages.length;
    if (!matching) await p1.connector.send(new StartHandRequest()).submit();
    const [v1, v2, h1, h2] = await Promise.all([
      p1.wait<TableView>(PacketNames.tableView, start1, (v) => v.inHand),
      p2.wait<TableView>(PacketNames.tableView, start2, (v) => v.inHand),
      p1.wait<HandDealt>(PacketNames.handDealt, start1),
      p2.wait<HandDealt>(PacketNames.handDealt, start2)
    ]);
    assert.equal(v1.turnSeat, 0);
    assert.equal(v2.turnSeat, 0);
    assert.equal(h1.handNumber, v1.handNumber);
    assert.equal(h2.handNumber, v2.handNumber);
    assert.equal(h1.cards.length, Game.cardsPerPlayer);
    assert.equal(h2.cards.length, Game.cardsPerPlayer);
    assert.equal(new Set([...h1.cards, ...h2.cards]).size, 4);
    for (const card of [...h1.cards, ...h2.cards])
      assert(Number.isInteger(card) && card >= 0 && card < Game.deckSize);
    if (name === 'table') {
      const index = p2.messages.length;
      await sendBet(p2, v2.handNumber, 50n);
      const rejected = await p2.wait<ActionRejected>(PacketNames.actionRejected, index);
      assert.equal(rejected.reason, Reasons.turn);
      assert.equal(rejected.retryAfterMs, 0);
      assert.deepEqual(await p2.view(), v2);

      const overLimitAt = p1.messages.length;
      await sendBet(p1, v1.handNumber, MaxContractInteger + 1n);
      const overLimit = await p1.wait<ActionRejected>(PacketNames.actionRejected, overLimitAt);
      assert.equal(overLimit.reason, Reasons.integerOutOfRange);
      assert.equal(overLimit.retryAfterMs, 0);
      assert.deepEqual(await p1.view(), v1);

      const invalidAmountAt = p1.messages.length;
      await sendBet(p1, v1.handNumber, Game.initialChips + 1n);
      const invalidAmount = await p1.wait<ActionRejected>(
        PacketNames.actionRejected,
        invalidAmountAt
      );
      assert.equal(invalidAmount.reason, Reasons.amount);
      assert.equal(invalidAmount.retryAfterMs, 0);
      assert.deepEqual(await p1.view(), v1);
    }
    const amount = name === 'table' ? 100n : 10n;
    const bet1 = p1.messages.length,
      bet2 = p2.messages.length;
    await sendBet(p1, v1.handNumber, amount);
    const [b1, b2] = await Promise.all([
      p1.wait<TableView>(PacketNames.tableView, bet1, (v) => v.turnSeat === 1),
      p2.wait<TableView>(PacketNames.tableView, bet2, (v) => v.turnSeat === 1)
    ]);
    if (name === 'reconnect') {
      await p2.close();
      p2 = create('p2-reconnected');
      const mark = p2.messages.length;
      const restored = await p2.join(ids[1], tableId, true);
      identity(b2, restored);
      assert.equal(restored.seats[1].chips, Game.initialChips);
      const rebound = await p2.sessionInfo();
      assert.notEqual(rebound.sessionId, session2.sessionId);
      assert.equal(rebound.actorId, session2.actorId);
      assert.equal(rebound.objectGeneration, session2.objectGeneration);
      assert.deepEqual((await p2.wait<HandDealt>(PacketNames.handDealt, mark)).cards, h2.cards);
    } else if (name === 'update') {
      assert(control, 'The update scenario requires an isolated run.');
      await control.drain(b1.nodeId);
      const mark1 = p1.messages.length,
        mark2 = p2.messages.length;
      const [after1, after2] = await Promise.all([p1.view(), p2.view()]);
      identity(b1, after1);
      identity(b2, after2);
      assert.notEqual(after1.nodeId, b1.nodeId);
      assert.equal(after2.nodeId, after1.nodeId);
      assert.deepEqual((await p1.wait<HandDealt>(PacketNames.handDealt, mark1)).cards, h1.cards);
      assert.deepEqual((await p2.wait<HandDealt>(PacketNames.handDealt, mark2)).cards, h2.cards);
      assert.deepEqual(await p1.sessionInfo(), session1);
      assert.deepEqual(await p2.sessionInfo(), session2);
    }
    privacy(p1, h1.cards);
    for (const client of clients) {
      if (client !== p1 && client.messages.some((m) => m.name === PacketNames.tableView))
        privacy(client, h2.cards);
    }
    const end1 = p1.messages.length,
      end2 = p2.messages.length;
    await sendBet(p2, v2.handNumber, 50n);
    const results = await Promise.all([
      p1.wait<HandResult>(PacketNames.handResult, end1),
      p2.wait<HandResult>(PacketNames.handResult, end2)
    ]);
    assert.deepEqual(results[0], results[1]);
    settlement(results[0], h1, h2, [amount, 50n]);
    for (const client of [p1, p2]) {
      const from = client.messages.length;
      const settled = await client.view();
      assert.deepEqual(settled.seats, results[0].seats);
      assert(settled.seats.every((s) => s.cardCount === 0));
      const emptyHand = await client.wait<HandDealt>(
        PacketNames.handDealt,
        from,
        (dealt) => dealt.handNumber === results[0].handNumber
      );
      assert.deepEqual(emptyHand.cards, []);
    }
    for (const client of clients) {
      if (name === 'match-cancel' && client !== p1 && client !== p2) {
        assert(!client.messages.some((m) => m.name === PacketNames.matchFound));
        assert(!client.messages.some((m) => m.name === PacketNames.handDealt));
        continue;
      }
      let expectedDeals = (name === 'table' && client === p2) || name === 'update' ? 2 : 1;
      if (client === p1 || client === p2) expectedDeals++;
      if (name === 'table') expectedDeals += client === p1 ? 2 : client === p2 ? 1 : 0;
      assert.equal(
        client.messages.filter((m) => m.name === PacketNames.handDealt).length,
        expectedDeals,
        'HandDealt only at hand start or explicit view/reconnect/settlement response'
      );
    }
    assert.equal(p1.disconnects, 0);
    assert.equal(p2.disconnects, 0);
    if (name === 'persist') {
      assert(control, 'The persist scenario requires an isolated run.');
      assert(results[0].seats.every((seat) => seat.chips !== Game.initialChips));
      await Promise.all([p1.close(), p2.close()]);
      await control.restartTables();
      const stale = create('persist-stale');
      await stale.sendJoin(ids[0], tableId, true);
      const rejection = await stale.wait<ActionRejected>(PacketNames.actionRejected, 0);
      assert.equal(rejection.reason, Reasons.seated);
      assert.equal(rejection.retryAfterMs, 0);
      await stale.close();
      let recovered: { client: PlayerClient; view: TableView; session: SessionInfo } | undefined;
      for (const [index, session] of [session1, session2].entries()) {
        const client = create(`persist-reconnected-${index + 1}`);
        const view = await client.join(ids[index], tableId);
        assert.equal(view.yourSeat, index);
        assert.equal(view.seats.length, index + 1);
        const reconnected = await client.sessionInfo();
        assert.equal(reconnected.actorId, session.actorId);
        assert.notEqual(reconnected.objectGeneration, session.objectGeneration);
        assert.equal(view.seats[view.yourSeat].chips, results[0].seats[index].chips);
        if (index === 0) recovered = { client, view, session: reconnected };
      }
      assert(recovered);
      const { client, view, session } = recovered;
      await control.stopTable(view.nodeId);
      const unavailable = await client.connector
        .request(new TableViewRequest())
        .submit<ActionRejected>();
      assert.deepEqual(unavailable, {
        reason: Reasons.actorUnavailable,
        retryAfterMs: 0
      });
      const from = client.messages.length;
      await client.connector.send(new TableViewRequest()).submit();
      const pushedRejection = await client.wait<ActionRejected>(PacketNames.actionRejected, from);
      assert.deepEqual(pushedRejection, {
        reason: Reasons.actorUnavailable,
        retryAfterMs: 0
      });
      assert.deepEqual(await client.sessionInfo(), session);
      assert.equal(client.disconnects, 0);
    }
    if (name === 'update') {
      assert(control, 'The update scenario requires an isolated run.');
      await control.replace(b1.nodeId);
      await scenario('table', endpoint, `${runId}-replacement`, logDir, control, b1.nodeId);
    }
  } catch (error) {
    failures.push(error);
  } finally {
    const results = await Promise.allSettled(clients.map((c) => c.close()));
    for (const result of results) if (result.status === 'rejected') failures.push(result.reason);
  }
  if (failures.length)
    throw new AggregateError(failures, `Scenario ${name} or client cleanup failed`);
}
