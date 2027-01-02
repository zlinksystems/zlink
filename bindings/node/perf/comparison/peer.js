// SPDX-License-Identifier: MPL-2.0
"use strict";

const {
  zlink,
  createContext,
  runtime,
  payloadPattern,
  validateRequest,
  reply,
  print,
  ticks,
  seconds,
} = require("./common");

const WAIT_FOREVER = -1;

function run(mode, size, runId, cellId) {
  const context = createContext();
  const socket = zlink.createRouterSocket(context);
  socket.options.recvTimeout = WAIT_FOREVER;
  socket.options.sendTimeout = WAIT_FOREVER;
  const message = new zlink.Received();
  try {
    socket.bind("tcp://127.0.0.1:*");
    print({ endpoint: socket.options.lastEndpoint, ...runtime() });
    const pattern = payloadPattern(size);
    let phase = "warmup";
    let streams;
    let barrier;
    let measureStart;
    let appliedHwmBytes;
    let cpuStart;
    let total = 0;
    let measured = 0;
    while (socket.recv(message)) {
      const receivedAt = mode === "request" ? ticks() : 0;
      const body = message.singlePartOrThrow().data().toString("utf8");
      if (body.startsWith("!")) {
        const [command, first, second] = body.split(" ");
        if (!message.replyToken || !message.routingId || barrier)
          throw new Error("invalid comparison barrier");
        if (
          command === "!start" &&
          streams === undefined &&
          first === runId &&
          /^[1-9][0-9]*$/.test(second)
        ) {
          streams = Number(second);
          message.reply().message(Buffer.from("OK")).submit();
        } else if (
          streams !== undefined &&
          ((command === "!reset" && phase === "warmup") ||
            (command === "!stop" && phase === "measured")) &&
          /^\d+$/.test(first)
        ) {
          barrier = {
            command,
            total: Number(first),
            route: message.routingId,
            token: message.replyToken,
          };
        } else {
          throw new Error("unexpected comparison barrier");
        }
      } else {
        const request = JSON.parse(body);
        if (
          streams === undefined ||
          (message.replyToken !== null) !== (mode === "request")
        )
          throw new Error("unexpected workload operation kind");
        validateRequest(request, runId, cellId, phase, streams, pattern);
        total++;
        if (phase === "measured") measured++;
        if (mode === "request")
          message
            .reply()
            .message(Buffer.from(JSON.stringify(reply(request, receivedAt))))
            .submit();
      }
      if (!barrier) continue;
      if (total > barrier.total)
        throw new Error(
          "target validated more operations than source submitted",
        );
      if (total !== barrier.total) continue;
      socket
        .reply(barrier.route, barrier.token)
        .message(Buffer.from("OK"))
        .submit();
      if (barrier.command === "!stop") {
        const elapsed = seconds(ticks() - measureStart);
        const cpu = process.cpuUsage(cpuStart);
        const bytes = measured * size;
        print({
          peerMeasurementSeconds: elapsed,
          peerCpuCores: (cpu.user + cpu.system) / 1e6 / elapsed,
          sendHwmBytes: Number(socket.options.sendHwm),
          appliedHwmBytes,
          peerFramesReceived: measured,
          peerFramesTotal: total,
          peerBytesReceived: bytes,
          peerFramesPerSecond: measured / elapsed,
          peerBytesPerSecond: bytes / elapsed,
        });
        return;
      }
      phase = "measured";
      measureStart = ticks();
      appliedHwmBytes = Number(
        context.getCoreHwmBudgetSnapshot().totalAppliedHwmBytes,
      );
      cpuStart = process.cpuUsage();
      barrier = undefined;
    }
    throw new Error("target receive ended before stop");
  } finally {
    message.close();
    socket.close();
    context.close();
  }
}

try {
  const args = process.argv.slice(2);
  if (args.length !== 4 || !args[2].trim() || !args[3].trim())
    throw new Error("expected target workload arguments with run and cell IDs");
  run(...args);
} catch (error) {
  console.error(error);
  process.exitCode = 1;
}
