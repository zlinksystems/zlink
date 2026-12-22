// SPDX-License-Identifier: MPL-2.0
"use strict";

const { readFileSync, writeSync } = require("node:fs");
const zlink = require("../../dist/index.js");

const identityKeys = [
  "runId",
  "cellId",
  "resetSeq",
  "phase",
  "clientId",
  "sequence",
  "correlationId",
];
const clockDomainId = "binding-node-monotonic";
const ticks = () => process.hrtime.bigint();
const seconds = (ns) => Number(ns) / 1e9;

function createContext() {
  const context = zlink.createContext();
  context.options.coreHwmProfile = zlink.AutoHwmProfile.Balanced;
  return context;
}

function runtime() {
  const core = new Set(
    readFileSync("/proc/self/maps", "utf8")
      .split("\n")
      .map((line) => line.trim().split(/\s+/).at(-1))
      .filter((file) => /\/libzlink\.so/.test(file)),
  );
  if (core.size !== 1) throw new Error("expected one loaded Core library");
  return {
    loadedCoreFile: core.values().next().value,
    loadedBindingFile: Object.keys(require.cache).find((file) =>
      file.endsWith("/zlink.node"),
    ),
  };
}

function payloadPattern(size) {
  return Buffer.from(
    Array.from(
      { length: size },
      (_, i) => (31 * i + 17 * Math.floor(i / 251) + 29) % 256,
    ),
  ).toString("base64");
}

function identity(runId, cellId, phase, clientId, sequence) {
  return {
    runId,
    cellId,
    resetSeq: phase === "warmup" ? "0" : "1",
    phase,
    clientId,
    sequence,
    correlationId: [cellId, phase, clientId, sequence].join("/"),
  };
}

function streamRequest(runId, cellId, clientId, payload) {
  return {
    ...identity(runId, cellId, "warmup", clientId, "0"),
    sentTicks: "0",
    clockDomainId,
    returnSpotId: null,
    returnChannel: null,
    payload,
  };
}

function setPhase(message, phase) {
  message.phase = phase;
  message.resetSeq = phase === "warmup" ? "0" : "1";
}

function encodeOperation(message, sequence, sentTicks) {
  message.sequence = String(sequence);
  message.correlationId = `${message.cellId}/${message.phase}/${message.clientId}/${message.sequence}`;
  message.sentTicks = String(sentTicks);
  return JSON.stringify(message);
}

function validateIdentity(
  expected,
  actual,
  sequence = expected.sequence,
  correlationId = expected.correlationId,
) {
  for (const key of identityKeys) {
    const expectedValue =
      key === "sequence"
        ? sequence
        : key === "correlationId"
          ? correlationId
          : expected[key];
    if (expectedValue !== actual[key])
      throw new Error("echo " + key + " mismatch");
  }
}

function validTicks(text) {
  if (typeof text !== "string" || !/^(0|-?[1-9][0-9]*)$/.test(text))
    return false;
  const ticks = BigInt(text);
  return BigInt.asIntN(64, ticks) === ticks;
}

function validateRequest(request, runId, cellId, phase, streams, payload) {
  const { clientId, sequence } = request;
  if (
    !Number.isInteger(clientId) ||
    clientId < 0 ||
    clientId >= streams ||
    typeof sequence !== "string" ||
    !/^[1-9][0-9]*$/.test(sequence) ||
    BigInt(sequence) > 0xffffffffffffffffn
  )
    throw new Error("invalid stream identity");
  if (
    request.runId !== runId ||
    request.cellId !== cellId ||
    request.resetSeq !== (phase === "warmup" ? "0" : "1") ||
    request.phase !== phase ||
    request.correlationId !== `${cellId}/${phase}/${clientId}/${sequence}`
  )
    throw new Error("invalid request identity");
  if (
    request.payload !== payload ||
    !validTicks(request.sentTicks) ||
    typeof request.clockDomainId !== "string" ||
    !request.clockDomainId ||
    request.returnSpotId !== null ||
    request.returnChannel !== null
  )
    throw new Error("invalid request payload or fields");
}

function reply(request, receivedTicks) {
  const result = Object.fromEntries(
    identityKeys.map((key) => [key, request[key]]),
  );
  return {
    ...result,
    payload: request.payload,
    receivedTicks: String(receivedTicks),
    clockDomainId,
  };
}

function startRequest(socket, body, timeout) {
  const pending = socket
    .request()
    .message(Buffer.from(body))
    .timeout(timeout)
    .submit();
  const reply = pending.reply.then((parts) => {
    try {
      if (parts.length !== 1) throw new Error("expected one reply part");
      return parts[0].data().toString("utf8");
    } finally {
      for (const part of parts) part.close();
    }
  });
  return { admitted: pending.admitted, reply };
}

async function request(socket, body, timeout) {
  const pending = startRequest(socket, body, timeout);
  const [, text] = await Promise.all([pending.admitted, pending.reply]);
  return text;
}

function print(record) {
  writeSync(1, JSON.stringify(record) + "\n");
}

module.exports = {
  zlink,
  createContext,
  runtime,
  payloadPattern,
  identity,
  streamRequest,
  setPhase,
  encodeOperation,
  validateIdentity,
  validateRequest,
  reply,
  validTicks,
  startRequest,
  request,
  print,
  clockDomainId,
  ticks,
  seconds,
};
