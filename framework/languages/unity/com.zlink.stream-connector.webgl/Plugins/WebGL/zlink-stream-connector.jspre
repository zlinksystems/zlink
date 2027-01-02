// GENERATED FILE - DO NOT EDIT.
// Produced by framework/languages/node/scripts/sync-unity-webgl-package.mjs from
// @zlink-systems/stream-connector (package root, IIFE build).
// Package version: 0.36.0
//
// This is the same TypeScript connector the npm package root ships. The UPM
// adapter adds no wire runtime of its own (stream-connector spec 32 section 11).

"use strict";
var ZlinkStreamConnectorBundle = (() => {
  var __defProp = Object.defineProperty;
  var __getOwnPropDesc = Object.getOwnPropertyDescriptor;
  var __getOwnPropNames = Object.getOwnPropertyNames;
  var __hasOwnProp = Object.prototype.hasOwnProperty;
  var __defNormalProp = (obj, key, value) => key in obj ? __defProp(obj, key, { enumerable: true, configurable: true, writable: true, value }) : obj[key] = value;
  var __export = (target, all) => {
    for (var name in all)
      __defProp(target, name, { get: all[name], enumerable: true });
  };
  var __copyProps = (to, from, except, desc) => {
    if (from && typeof from === "object" || typeof from === "function") {
      for (let key of __getOwnPropNames(from))
        if (!__hasOwnProp.call(to, key) && key !== except)
          __defProp(to, key, { get: () => from[key], enumerable: !(desc = __getOwnPropDesc(from, key)) || desc.enumerable });
    }
    return to;
  };
  var __toCommonJS = (mod) => __copyProps(__defProp({}, "__esModule", { value: true }), mod);
  var __publicField = (obj, key, value) => __defNormalProp(obj, typeof key !== "symbol" ? key + "" : key, value);

  // packages/stream-connector/src/index.ts
  var index_exports = {};
  __export(index_exports, {
    ZlinkStreamCodec: () => ZlinkStreamCodec,
    ZlinkStreamCompression: () => ZlinkStreamCompression,
    ZlinkStreamConnectionState: () => ZlinkStreamConnectionState,
    ZlinkStreamDispatchMode: () => ZlinkStreamDispatchMode,
    ZlinkStreamErrorCode: () => ZlinkStreamErrorCode,
    ZlinkStreamException: () => ZlinkStreamException,
    ZlinkStreamHeaderFlags: () => ZlinkStreamHeaderFlags,
    ZlinkStreamMessageKind: () => ZlinkStreamMessageKind,
    ZlinkStreamMetadataMap: () => ZlinkStreamMetadataMap,
    ZlinkStreamTransport: () => ZlinkStreamTransport,
    fromJson: () => fromJson,
    toJson: () => toJson,
    validateMetadataKey: () => validateMetadataKey,
    zlinkStreamAssert: () => zlinkStreamAssert,
    zlinkStreamConnectorFactory: () => zlinkStreamConnectorFactory,
    zlinkStreamJsonCodec: () => zlinkStreamJsonCodec,
    zlinkStreamJsonCodecName: () => zlinkStreamJsonCodecName
  });

  // packages/stream-wire/src/lz4-pickle.ts
  var LZ4_MIN_MATCH_LENGTH = 4;
  var LZ4_MATCH_OFFSET_BYTES = 2;
  var LZ4_EXTENDED_LENGTH_NIBBLE = 15;
  var LZ4_EXTENDED_LENGTH_BYTE = 255;
  function lz4PickleUncompressed(payload) {
    if (payload.length === 0) {
      return new Uint8Array();
    }
    const pickled = new Uint8Array(payload.length + 1);
    pickled[0] = 0;
    pickled.set(payload, 1);
    return pickled;
  }
  function readLz4Pickle(payload) {
    const header = payload[0];
    if ((header & 7) !== 0) {
      throw new Error("Unexpected LZ4 pickle version.");
    }
    const sizeOfDiff = decodeDiffSize(header >>> 6 & 3);
    const dataOffset = 1 + sizeOfDiff;
    if (payload.length < dataOffset) {
      throw new Error("LZ4 pickle header is incomplete.");
    }
    const data = payload.subarray(dataOffset);
    const resultDiff = sizeOfDiff === 0 ? 0 : readLittleEndian(payload, 1, sizeOfDiff);
    return { data, resultDiff, resultLength: data.length + resultDiff };
  }
  function lz4UnpicklePayload(payload, maxSize) {
    const maxDecompressedSize = maxSize != null ? maxSize : Infinity;
    if (payload.length === 0) {
      return new Uint8Array();
    }
    const { data, resultDiff, resultLength } = readLz4Pickle(payload);
    if (resultLength > maxDecompressedSize) {
      throw new Error("LZ4 decoded payload exceeds maximum stream payload size.");
    }
    if (resultDiff === 0) {
      return data.slice();
    }
    return decodeLz4Block(data, resultLength);
  }
  function decodeDiffSize(encoded) {
    return encoded === 3 ? 4 : encoded;
  }
  function readLittleEndian(source, offset, size) {
    if (size === 1) {
      return source[offset];
    }
    if (size === 2) {
      return source[offset] | source[offset + 1] << 8;
    }
    if (size === 4) {
      return source[offset] | source[offset + 1] << 8 | source[offset + 2] << 16 | source[offset + 3] * 16777216;
    }
    throw new Error(`Unexpected LZ4 pickle field size: ${size}`);
  }
  function decodeLz4Block(source, resultLength) {
    const target = new Uint8Array(resultLength);
    let sourceOffset = 0;
    let targetOffset = 0;
    while (sourceOffset < source.length) {
      const token = source[sourceOffset++];
      const literalLength = readLz4Length(source, token >>> 4, () => sourceOffset++);
      if (source.length - sourceOffset < literalLength) {
        throw new Error("LZ4 literal run is incomplete.");
      }
      if (target.length - targetOffset < literalLength) {
        throw new Error("LZ4 literal run exceeds output size.");
      }
      target.set(source.subarray(sourceOffset, sourceOffset + literalLength), targetOffset);
      sourceOffset += literalLength;
      targetOffset += literalLength;
      if (sourceOffset >= source.length) {
        break;
      }
      if (source.length - sourceOffset < LZ4_MATCH_OFFSET_BYTES) {
        throw new Error("LZ4 match offset is incomplete.");
      }
      const matchOffset = source[sourceOffset] | source[sourceOffset + 1] << 8;
      sourceOffset += LZ4_MATCH_OFFSET_BYTES;
      if (matchOffset === 0 || matchOffset > targetOffset) {
        throw new Error("LZ4 match offset is invalid.");
      }
      const matchLength = readLz4Length(source, token & 15, () => sourceOffset++) + LZ4_MIN_MATCH_LENGTH;
      if (target.length - targetOffset < matchLength) {
        throw new Error("LZ4 match run exceeds output size.");
      }
      for (let index = 0; index < matchLength; index += 1) {
        target[targetOffset + index] = target[targetOffset - matchOffset + index];
      }
      targetOffset += matchLength;
    }
    if (targetOffset !== resultLength) {
      throw new Error("LZ4 decoded length does not match pickle header.");
    }
    return target;
  }
  function readLz4Length(source, nibble, nextOffset) {
    let length = nibble;
    if (length !== LZ4_EXTENDED_LENGTH_NIBBLE) {
      return length;
    }
    for (; ; ) {
      const offset = nextOffset();
      if (offset >= source.length) {
        throw new Error("LZ4 extended length is incomplete.");
      }
      const value = source[offset];
      length += value;
      if (value !== LZ4_EXTENDED_LENGTH_BYTE) {
        return length;
      }
    }
  }

  // packages/stream-wire/src/internal/utf8.ts
  var STRING_CHUNK_UNITS = 4096;
  var REPLACEMENT_CHARACTER = 65533;
  var ManagedUtf8Decoder = class {
    constructor(_label, options) {
      __publicField(this, "fatal");
      __publicField(this, "ignoreBOM");
      this.fatal = (options == null ? void 0 : options.fatal) === true;
      this.ignoreBOM = (options == null ? void 0 : options.ignoreBOM) === true;
    }
    decode(bytes) {
      const length = bytes.length;
      let index = !this.ignoreBOM && bytes[0] === 239 && bytes[1] === 187 && bytes[2] === 191 ? 3 : 0;
      let text = "";
      let units = [];
      while (index < length) {
        const lead = bytes[index++];
        if (lead < 128) {
          units.push(lead);
        } else {
          let needed = 0;
          let codePoint = 0;
          let lower = 128;
          let upper = 191;
          if (lead >= 194 && lead <= 223) {
            needed = 1;
            codePoint = lead & 31;
          } else if (lead >= 224 && lead <= 239) {
            needed = 2;
            codePoint = lead & 15;
            if (lead === 224) lower = 160;
            else if (lead === 237) upper = 159;
          } else if (lead >= 240 && lead <= 244) {
            needed = 3;
            codePoint = lead & 7;
            if (lead === 240) lower = 144;
            else if (lead === 244) upper = 143;
          }
          let valid = needed > 0;
          for (; needed > 0; needed -= 1) {
            const next = index < length ? bytes[index] : 0;
            if (next < lower || next > upper) {
              valid = false;
              break;
            }
            codePoint = codePoint << 6 | next & 63;
            lower = 128;
            upper = 191;
            index += 1;
          }
          if (!valid) {
            if (this.fatal) throw new TypeError("The encoded data was not valid UTF-8.");
            units.push(REPLACEMENT_CHARACTER);
          } else if (codePoint < 65536) {
            units.push(codePoint);
          } else {
            codePoint -= 65536;
            units.push(55296 | codePoint >>> 10, 56320 | codePoint & 1023);
          }
        }
        if (units.length >= STRING_CHUNK_UNITS) {
          text += String.fromCharCode.apply(null, units);
          units = [];
        }
      }
      return text + String.fromCharCode.apply(null, units);
    }
  };
  var PlatformTextDecoder = selectTextDecoder(
    globalThis.TextDecoder
  );
  function selectTextDecoder(candidate) {
    return candidate !== void 0 && conforms(candidate) ? candidate : ManagedUtf8Decoder;
  }
  function conforms(candidate) {
    try {
      const probe = new Uint8Array([
        122,
        239,
        187,
        191,
        240,
        159,
        152,
        65,
        237,
        160,
        128,
        192,
        128,
        240,
        159,
        152,
        128
      ]).subarray(1);
      const decoded = "\uFFFDA\uFFFD\uFFFD\uFFFD\uFFFD\uFFFD\u{1F600}";
      return [
        void 0,
        { ignoreBOM: true },
        { fatal: true },
        { fatal: true, ignoreBOM: true }
      ].every((options) => {
        const decoder2 = new candidate("utf-8", options);
        const mark = (options == null ? void 0 : options.ignoreBOM) === true ? "\uFEFF" : "";
        if ((options == null ? void 0 : options.fatal) !== true) return decoder2.decode(probe) === mark + decoded;
        return rejects(decoder2, [226, 130]) && rejects(decoder2, [237, 160, 128]) && rejects(decoder2, [192, 128]) && decoder2.decode(new Uint8Array([239, 187, 191, 226, 130, 172])) === `${mark}\u20AC`;
      });
    } catch {
      return false;
    }
  }
  function rejects(decoder2, bytes) {
    try {
      decoder2.decode(new Uint8Array(bytes));
      return false;
    } catch {
      return true;
    }
  }

  // packages/stream-wire/src/index.ts
  var ZlinkStreamCodec = /* @__PURE__ */ ((ZlinkStreamCodec3) => {
    ZlinkStreamCodec3[ZlinkStreamCodec3["Raw"] = 0] = "Raw";
    ZlinkStreamCodec3[ZlinkStreamCodec3["Json"] = 1] = "Json";
    ZlinkStreamCodec3[ZlinkStreamCodec3["MessagePack"] = 2] = "MessagePack";
    ZlinkStreamCodec3[ZlinkStreamCodec3["Protobuf"] = 3] = "Protobuf";
    return ZlinkStreamCodec3;
  })(ZlinkStreamCodec || {});
  var ZlinkStreamMessageKind = /* @__PURE__ */ ((ZlinkStreamMessageKind2) => {
    ZlinkStreamMessageKind2[ZlinkStreamMessageKind2["Send"] = 1] = "Send";
    ZlinkStreamMessageKind2[ZlinkStreamMessageKind2["Request"] = 2] = "Request";
    ZlinkStreamMessageKind2[ZlinkStreamMessageKind2["Response"] = 3] = "Response";
    ZlinkStreamMessageKind2[ZlinkStreamMessageKind2["Error"] = 4] = "Error";
    ZlinkStreamMessageKind2[ZlinkStreamMessageKind2["Control"] = 5] = "Control";
    ZlinkStreamMessageKind2[ZlinkStreamMessageKind2["Unreliable"] = 6] = "Unreliable";
    return ZlinkStreamMessageKind2;
  })(ZlinkStreamMessageKind || {});
  var ZlinkStreamHeaderFlags = /* @__PURE__ */ ((ZlinkStreamHeaderFlags2) => {
    ZlinkStreamHeaderFlags2[ZlinkStreamHeaderFlags2["None"] = 0] = "None";
    ZlinkStreamHeaderFlags2[ZlinkStreamHeaderFlags2["HasRequestSeq"] = 1] = "HasRequestSeq";
    ZlinkStreamHeaderFlags2[ZlinkStreamHeaderFlags2["HasMetadata"] = 2] = "HasMetadata";
    ZlinkStreamHeaderFlags2[ZlinkStreamHeaderFlags2["PayloadCompressed"] = 4] = "PayloadCompressed";
    ZlinkStreamHeaderFlags2[ZlinkStreamHeaderFlags2["HasCorrelationId"] = 8] = "HasCorrelationId";
    ZlinkStreamHeaderFlags2[ZlinkStreamHeaderFlags2["HasFlowId"] = 16] = "HasFlowId";
    ZlinkStreamHeaderFlags2[ZlinkStreamHeaderFlags2["HasActorSlot"] = 32] = "HasActorSlot";
    return ZlinkStreamHeaderFlags2;
  })(ZlinkStreamHeaderFlags || {});
  var ZlinkStreamCloseReasonCode = /* @__PURE__ */ ((ZlinkStreamCloseReasonCode2) => {
    ZlinkStreamCloseReasonCode2[ZlinkStreamCloseReasonCode2["ClientClose"] = 1] = "ClientClose";
    ZlinkStreamCloseReasonCode2[ZlinkStreamCloseReasonCode2["IdleTimeout"] = 2] = "IdleTimeout";
    ZlinkStreamCloseReasonCode2[ZlinkStreamCloseReasonCode2["HeartbeatTimeout"] = 3] = "HeartbeatTimeout";
    ZlinkStreamCloseReasonCode2[ZlinkStreamCloseReasonCode2["ServerDrain"] = 4] = "ServerDrain";
    ZlinkStreamCloseReasonCode2[ZlinkStreamCloseReasonCode2["ProtocolError"] = 5] = "ProtocolError";
    ZlinkStreamCloseReasonCode2[ZlinkStreamCloseReasonCode2["TransportError"] = 6] = "TransportError";
    return ZlinkStreamCloseReasonCode2;
  })(ZlinkStreamCloseReasonCode || {});
  var unicodeWhiteSpaceOnly = /^\p{White_Space}*$/u;
  var utf8Encoder = new TextEncoder();
  var utf8Decoder = new PlatformTextDecoder();
  var controlTextDecoder = new PlatformTextDecoder("utf-8", { fatal: true });
  var validMessageKinds = new Set(
    Object.values(ZlinkStreamMessageKind).filter((value) => typeof value === "number")
  );
  var validCodecs = new Set(
    Object.values(ZlinkStreamCodec).filter((value) => typeof value === "number")
  );
  function isStreamWireMessageKind(value) {
    return validMessageKinds.has(value);
  }
  function isStreamWireCodec(value) {
    return validCodecs.has(value);
  }
  function validateHeaderKindAndControl(kind, codec, flags) {
    if (!isStreamWireMessageKind(kind)) {
      throw new Error("Unknown stream message kind.");
    }
    if (!isStreamWireCodec(codec)) {
      throw new Error("Unknown stream codec.");
    }
    if (kind === 5 /* Control */ && (codec !== 0 /* Raw */ || flags !== 0 /* None */)) {
      throw new Error("Control packet must use raw codec and must not contain flags.");
    }
  }
  var UTF8_TWO_BYTE_MIN = 128;
  var UTF8_THREE_BYTE_MIN = 2048;
  var UTF16_HIGH_SURROGATE_MIN = 55296;
  var UTF16_HIGH_SURROGATE_MAX = 56319;
  var UTF16_LOW_SURROGATE_MIN = 56320;
  var UTF16_LOW_SURROGATE_MAX = 57343;
  var UINT8_MAX = 255;
  var UINT16_MAX = 65535;
  var UINT16_BYTES = 2;
  var UINT32_BYTES = 4;
  var UINT64_BYTES = 8;
  var UINT64_MAX = 0xffffffffffffffffn;
  var UINT32_MAX = 4294967295;
  var ZLINK_STREAM_FRAME_PREFIX_BYTES = UINT16_BYTES + UINT32_BYTES;
  var UNRELIABLE_FIELDS_BYTES = 1 + UINT16_BYTES;
  var ZLINK_STREAM_MAX_PACKET_NAME_BYTES = UINT8_MAX;
  var ZLINK_STREAM_MAX_METADATA_BYTES = 1024;
  var FLOW_ID_BYTES = 36;
  var FLOW_FIELDS_BYTES = FLOW_ID_BYTES + 1;
  var HEADER_MIN_BYTES = 5;
  var HEADER_FLAG_MASK = 1 /* HasRequestSeq */ | 2 /* HasMetadata */ | 4 /* PayloadCompressed */ | 8 /* HasCorrelationId */ | 16 /* HasFlowId */ | 32 /* HasActorSlot */;
  var CONTROL_PAYLOAD_VERSION = 1;
  var ACTOR_SLOT_OFFSET = 1;
  var ACTOR_ID_LENGTH_OFFSET = ACTOR_SLOT_OFFSET + UINT16_BYTES;
  var ACTOR_BOUND_PREFIX_BYTES = ACTOR_ID_LENGTH_OFFSET + 1;
  var ACTOR_GENERATION_OFFSET = ACTOR_SLOT_OFFSET + UINT16_BYTES;
  var ACTOR_GENERATION_BYTES = ACTOR_GENERATION_OFFSET + UINT16_BYTES;
  var ACTOR_UNBOUND_BYTES = ACTOR_SLOT_OFFSET + UINT16_BYTES;
  var CLOSING_DIAGNOSTIC_LENGTH_OFFSET = 2;
  var CLOSING_PREFIX_BYTES = CLOSING_DIAGNOSTIC_LENGTH_OFFSET + UINT16_BYTES;
  var MAX_CLOSING_DIAGNOSTIC_BYTES = 512;
  function decodeStreamWireActorBoundPayload(payload) {
    if (payload.length < ACTOR_BOUND_PREFIX_BYTES + 1 || payload[0] !== CONTROL_PAYLOAD_VERSION) {
      throw new Error("Actor bound payload is invalid.");
    }
    const slot = readUInt16BE(payload, ACTOR_SLOT_OFFSET);
    const idLength = payload[ACTOR_ID_LENGTH_OFFSET];
    if (slot === 0 || idLength === 0 || payload.length !== ACTOR_BOUND_PREFIX_BYTES + idLength) {
      throw new Error("Actor bound payload is invalid.");
    }
    try {
      return { slot, actorId: decodeControlText(payload.subarray(ACTOR_BOUND_PREFIX_BYTES)) };
    } catch (cause) {
      throw new Error("Actor id is not valid UTF-8.", { cause });
    }
  }
  function decodeStreamWireActorGenerationPayload(payload) {
    if (payload.length !== ACTOR_GENERATION_BYTES || payload[0] !== CONTROL_PAYLOAD_VERSION) {
      throw new Error("Actor generation payload is invalid.");
    }
    const slot = readUInt16BE(payload, ACTOR_SLOT_OFFSET);
    const generation = readUInt16BE(payload, ACTOR_GENERATION_OFFSET);
    if (slot === 0 || generation === 0) throw new Error("Actor generation payload is invalid.");
    return { slot, generation };
  }
  function decodeStreamWireActorUnboundPayload(payload) {
    if (payload.length !== ACTOR_UNBOUND_BYTES || payload[0] !== CONTROL_PAYLOAD_VERSION) {
      throw new Error("Actor unbound payload is invalid.");
    }
    return readUInt16BE(payload, ACTOR_SLOT_OFFSET);
  }
  function decodeStreamWireSessionClosing(payload) {
    if (payload.length < CLOSING_PREFIX_BYTES || payload[0] !== CONTROL_PAYLOAD_VERSION) {
      throw new Error("Unsupported session-closing version.");
    }
    const closeReason = ZlinkStreamCloseReasonCode[payload[1]];
    if (closeReason === void 0) throw new Error("Unknown session-closing reason.");
    const length = readUInt16BE(payload, CLOSING_DIAGNOSTIC_LENGTH_OFFSET);
    if (length > MAX_CLOSING_DIAGNOSTIC_BYTES || payload.length !== CLOSING_PREFIX_BYTES + length) {
      throw new Error("Invalid session-closing diagnostic length.");
    }
    const diagnostic = length === 0 ? void 0 : decodeControlText(payload.subarray(CLOSING_PREFIX_BYTES));
    return { closeReason, diagnostic };
  }
  function decodeControlText(value) {
    return controlTextDecoder.decode(value);
  }
  function splitStreamWireFrames(chunk) {
    if (chunk.length === 0) throw new Error("Stream frame prefix is incomplete.");
    const frames = [];
    let offset = 0;
    while (offset < chunk.length) {
      const remaining = chunk.length - offset;
      if (remaining < ZLINK_STREAM_FRAME_PREFIX_BYTES) {
        throw new Error("Stream frame prefix is incomplete.");
      }
      const headerLength = readUInt16BE(chunk, offset);
      const payloadLength = readUInt32BE(chunk, offset + UINT16_BYTES);
      const frameLength = ZLINK_STREAM_FRAME_PREFIX_BYTES + headerLength + payloadLength;
      if (frameLength > remaining) throw new Error("Frame length does not match prefix.");
      frames.push(chunk.subarray(offset, offset + frameLength));
      offset += frameLength;
    }
    return frames;
  }
  var ZLINK_STREAM_RESERVED_PACKET_NAME_PREFIX = "$zlink.";
  var ZlinkStreamControlPacket = Object.freeze({
    HeartbeatPing: `${ZLINK_STREAM_RESERVED_PACKET_NAME_PREFIX}heartbeat.ping`,
    HeartbeatPong: `${ZLINK_STREAM_RESERVED_PACKET_NAME_PREFIX}heartbeat.pong`,
    ActorBound: `${ZLINK_STREAM_RESERVED_PACKET_NAME_PREFIX}actor.bound`,
    ActorGeneration: `${ZLINK_STREAM_RESERVED_PACKET_NAME_PREFIX}actor.generation`,
    ActorUnbound: `${ZLINK_STREAM_RESERVED_PACKET_NAME_PREFIX}actor.unbound`,
    SessionClosing: "session-closing"
  });
  var ZlinkStreamContentType = Object.freeze({
    Raw: "application/octet-stream",
    Json: "application/json",
    MessagePack: "application/x-msgpack",
    Protobuf: "application/x-protobuf"
  });
  var contentTypesByCodec = /* @__PURE__ */ new Map([
    [0 /* Raw */, ZlinkStreamContentType.Raw],
    [1 /* Json */, ZlinkStreamContentType.Json],
    [2 /* MessagePack */, ZlinkStreamContentType.MessagePack],
    [3 /* Protobuf */, ZlinkStreamContentType.Protobuf]
  ]);
  var codecsByContentType = new Map(
    Array.from(contentTypesByCodec, ([codec, contentType]) => [contentType, codec])
  );
  var defaultHeaderFlags = {
    hasRequestSeq: 1 /* HasRequestSeq */,
    hasMetadata: 2 /* HasMetadata */,
    hasCorrelationId: 8 /* HasCorrelationId */,
    hasFlowId: 16 /* HasFlowId */,
    hasActorSlot: 32 /* HasActorSlot */
  };
  var ZLINK_STREAM_FORMAT_MARKER = 242;
  function encodeStreamWireFrame(header, payload) {
    if (header.length > UINT16_MAX) {
      throw new Error("Stream header is too large.");
    }
    if (payload.length > UINT32_MAX) {
      throw new Error("Stream payload is too large.");
    }
    const frame = new Uint8Array(ZLINK_STREAM_FRAME_PREFIX_BYTES + header.length + payload.length);
    writeUInt16BE(frame, 0, header.length);
    writeUInt32BE(frame, UINT16_BYTES, payload.length);
    frame.set(header, ZLINK_STREAM_FRAME_PREFIX_BYTES);
    frame.set(payload, ZLINK_STREAM_FRAME_PREFIX_BYTES + header.length);
    return frame;
  }
  function decodeStreamWireFrame(frame) {
    if (frame.length < ZLINK_STREAM_FRAME_PREFIX_BYTES) {
      throw new Error("Stream frame prefix is incomplete.");
    }
    const headerLength = readUInt16BE(frame, 0);
    const payloadLength = readUInt32BE(frame, UINT16_BYTES);
    if (frame.length !== ZLINK_STREAM_FRAME_PREFIX_BYTES + headerLength + payloadLength) {
      throw new Error("Stream frame length does not match prefix.");
    }
    return {
      header: frame.slice(
        ZLINK_STREAM_FRAME_PREFIX_BYTES,
        ZLINK_STREAM_FRAME_PREFIX_BYTES + headerLength
      ),
      payload: frame.slice(ZLINK_STREAM_FRAME_PREFIX_BYTES + headerLength)
    };
  }
  function encodeStreamWireHeader(header, flagOverrides) {
    var _a, _b, _c, _d;
    const flags = flagOverrides != null ? flagOverrides : defaultHeaderFlags;
    const reply = isReplyKind(header.kind);
    const packetName = reply ? "" : header.name;
    const nameBytes = reply ? new Uint8Array() : validateStreamWirePacketName(packetName);
    const hasRequestSeq = header.requestSeq !== void 0;
    const hasMetadata = header.metadata.size > 0;
    const correlationBytes = header.correlationId !== void 0 && header.correlationId.length > 0 ? utf8Encode(header.correlationId) : void 0;
    if (correlationBytes !== void 0 && correlationBytes.length > UINT8_MAX) {
      throw new Error("Stream correlation id is too large.");
    }
    const hasCorrelation = correlationBytes !== void 0;
    const hasFlow = header.flowId !== void 0 || header.flowOrigin !== void 0;
    const hasActorSlot = header.actorSlot !== void 0;
    if (hasFlow && (header.flowId === void 0 || header.flowOrigin === void 0)) {
      throw new Error("Stream flow id and origin must be provided together.");
    }
    if (header.flowId !== void 0) validateFlowId(header.flowId);
    if (header.flowOrigin !== void 0 && ![1, 2, 3, 4].includes(header.flowOrigin)) {
      throw new Error("Stream flow origin is invalid.");
    }
    if (header.actorSlot !== void 0 && (!Number.isInteger(header.actorSlot) || header.actorSlot < 1 || header.actorSlot > UINT16_MAX)) {
      throw new Error("Stream actor slot is invalid.");
    }
    let headerFlags = header.flags;
    headerFlags = hasRequestSeq ? headerFlags | flags.hasRequestSeq : headerFlags & ~flags.hasRequestSeq;
    headerFlags = hasMetadata ? headerFlags | flags.hasMetadata : headerFlags & ~flags.hasMetadata;
    headerFlags = hasCorrelation ? headerFlags | flags.hasCorrelationId : headerFlags & ~flags.hasCorrelationId;
    headerFlags = hasFlow ? headerFlags | flags.hasFlowId : headerFlags & ~flags.hasFlowId;
    headerFlags = hasActorSlot ? headerFlags | flags.hasActorSlot : headerFlags & ~flags.hasActorSlot;
    validateHeaderKindAndControl(header.kind, header.codec, header.flags | headerFlags);
    const unreliable = header.kind === 6 /* Unreliable */;
    if (unreliable) {
      validateUnreliableFields(
        header.flags | headerFlags,
        (_a = header.channel) != null ? _a : 0,
        (_b = header.bindingGeneration) != null ? _b : 0,
        hasRequestSeq,
        hasActorSlot
      );
    }
    const metadataBytes = hasMetadata ? encodeStreamWireMetadata(header.metadata) : new Uint8Array();
    const size = 4 + (unreliable ? UNRELIABLE_FIELDS_BYTES : 0) + (hasRequestSeq ? UINT64_BYTES : 0) + 1 + nameBytes.length + (hasMetadata ? UINT16_BYTES + metadataBytes.length : 0) + (hasCorrelation ? 1 + correlationBytes.length : 0) + (hasFlow ? FLOW_FIELDS_BYTES : 0) + (hasActorSlot ? UINT16_BYTES : 0);
    const buffer = new Uint8Array(size);
    let offset = 0;
    buffer[offset++] = ZLINK_STREAM_FORMAT_MARKER;
    buffer[offset++] = header.kind;
    buffer[offset++] = header.codec;
    buffer[offset++] = headerFlags;
    if (unreliable) {
      buffer[offset++] = (_c = header.channel) != null ? _c : 0;
      writeUInt16BE(buffer, offset, (_d = header.bindingGeneration) != null ? _d : 0);
      offset += UINT16_BYTES;
    }
    if (hasRequestSeq) {
      if (header.requestSeq === 0n) {
        throw new Error("Request sequence must not be zero.");
      }
      writeBigUInt64BE(buffer, offset, header.requestSeq);
      offset += UINT64_BYTES;
    }
    buffer[offset++] = nameBytes.length;
    buffer.set(nameBytes, offset);
    offset += nameBytes.length;
    if (hasMetadata) {
      writeUInt16BE(buffer, offset, metadataBytes.length);
      offset += UINT16_BYTES;
      buffer.set(metadataBytes, offset);
      offset += metadataBytes.length;
    }
    if (hasCorrelation) {
      buffer[offset++] = correlationBytes.length;
      buffer.set(correlationBytes, offset);
      offset += correlationBytes.length;
    }
    if (hasFlow) {
      buffer.set(asciiEncode(header.flowId), offset);
      offset += FLOW_ID_BYTES;
      buffer[offset++] = header.flowOrigin;
    }
    if (hasActorSlot) {
      writeUInt16BE(buffer, offset, header.actorSlot);
    }
    return buffer;
  }
  function decodeStreamWireHeader(header, flagOverrides, includeFlow = true) {
    const flags = flagOverrides != null ? flagOverrides : defaultHeaderFlags;
    let offset = 0;
    if (header.length < HEADER_MIN_BYTES) {
      throw new Error("Stream header is incomplete.");
    }
    if (header[offset++] !== ZLINK_STREAM_FORMAT_MARKER) {
      throw new Error("Stream header format marker is invalid.");
    }
    const kind = header[offset++];
    const codec = header[offset++];
    const headerFlags = header[offset++];
    validateHeaderKindAndControl(kind, codec, headerFlags);
    const hasRequestSeq = (headerFlags & flags.hasRequestSeq) !== 0;
    const hasMetadata = (headerFlags & flags.hasMetadata) !== 0;
    const hasCorrelation = (headerFlags & flags.hasCorrelationId) !== 0;
    const hasFlow = (headerFlags & flags.hasFlowId) !== 0;
    const hasActorSlot = (headerFlags & flags.hasActorSlot) !== 0;
    if ((headerFlags & ~HEADER_FLAG_MASK) !== 0) {
      throw new Error("Unknown mandatory stream header flag.");
    }
    let channel;
    let bindingGeneration;
    if (kind === 6 /* Unreliable */) {
      if (header.length - offset < UNRELIABLE_FIELDS_BYTES) {
        throw new Error("Unreliable channel and generation are incomplete.");
      }
      channel = header[offset++];
      bindingGeneration = readUInt16BE(header, offset);
      offset += UINT16_BYTES;
      validateUnreliableFields(headerFlags, channel, bindingGeneration, hasRequestSeq, hasActorSlot);
    }
    let requestSeq;
    if (hasRequestSeq) {
      if (header.length - offset < UINT64_BYTES) {
        throw new Error("Stream request sequence is incomplete.");
      }
      requestSeq = readBigUInt64BE(header, offset);
      if (requestSeq === 0n) {
        throw new Error("Request sequence must not be zero.");
      }
      offset += UINT64_BYTES;
    }
    if (header.length - offset < 1) {
      throw new Error("Stream packet name length is missing.");
    }
    const nameLength = header[offset++];
    if ((isReplyKind(kind) ? nameLength !== 0 : nameLength === 0) || header.length - offset < nameLength) {
      throw new Error("Stream packet name is invalid.");
    }
    const name = utf8Decode(header.subarray(offset, offset + nameLength));
    offset += nameLength;
    const decodedMetadata = hasMetadata ? decodeStreamWireHeaderMetadata(header, offset) : { metadata: /* @__PURE__ */ new Map(), offset };
    offset = decodedMetadata.offset;
    let correlationId;
    if (hasCorrelation) {
      if (header.length - offset < 1) {
        throw new Error("Stream correlation id is incomplete.");
      }
      const correlationLength = header[offset++];
      if (header.length - offset < correlationLength) {
        throw new Error("Stream correlation id is incomplete.");
      }
      correlationId = utf8Decode(header.subarray(offset, offset + correlationLength));
      offset += correlationLength;
    }
    let flowId;
    let flowOrigin;
    if (hasFlow) {
      if (header.length - offset < FLOW_FIELDS_BYTES) {
        throw new Error("Stream flow fields are incomplete.");
      }
      if (includeFlow) {
        flowId = asciiDecode(header.subarray(offset, offset + FLOW_ID_BYTES));
        validateFlowId(flowId);
      }
      offset += FLOW_ID_BYTES;
      const decodedFlowOrigin = header[offset++];
      if (includeFlow && ![1, 2, 3, 4].includes(decodedFlowOrigin)) {
        throw new Error("Stream flow origin is invalid.");
      }
      flowOrigin = includeFlow ? decodedFlowOrigin : void 0;
    }
    let actorSlot;
    if (hasActorSlot) {
      if (header.length - offset < UINT16_BYTES) {
        throw new Error("Stream actor slot is incomplete.");
      }
      actorSlot = readUInt16BE(header, offset);
      if (actorSlot === 0) {
        throw new Error("Stream actor slot must not be zero.");
      }
      offset += UINT16_BYTES;
    }
    if (offset !== header.length) {
      throw new Error("Stream header has trailing bytes.");
    }
    return {
      kind,
      codec,
      flags: headerFlags,
      requestSeq,
      name,
      metadata: decodedMetadata.metadata,
      correlationId,
      flowId,
      flowOrigin,
      actorSlot,
      channel,
      bindingGeneration
    };
  }
  function validateUnreliableFields(flags, channel, bindingGeneration, hasRequestSeq, hasActorSlot) {
    if (hasRequestSeq || (flags & 4 /* PayloadCompressed */) !== 0) {
      throw new Error("Unreliable packet must not have a request sequence or compression.");
    }
    if (!Number.isInteger(channel) || channel < 0 || channel > UINT8_MAX) {
      throw new Error("Unreliable channel must be an integer from 0 to 255.");
    }
    if (!Number.isInteger(bindingGeneration) || bindingGeneration < 0 || bindingGeneration > UINT16_MAX) {
      throw new Error("Unreliable binding generation must be a 16-bit integer.");
    }
    if (hasActorSlot !== (bindingGeneration !== 0)) {
      throw new Error(
        "Unreliable binding generation must be nonzero exactly when an Actor slot is present."
      );
    }
  }
  function validateFlowId(flowId) {
    if (!/^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/.test(flowId)) {
      throw new Error("Stream flow id must be a lowercase UUIDv7.");
    }
  }
  function asciiEncode(value) {
    return Uint8Array.from(value, (character) => character.charCodeAt(0));
  }
  function asciiDecode(value) {
    if (value.some((byte) => byte > 127)) throw new Error("Stream flow id must be ASCII.");
    return String.fromCharCode(...value);
  }
  function streamWireMetadataSize(metadata) {
    if (metadata.size > UINT8_MAX) {
      throw new Error("Metadata entry count must not exceed 255.");
    }
    let size = 1;
    for (const [key, value] of metadata) {
      const keySize = utf8Size(key);
      const valueSize = utf8Size(value);
      if (keySize === 0 || keySize > UINT8_MAX) {
        throw new Error("Metadata key length is invalid.");
      }
      if (valueSize > UINT16_MAX) {
        throw new Error("Metadata value is too large.");
      }
      size += 1 + keySize + UINT16_BYTES + valueSize;
    }
    return size;
  }
  function encodeStreamWireMetadata(metadata) {
    const buffer = new Uint8Array(streamWireMetadataSize(metadata));
    let offset = 0;
    buffer[offset++] = metadata.size;
    for (const [key, value] of metadata) {
      const keyBytes = utf8Encode(key);
      const valueBytes = utf8Encode(value);
      buffer[offset++] = keyBytes.length;
      buffer.set(keyBytes, offset);
      offset += keyBytes.length;
      writeUInt16BE(buffer, offset, valueBytes.length);
      offset += UINT16_BYTES;
      buffer.set(valueBytes, offset);
      offset += valueBytes.length;
    }
    return buffer;
  }
  function lz4PickleUncompressed2(payload) {
    return lz4PickleUncompressed(payload);
  }
  function lz4UnpicklePayload2(payload, maxDecompressedSize) {
    return lz4UnpicklePayload(payload, maxDecompressedSize != null ? maxDecompressedSize : Infinity);
  }
  function utf8Encode(value) {
    return utf8Encoder.encode(value);
  }
  function utf8Decode(value) {
    return utf8Decoder.decode(value);
  }
  function decodeStreamWireHeaderMetadata(header, offset) {
    if (header.length - offset < UINT16_BYTES) {
      throw new Error("Stream metadata section is incomplete.");
    }
    const metadataLength = readUInt16BE(header, offset);
    offset += UINT16_BYTES;
    if (header.length - offset < metadataLength) {
      throw new Error("Stream metadata payload is incomplete.");
    }
    return decodeStreamWireMetadataAt(header, offset, offset + metadataLength);
  }
  function decodeStreamWireMetadataAt(source, offset, end) {
    if (offset >= end) {
      throw new Error("Stream metadata entry count is missing.");
    }
    const count = source[offset++];
    const metadata = /* @__PURE__ */ new Map();
    for (let index = 0; index < count; index += 1) {
      if (offset >= end) {
        throw new Error("Stream metadata key length is missing.");
      }
      const keyLength = source[offset++];
      if (keyLength === 0 || end - offset < keyLength) {
        throw new Error("Stream metadata key is invalid.");
      }
      const key = utf8Decode(source.subarray(offset, offset + keyLength));
      offset += keyLength;
      if (end - offset < 2) {
        throw new Error("Stream metadata value length is missing.");
      }
      const valueLength = readUInt16BE(source, offset);
      offset += UINT16_BYTES;
      if (end - offset < valueLength) {
        throw new Error("Stream metadata value is incomplete.");
      }
      if (metadata.has(key)) {
        throw new Error("Duplicate metadata key is duplicated.");
      }
      metadata.set(key, utf8Decode(source.subarray(offset, offset + valueLength)));
      offset += valueLength;
    }
    if (offset !== end) {
      throw new Error("Stream metadata payload has trailing bytes.");
    }
    return { metadata, offset };
  }
  function validateStreamWirePacketName(name) {
    const nameBytes = utf8Encode(name);
    if (unicodeWhiteSpaceOnly.test(name) || nameBytes.length > ZLINK_STREAM_MAX_PACKET_NAME_BYTES) {
      throw new Error("Stream packet name is invalid.");
    }
    return nameBytes;
  }
  function isReplyKind(kind) {
    return kind === 3 /* Response */ || kind === 4 /* Error */;
  }
  function writeUInt16BE(buffer, offset, value) {
    buffer[offset] = value >>> 8 & UINT8_MAX;
    buffer[offset + 1] = value & UINT8_MAX;
  }
  function readUInt16BE(buffer, offset) {
    return buffer[offset] << 8 | buffer[offset + 1];
  }
  function readUInt32BE(buffer, offset) {
    return buffer[offset] * 16777216 + (buffer[offset + 1] << 16 | buffer[offset + 2] << 8 | buffer[offset + 3]);
  }
  function writeUInt32BE(buffer, offset, value) {
    buffer[offset] = value >>> 24 & UINT8_MAX;
    buffer[offset + 1] = value >>> 16 & UINT8_MAX;
    buffer[offset + 2] = value >>> 8 & UINT8_MAX;
    buffer[offset + 3] = value & UINT8_MAX;
  }
  function writeBigUInt64BE(buffer, offset, value) {
    for (let index = 7; index >= 0; index -= 1) {
      buffer[offset + index] = Number(value & 0xffn);
      value >>= 8n;
    }
  }
  function readBigUInt64BE(buffer, offset) {
    let value = 0n;
    for (let index = 0; index < 8; index += 1) {
      value = value << 8n | BigInt(buffer[offset + index]);
    }
    return value;
  }
  function utf8Size(value) {
    let size = 0;
    for (let index = 0; index < value.length; index += 1) {
      const code = value.charCodeAt(index);
      if (code < UTF8_TWO_BYTE_MIN) size += 1;
      else if (code < UTF8_THREE_BYTE_MIN) size += 2;
      else if (code >= UTF16_HIGH_SURROGATE_MIN && code <= UTF16_HIGH_SURROGATE_MAX && index + 1 < value.length && value.charCodeAt(index + 1) >= UTF16_LOW_SURROGATE_MIN && value.charCodeAt(index + 1) <= UTF16_LOW_SURROGATE_MAX) {
        size += 4;
        index += 1;
      } else size += 3;
    }
    return size;
  }

  // packages/stream-connector/src/Contracts/ZlinkStreamEnums.ts
  var ZlinkStreamTransport = /* @__PURE__ */ ((ZlinkStreamTransport2) => {
    ZlinkStreamTransport2["WebSocket"] = "webSocket";
    ZlinkStreamTransport2["WebSocketSecure"] = "webSocketSecure";
    return ZlinkStreamTransport2;
  })(ZlinkStreamTransport || {});
  var ZlinkStreamCompression = /* @__PURE__ */ ((ZlinkStreamCompression2) => {
    ZlinkStreamCompression2["None"] = "none";
    ZlinkStreamCompression2["Lz4"] = "lz4";
    return ZlinkStreamCompression2;
  })(ZlinkStreamCompression || {});
  var ZlinkStreamDispatchMode = /* @__PURE__ */ ((ZlinkStreamDispatchMode2) => {
    ZlinkStreamDispatchMode2["Manual"] = "manual";
    ZlinkStreamDispatchMode2["Immediate"] = "immediate";
    return ZlinkStreamDispatchMode2;
  })(ZlinkStreamDispatchMode || {});
  var ZlinkStreamErrorCode = /* @__PURE__ */ ((ZlinkStreamErrorCode2) => {
    ZlinkStreamErrorCode2["Disconnected"] = "disconnected";
    ZlinkStreamErrorCode2["ConfigurationError"] = "configurationError";
    ZlinkStreamErrorCode2["ValidationFailed"] = "validationFailed";
    ZlinkStreamErrorCode2["RequestTimeout"] = "requestTimeout";
    ZlinkStreamErrorCode2["ConnectTimeout"] = "connectTimeout";
    ZlinkStreamErrorCode2["FrameDecodeFailed"] = "frameDecodeFailed";
    ZlinkStreamErrorCode2["SendFailed"] = "sendFailed";
    ZlinkStreamErrorCode2["CompressionFailed"] = "compressionFailed";
    ZlinkStreamErrorCode2["DecompressionFailed"] = "decompressionFailed";
    ZlinkStreamErrorCode2["TlsValidationFailed"] = "tlsValidationFailed";
    ZlinkStreamErrorCode2["UserCallbackFailed"] = "userCallbackFailed";
    ZlinkStreamErrorCode2["RemoteError"] = "remoteError";
    return ZlinkStreamErrorCode2;
  })(ZlinkStreamErrorCode || {});
  var ZlinkStreamConnectionState = /* @__PURE__ */ ((ZlinkStreamConnectionState3) => {
    ZlinkStreamConnectionState3["Created"] = "created";
    ZlinkStreamConnectionState3["Connecting"] = "connecting";
    ZlinkStreamConnectionState3["Connected"] = "connected";
    ZlinkStreamConnectionState3["Reconnecting"] = "reconnecting";
    ZlinkStreamConnectionState3["Disconnected"] = "disconnected";
    ZlinkStreamConnectionState3["Closed"] = "closed";
    return ZlinkStreamConnectionState3;
  })(ZlinkStreamConnectionState || {});

  // packages/stream-connector/src/Contracts/ZlinkStreamModels.ts
  var ZlinkStreamException = class extends Error {
    constructor(error) {
      super(error.message);
      this.error = error;
      this.name = "ZlinkStreamException";
    }
  };

  // packages/stream-connector/src/Contracts/ZlinkStreamMetadata.ts
  var _ZlinkStreamMetadataMap = class _ZlinkStreamMetadataMap {
    constructor(values) {
      this.values = values;
    }
    get count() {
      return this.values.size;
    }
    get(key) {
      return this.values.get(key);
    }
    with(key, value) {
      validateMetadataKey(key);
      const next = new Map(this.values);
      next.set(key, value);
      return new _ZlinkStreamMetadataMap(next);
    }
    withMany(values) {
      const next = new Map(this.values);
      for (const [key, value] of values) {
        validateMetadataKey(key);
        next.set(key, value);
      }
      return new _ZlinkStreamMetadataMap(next);
    }
    static from(values) {
      return _ZlinkStreamMetadataMap.empty.withMany(values);
    }
  };
  __publicField(_ZlinkStreamMetadataMap, "empty", new _ZlinkStreamMetadataMap(/* @__PURE__ */ new Map()));
  var ZlinkStreamMetadataMap = _ZlinkStreamMetadataMap;
  function validateMetadataKey(key) {
    if (key.length === 0) {
      throw new ZlinkStreamException({
        code: "validationFailed" /* ValidationFailed */,
        message: "Metadata key must not be empty."
      });
    }
  }

  // packages/stream-wire/src/internal/json-contract.ts
  var ZLINK_PACKET_JSON_CONTRACTS = Symbol.for("@zlink-systems/framework:packet-json-contracts");
  function isPrototypeKey(name) {
    return name === "__proto__" || name === "prototype" || name === "constructor";
  }

  // packages/stream-wire/src/internal/protobuf-message-type.ts
  function createProtobufMessageTypes(onProbeFailed) {
    const probed = /* @__PURE__ */ new WeakMap();
    function ofValue(value) {
      if (value === null || typeof value !== "object") return void 0;
      const constructor = value.constructor;
      if (constructor === Object || constructor === Array) return void 0;
      const type = ofDeclaredType(constructor);
      return type !== void 0 && value instanceof constructor ? type : void 0;
    }
    function ofDeclaredType(type) {
      if (isProtobufReflectionTypeLike(type)) {
        const constructor = type.ctor;
        return isGeneratedConstructor(constructor, type) ? constructor : void 0;
      }
      return isGeneratedConstructor(type) ? type : void 0;
    }
    function isGeneratedConstructor(value, expectedType) {
      if (typeof value !== "function") return false;
      const candidate = value;
      if (typeof candidate.encode !== "function" || typeof candidate.decode !== "function")
        return false;
      const prototype = value.prototype;
      const generatedType = candidate.$type;
      const linkedReflectionType = isProtobufReflectionTypeLike(generatedType) && generatedType.ctor === value && (expectedType === void 0 || generatedType === expectedType) && prototype !== null && typeof prototype === "object" && Object.prototype.hasOwnProperty.call(prototype, "$type") && prototype.$type === generatedType;
      const ownsCodecMethods = Object.prototype.hasOwnProperty.call(value, "encode") && Object.prototype.hasOwnProperty.call(value, "decode");
      if (linkedReflectionType) return ownsCodecMethods;
      if (expectedType !== void 0) return false;
      return probeStaticType(value, ownsCodecMethods ? candidate.encode : void 0, prototype);
    }
    function probeStaticType(constructor, encode, prototype) {
      const cached = probed.get(constructor);
      if (cached === true || cached === false) return cached;
      if (cached === "probing") {
        throw new TypeError("Protobuf Writer detection cannot re-enter for the same class.");
      }
      let matches = false;
      let reason = "invalid_writer";
      probed.set(constructor, "probing");
      try {
        if (encode !== void 0 && prototype !== null && typeof prototype === "object") {
          const writer = encode.call(constructor, Object.create(prototype));
          if (writer !== null && typeof writer === "object") {
            const candidate = writer;
            matches = typeof candidate.finish === "function" && typeof candidate.uint32 === "function" && typeof candidate.fork === "function" && typeof candidate.ldelim === "function";
          }
        } else {
          reason = "unsupported_class";
        }
      } catch {
        reason = "encode_probe_threw";
      }
      probed.set(constructor, matches);
      if (!matches) onProbeFailed == null ? void 0 : onProbeFailed(constructor, reason);
      return matches;
    }
    return { ofValue, ofDeclaredType };
  }
  var protobufMessageTypes = createProtobufMessageTypes();
  function isProtobufReflectionTypeLike(value) {
    if (value === null || typeof value !== "object") return false;
    const candidate = value;
    return typeof candidate.fields === "object" && typeof candidate.ctor === "function" && typeof candidate.encode === "function" && typeof candidate.decode === "function";
  }
  function rejectProtobufEncode(type, codec = "framework-json-v1") {
    if (type === void 0) return;
    throw new TypeError(
      `${codec} does not accept Protobuf message '${protobufMessageName(type)}'. If it is inside another value, send it as the message itself. If it is the whole value, send it with the Protobuf codec.`
    );
  }
  function rejectProtobufAt(value, codec = "framework-json-v1", types = protobufMessageTypes) {
    if (value === null || typeof value !== "object") return;
    const constructor = value.constructor;
    if (constructor === Object || constructor === Array) return;
    rejectProtobufEncode(types.ofValue(value), codec);
    if (value instanceof Map || value instanceof Set) {
      rejectProtobufInside(value, codec, types);
    }
  }
  function rejectProtobufInside(value, codec = "framework-json-v1", types = protobufMessageTypes, seen = /* @__PURE__ */ new Set()) {
    if (value === null || typeof value !== "object" || ArrayBuffer.isView(value)) return;
    if (seen.has(value)) return;
    seen.add(value);
    if (value instanceof Map) {
      for (const [key, item] of value) {
        rejectProtobufInsideItem(key, codec, types, seen);
        rejectProtobufInsideItem(item, codec, types, seen);
      }
    } else if (value instanceof Set) {
      for (const item of value) {
        rejectProtobufInsideItem(item, codec, types, seen);
      }
    }
    for (const item of Object.values(value)) {
      rejectProtobufInsideItem(item, codec, types, seen);
    }
  }
  function rejectProtobufInsideItem(item, codec, types, seen) {
    rejectProtobufEncode(types.ofValue(item), codec);
    rejectProtobufInside(item, codec, types, seen);
  }
  function rejectProtobufDecode(type, codec = "framework-json-v1", format = "JSON") {
    if (type === void 0) return;
    throw new TypeError(
      `${codec} cannot decode Protobuf message '${protobufMessageName(type)}'. The payload or reply arrived as ${format}; its sender must send the message itself with the Protobuf codec.`
    );
  }
  function protobufMessageName(type) {
    var _a, _b, _c, _d;
    const name = (_d = (_c = (_a = type.$type) == null ? void 0 : _a.fullName) != null ? _c : (_b = type.getTypeUrl) == null ? void 0 : _b.call(type, "")) != null ? _d : type.name;
    return name.replace(/^[./]/u, "");
  }

  // packages/stream-wire/src/internal/framework-json-v1.ts
  var FRAMEWORK_JSON_V1_PROFILE = "framework-json-v1";
  var SIGNED_64_MIN = -(1n << 63n);
  var UNSIGNED_64_MAX = (1n << 64n) - 1n;
  var booleanValueOf = Boolean.prototype.valueOf;
  var apply = Reflect.apply;
  var hasOwn = Object.prototype.hasOwnProperty;
  var lookupGetter = Object.prototype.__lookupGetter__;
  var MAX_PLAIN_JSON_DEPTH = 32;
  var LARGE_OBJECT_PLAIN_THRESHOLD = 24;
  var stringifyFrameworkJsonV1 = createFrameworkJsonV1Stringifier(encodeBase64);
  function createFrameworkJsonV1Stringifier(encodeBytes, primitiveBrands, protobufTypes = protobufMessageTypes) {
    const policy = { encodeBytes, protobufTypes };
    function frameworkJsonV1Replacer(key, item) {
      return frameworkJsonV1Value(this[key], item, policy);
    }
    return function stringifyFrameworkJsonV12(value, schema, replacer) {
      if (value === void 0 || typeof value === "function" || typeof value === "symbol") {
        throw new TypeError("framework-json-v1 payload is not a JSON value.");
      }
      if (schema !== void 0) {
        return primitiveBrands === void 0 ? stringifyAndValidate(value, schema, policy, replacer, frameworkJsonV1Replacer) : stringifyWithSchema(value, schema, policy, replacer, primitiveBrands);
      }
      return stringifyProjectedJson(
        value,
        policy,
        replacer,
        frameworkJsonV1Replacer,
        primitiveBrands
      );
    };
  }
  function stringifyProjectedJson(value, policy, replacer, defaultReplacer, primitiveBrands) {
    if (replacer !== void 0) return stringifyWithReplacer(value, replacer, policy);
    if ((primitiveBrands == null ? void 0 : primitiveBrands.isProxy) !== void 0 && primitiveBrands.isBoxedPrimitive !== void 0) {
      const encoded = serializeProjectedValue(
        value,
        "",
        policy,
        defaultReplacer,
        primitiveBrands,
        []
      );
      if (encoded === void 0)
        throw new TypeError("framework-json-v1 payload is not a JSON value.");
      return encoded;
    }
    return JSON.stringify(value, defaultReplacer);
  }
  function quoteJsonString(value) {
    const len = value.length;
    if (len < 48) {
      for (let i = 0; i < len; i++) {
        const ch = value.charCodeAt(i);
        if (ch < 32 || ch === 34 || ch === 92 || ch >= 55296 && ch <= 57343) {
          return JSON.stringify(value);
        }
      }
      return '"' + value + '"';
    }
    return JSON.stringify(value);
  }
  function rejectCustomToJson(obj, key) {
    const toJson2 = obj.toJSON;
    if (typeof toJson2 === "function") {
      toJson2.call(obj, key);
      throw new TypeError("framework-json-v1 does not implicitly invoke custom toJSON methods.");
    }
  }
  function serializeProjectedValue(value, key, policy, defaultReplacer, primitiveBrands, ancestors) {
    const type = typeof value;
    if (type === "string") return quoteJsonString(value);
    if (type === "number") {
      if (!Number.isFinite(value))
        throw new TypeError("framework-json-v1 only accepts finite JSON numbers.");
      return "" + value;
    }
    if (type === "boolean") return value === true ? "true" : "false";
    if (value === null) return "null";
    if (type === "bigint") {
      const big = value;
      if (big < SIGNED_64_MIN || big > UNSIGNED_64_MAX) {
        throw new RangeError("framework-json-v1 64-bit integer is outside the supported range.");
      }
      return '"' + big.toString(10) + '"';
    }
    if (type === "function") {
      const toJson2 = value.toJSON;
      if (typeof toJson2 === "function") {
        return serializeProjectedValue(
          toJson2.call(value, key),
          key,
          policy,
          defaultReplacer,
          primitiveBrands,
          ancestors
        );
      }
      return void 0;
    }
    if (type !== "object") return void 0;
    const obj = value;
    if (primitiveBrands.isProxy(obj) || primitiveBrands.isBoxedPrimitive(obj)) {
      return JSON.stringify(obj, defaultReplacer);
    }
    if (obj instanceof Uint8Array) {
      if (hasOwn.call(obj, "toJSON")) {
        const toJson2 = obj.toJSON;
        if (typeof toJson2 === "function") toJson2.call(obj, key);
      }
      return quoteJsonString(policy.encodeBytes(obj));
    }
    if (obj instanceof Date)
      throw new TypeError("framework-json-v1 does not implicitly encode Date values.");
    if (isRawJson !== void 0 && isRawJson(obj)) return obj.rawJSON;
    for (let i = 0; i < ancestors.length; i++) {
      if (ancestors[i] === obj) throw new TypeError("Converting circular structure to JSON");
    }
    if (ancestors.length >= MAX_PLAIN_JSON_DEPTH) return JSON.stringify(obj, defaultReplacer);
    const proto = Object.getPrototypeOf(obj);
    if (Array.isArray(obj)) {
      if (proto !== Array.prototype || "toJSON" in Array.prototype || hasOwn.call(obj, "toJSON")) {
        rejectCustomToJson(obj, key);
      }
      ancestors.push(obj);
      const len = obj.length;
      let out2 = "[";
      for (let i = 0; i < len; i++) {
        if (i > 0) out2 += ",";
        const item = obj[i];
        const t = typeof item;
        if (t === "number") {
          if (!Number.isFinite(item))
            throw new TypeError("framework-json-v1 only accepts finite JSON numbers.");
          out2 += item;
        } else if (t === "string") {
          out2 += quoteJsonString(item);
        } else if (t === "boolean") {
          out2 += item === true ? "true" : "false";
        } else if (item === null || t === "undefined" || t === "symbol") {
          out2 += "null";
        } else {
          const elem = serializeProjectedValue(
            item,
            "" + i,
            policy,
            defaultReplacer,
            primitiveBrands,
            ancestors
          );
          out2 += elem != null ? elem : "null";
        }
      }
      ancestors.pop();
      return out2 + "]";
    }
    if (proto !== Object.prototype && proto !== null) {
      rejectProtobufAt(obj, FRAMEWORK_JSON_V1_PROFILE, policy.protobufTypes);
    }
    if (proto === Object.prototype ? "toJSON" in Object.prototype || hasOwn.call(obj, "toJSON") : proto !== null || hasOwn.call(obj, "toJSON")) {
      rejectCustomToJson(obj, key);
    }
    const keys = Object.keys(obj);
    if (keys.length >= LARGE_OBJECT_PLAIN_THRESHOLD && isPlainJsonValue(obj, policy, primitiveBrands, ancestors.length)) {
      return JSON.stringify(obj);
    }
    ancestors.push(obj);
    const record = obj;
    let out = "{";
    let first = true;
    for (let i = 0; i < keys.length; i++) {
      const k = keys[i];
      const item = record[k];
      const t = typeof item;
      if (t === "undefined" || t === "symbol") continue;
      let encoded;
      if (t === "string") encoded = quoteJsonString(item);
      else if (t === "number") {
        if (!Number.isFinite(item))
          throw new TypeError("framework-json-v1 only accepts finite JSON numbers.");
        encoded = "" + item;
      } else if (t === "boolean") encoded = item === true ? "true" : "false";
      else if (item === null) encoded = "null";
      else {
        encoded = serializeProjectedValue(
          item,
          k,
          policy,
          defaultReplacer,
          primitiveBrands,
          ancestors
        );
        if (encoded === void 0) continue;
      }
      if (first) first = false;
      else out += ",";
      out += quoteJsonString(k) + ":" + encoded;
    }
    ancestors.pop();
    return out + "}";
  }
  function isPlainJsonValue(value, policy, primitiveBrands, depth) {
    if (depth > MAX_PLAIN_JSON_DEPTH) return false;
    const type = typeof value;
    if (type === "string" || type === "boolean") return true;
    if (type === "number") return Number.isFinite(value);
    if (value === null) return true;
    if (type !== "object") return false;
    if (lookupGetter === void 0 || (primitiveBrands == null ? void 0 : primitiveBrands.isProxy) === void 0 || primitiveBrands.isBoxedPrimitive === void 0) {
      return false;
    }
    const obj = value;
    if (primitiveBrands.isProxy(obj)) return false;
    const proto = Object.getPrototypeOf(obj);
    if (Array.isArray(obj)) {
      if (proto !== Array.prototype) return false;
      if (lookupGetter.call(obj, "toJSON") !== void 0 || typeof obj.toJSON === "function") {
        return false;
      }
      const len = obj.length;
      for (let i = 0; i < len; i++) {
        if (lookupGetter.call(obj, i) !== void 0) return false;
        if (!isPlainJsonValue(obj[i], policy, primitiveBrands, depth + 1)) return false;
      }
      return true;
    }
    if (proto !== Object.prototype && proto !== null) {
      if (obj instanceof Uint8Array || obj instanceof Date || obj instanceof Map || obj instanceof Set) {
        return false;
      }
      if (policy.protobufTypes.ofValue(obj) !== void 0) return false;
    }
    if (primitiveBrands.isBoxedPrimitive(obj)) return false;
    if (lookupGetter.call(obj, "toJSON") !== void 0 || typeof obj.toJSON === "function") {
      return false;
    }
    const record = obj;
    for (const key in record) {
      if (!hasOwn.call(record, key)) continue;
      if (lookupGetter.call(record, key) !== void 0) return false;
      const item = record[key];
      if (item === void 0 || typeof item === "function" || typeof item === "symbol") continue;
      if (!isPlainJsonValue(item, policy, primitiveBrands, depth + 1)) return false;
    }
    return true;
  }
  function stringifyAndValidate(value, schema, policy, replacer, defaultReplacer) {
    const encoded = stringifyProjectedJson(value, policy, replacer, defaultReplacer);
    visitJsonWireValue(JSON.parse(encoded), schema, "$");
    return encoded;
  }
  function stringifyWithReplacer(value, replacer, policy) {
    return JSON.stringify(value, function(key, item) {
      const transformed = applyReplacer(this, key, item, replacer, policy);
      return frameworkJsonV1Value(transformed, transformed, policy);
    });
  }
  function applyReplacer(holder, key, item, replacer, policy) {
    const transformed = replacer.call(holder, key, item);
    if (transformed === item && typeof item === "object" && item !== null) {
      rejectProtobufEncode(policy.protobufTypes.ofValue(holder[key]));
    }
    return transformed;
  }
  function stringifyWithSchema(value, schema, policy, replacer, primitiveBrands) {
    let frame;
    let error;
    function finishFrame(current) {
      var _a, _b;
      if (((_a = current.schema) == null ? void 0 : _a.type) === "object") {
        for (const name of current.schema.required) {
          if (!current.seen.has(name)) {
            current.error = requiredPropertyError(current.path, name);
            break;
          }
        }
      }
      const parent = current.parent;
      if (parent === void 0) error = current.error;
      else (_b = parent.error) != null ? _b : parent.error = current.error;
      return parent;
    }
    const encoded = JSON.stringify(value, function(key, item) {
      var _a;
      const transformed = replacer === void 0 ? item : applyReplacer(this, key, item, replacer, policy);
      const source = replacer === void 0 ? this[key] : transformed;
      const projected = unboxJsonPrimitive(
        frameworkJsonV1Value(source, transformed, policy),
        primitiveBrands
      );
      while (frame !== void 0 && frame.holder !== this) frame = finishFrame(frame);
      const raw = (isRawJson == null ? void 0 : isRawJson(projected)) === true;
      const omitted = projected === void 0 || typeof projected === "function" || typeof projected === "symbol";
      const holderSchema = frame == null ? void 0 : frame.schema;
      let expected;
      let path = "$";
      let failure;
      let container;
      if (frame === void 0) {
        expected = schema;
      } else if (frame.error === void 0 || (holderSchema == null ? void 0 : holderSchema.type) === "object") {
        switch (holderSchema == null ? void 0 : holderSchema.type) {
          case "array":
            path = `${frame.path}[${key}]`;
            expected = holderSchema.items;
            break;
          case "record":
            if (!omitted) {
              path = `${frame.path}.${key}`;
              expected = holderSchema.values;
            }
            break;
          case "object":
            if (!omitted) {
              frame.seen.add(key);
              if (frame.error === void 0) {
                path = `${frame.path}.${key}`;
                const property = Object.prototype.hasOwnProperty.call(
                  holderSchema.properties,
                  key
                ) ? holderSchema.properties[key] : void 0;
                expected = property;
                if (property === void 0 && holderSchema.additionalProperties === false) {
                  failure = additionalPropertyError(path);
                }
              }
            }
            break;
        }
      }
      if (expected !== void 0) {
        const wireValue = raw ? readRawJsonScalar(projected.rawJSON) : jsonWireValue(projected, omitted);
        try {
          while (expected.type === "nullable" && wireValue !== null) expected = expected.value;
          if (expected.type !== "nullable") validateJsonWireValue(wireValue, expected, path);
          if (expected.type === "array" || expected.type === "record" || expected.type === "object") {
            container = expected;
          }
        } catch (cause) {
          failure = cause;
        }
      }
      if (typeof projected === "object" && projected !== null && !raw) {
        frame = {
          holder: projected,
          parent: frame,
          schema: container,
          path,
          seen: (container == null ? void 0 : container.type) === "object" ? /* @__PURE__ */ new Set() : void 0,
          error: failure
        };
      } else if (frame === void 0) {
        error = failure;
      } else {
        (_a = frame.error) != null ? _a : frame.error = failure;
      }
      return projected;
    });
    if (encoded === void 0) throw new SyntaxError('"undefined" is not valid JSON');
    while (frame !== void 0) frame = finishFrame(frame);
    if (error !== void 0) throw error;
    return encoded;
  }
  var isRawJson = JSON.isRawJSON;
  function unboxJsonPrimitive(value, primitiveBrands) {
    if (value === null || typeof value !== "object" || Array.isArray(value)) return value;
    if (primitiveBrands.isNumberObject(value)) return +value;
    if (primitiveBrands.isStringObject(value)) return String(value);
    if (primitiveBrands.isBooleanObject(value)) return apply(booleanValueOf, value, []);
    return value;
  }
  function jsonWireValue(value, omitted) {
    return omitted || typeof value === "number" && !Number.isFinite(value) ? null : value;
  }
  function readRawJsonScalar(text) {
    switch (text[0]) {
      case '"':
        return JSON.parse(text);
      case "n":
        return null;
      case "t":
        return true;
      case "f":
        return false;
      default:
        return Number(text);
    }
  }
  function frameworkJsonV1Value(source, item, policy) {
    if (typeof source === "number" && !Number.isFinite(source)) {
      throw new TypeError("framework-json-v1 only accepts finite JSON numbers.");
    }
    if (typeof source === "bigint") {
      if (source < SIGNED_64_MIN || source > UNSIGNED_64_MAX) {
        throw new RangeError("framework-json-v1 64-bit integer is outside the supported range.");
      }
      return source.toString(10);
    }
    if (source instanceof Uint8Array) {
      return policy.encodeBytes(source);
    }
    if (source instanceof Date) {
      throw new TypeError("framework-json-v1 does not implicitly encode Date values.");
    }
    if (typeof source === "object" && source !== null) {
      rejectProtobufAt(source, FRAMEWORK_JSON_V1_PROFILE, policy.protobufTypes);
      if (typeof source.toJSON === "function") {
        throw new TypeError("framework-json-v1 does not implicitly invoke custom toJSON methods.");
      }
    }
    return item;
  }
  var DEFAULT_PARSE_OPTIONS = Object.freeze({});
  function parseFrameworkJsonV1(text, options = DEFAULT_PARSE_OPTIONS, schema, reviver, decodeBytes = decodeBase64) {
    if (text.charCodeAt(0) === 65279) {
      throw new SyntaxError("framework-json-v1 does not allow a UTF-8 BOM.");
    }
    if (schema === void 0 && reviver === void 0 && typeof text === "string" && options.onDuplicateProperty === void 0 && (options.rejectPropertyName === void 0 || options.rejectPropertyName === isPrototypeKey)) {
      try {
        const value = JSON.parse(text);
        const firstColon = text.indexOf(":");
        if (firstColon === -1) {
          if (countParsedKeys(value, options.rejectPropertyName) === 0) {
            return value;
          }
        } else if (text.indexOf("\\") === -1) {
          if (countParsedColons(value, options.rejectPropertyName === isPrototypeKey) === countColons(text, firstColon)) {
            return value;
          }
        } else {
          const keyCount = countJsonKeys(text);
          if (countParsedKeys(value, options.rejectPropertyName) === keyCount) {
            return value;
          }
        }
      } catch (error) {
        if (!(error instanceof SyntaxError || error instanceof TypeError || error instanceof RangeError))
          throw error;
      }
    }
    new JsonPropertyScanner(text, options).scan(schema);
    const parsed = JSON.parse(text, reviver);
    return schema === void 0 ? parsed : visitJsonWireValue(parsed, schema, "$", decodeBytes);
  }
  function countColons(text, startIndex) {
    let count = 0;
    let pos = startIndex;
    while (pos !== -1) {
      count++;
      pos = text.indexOf(":", pos + 1);
    }
    return count;
  }
  function countParsedColons(value, checkProto) {
    if (value === null) return 0;
    const type = typeof value;
    if (type === "string") {
      const pos = value.indexOf(":");
      return pos === -1 ? 0 : countColons(value, pos);
    }
    if (type === "number") return Number.isFinite(value) ? 0 : Number.NEGATIVE_INFINITY;
    if (type !== "object") return 0;
    let count = 0;
    if (Array.isArray(value)) {
      for (let i = 0; i < value.length; i++) {
        const item = value[i];
        const itemType = typeof item;
        if (itemType === "string") {
          const pos = item.indexOf(":");
          if (pos !== -1) count += countColons(item, pos);
        } else if (itemType === "number") {
          if (!Number.isFinite(item)) return Number.NEGATIVE_INFINITY;
        } else if (itemType === "object" && item !== null) {
          const sub = countParsedColons(item, checkProto);
          if (sub < 0) return sub;
          count += sub;
        }
      }
      return count;
    }
    const record = value;
    for (const name in record) {
      if (!hasOwn.call(record, name)) continue;
      if (checkProto && (name === "__proto__" || name === "prototype" || name === "constructor")) {
        return Number.NEGATIVE_INFINITY;
      }
      count++;
      const keyColon = name.indexOf(":");
      if (keyColon !== -1) count += countColons(name, keyColon);
      const item = record[name];
      const itemType = typeof item;
      if (itemType === "string") {
        const pos = item.indexOf(":");
        if (pos !== -1) count += countColons(item, pos);
      } else if (itemType === "number") {
        if (!Number.isFinite(item)) return Number.NEGATIVE_INFINITY;
      } else if (itemType === "object" && item !== null) {
        const sub = countParsedColons(item, checkProto);
        if (sub < 0) return sub;
        count += sub;
      }
    }
    return count;
  }
  function countJsonKeys(text) {
    if (text.indexOf(":") === -1) return 0;
    let nextEscape = text.indexOf("\\");
    const len = text.length;
    let keys = 0;
    let pos = text.indexOf('"');
    while (pos !== -1) {
      let end = text.indexOf('"', pos + 1);
      if (nextEscape !== -1 && end > nextEscape) {
        let i = nextEscape;
        end = len;
        while (i < len) {
          const ch = text.charCodeAt(i++);
          if (ch === 92) i++;
          else if (ch === 34) {
            end = i - 1;
            break;
          }
        }
        nextEscape = text.indexOf("\\", end + 1);
      }
      let next = end + 1;
      let code = text.charCodeAt(next);
      if (code === 58) {
        keys++;
      } else if (code === 32 || code === 9 || code === 10 || code === 13) {
        do {
          code = text.charCodeAt(++next);
        } while (code === 32 || code === 9 || code === 10 || code === 13);
        if (code === 58) keys++;
      }
      pos = text.indexOf('"', next);
    }
    return keys;
  }
  function countParsedKeys(value, reject) {
    if (value === null) return 0;
    const type = typeof value;
    if (type === "number") return Number.isFinite(value) ? 0 : Number.NEGATIVE_INFINITY;
    if (type !== "object") return 0;
    let count = 0;
    if (Array.isArray(value)) {
      for (let i = 0; i < value.length; i++) {
        const sub = countParsedKeys(value[i], reject);
        if (sub < 0) return sub;
        count += sub;
      }
      return count;
    }
    const record = value;
    for (const name in record) {
      if (!hasOwn.call(record, name)) continue;
      if (reject !== void 0 && reject(name)) return Number.NEGATIVE_INFINITY;
      count++;
      const sub = countParsedKeys(record[name], reject);
      if (sub < 0) return sub;
      count += sub;
    }
    return count;
  }
  var NUMBER_TOKEN_PATTERN = /-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?/uy;
  var BASE64_PATTERN = /^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/u;
  var INT32_MIN = -2147483648;
  var INT32_MAX = 2147483647;
  var UINT32_MAX2 = 4294967295;
  function validateJsonWireValue(value, schema, path) {
    switch (schema.type) {
      case "boolean":
        if (typeof value !== "boolean") schemaFailure(path, "a boolean");
        return value;
      case "string":
        if (typeof value !== "string") schemaFailure(path, "a string");
        return value;
      case "number":
        if (typeof value !== "number" || !Number.isFinite(value))
          schemaFailure(path, "a finite number");
        return value;
      case "int32":
        if (!Number.isInteger(value) || value < INT32_MIN || value > INT32_MAX) {
          schemaFailure(path, "an int32 JSON number");
        }
        return value;
      case "uint32":
        if (!Number.isInteger(value) || value < 0 || value > UINT32_MAX2) {
          schemaFailure(path, "a uint32 JSON number");
        }
        return value;
      case "int64":
        return validateDecimalInteger(value, path, true);
      case "uint64":
        return validateDecimalInteger(value, path, false);
      case "bytes": {
        if (typeof value !== "string" || !BASE64_PATTERN.test(value)) {
          schemaFailure(path, "padded RFC 4648 base64");
        }
        if (!hasCanonicalBase64Padding(value))
          schemaFailure(path, "canonical padded RFC 4648 base64");
        return value;
      }
      case "enum":
        if (typeof value !== "string" || !schema.names.includes(value)) {
          schemaFailure(path, `one of ${schema.names.join(", ")}`);
        }
        return value;
      case "array":
        if (!Array.isArray(value)) schemaFailure(path, "an array");
        return value;
      case "record":
      case "object":
        if (!isJsonObject(value)) schemaFailure(path, "an object");
        return value;
    }
  }
  function visitJsonWireValue(value, schema, path, decodeBytes) {
    if (schema.type === "nullable") {
      return value === null ? null : visitJsonWireValue(value, schema.value, path, decodeBytes);
    }
    const validated = validateJsonWireValue(value, schema, path);
    switch (schema.type) {
      case "bytes":
        return decodeBytes === void 0 ? value : decodeBytes(validated);
      case "int64":
      case "uint64":
        return decodeBytes === void 0 ? value : validated;
      case "array":
        return value.map(
          (item, index) => visitJsonWireValue(item, schema.items, `${path}[${index}]`, decodeBytes)
        );
      case "record": {
        const result = {};
        for (const [name, item] of Object.entries(value)) {
          result[name] = visitJsonWireValue(item, schema.values, `${path}.${name}`, decodeBytes);
        }
        return result;
      }
      case "object": {
        const input = value;
        const properties = schema.properties;
        const required = schema.required;
        for (let index = 0; index < required.length; index++) {
          const name = required[index];
          if (!Object.prototype.hasOwnProperty.call(input, name)) {
            throw requiredPropertyError(path, name);
          }
        }
        const result = {};
        const entries = Object.entries(input);
        for (let index = 0; index < entries.length; index++) {
          const entry = entries[index];
          const name = entry[0];
          const hasPropertySchema = Object.prototype.hasOwnProperty.call(properties, name);
          const propertySchema = hasPropertySchema ? properties[name] : void 0;
          if (!hasPropertySchema || propertySchema === void 0) {
            if (schema.additionalProperties === false) {
              throw additionalPropertyError(`${path}.${name}`);
            }
            continue;
          }
          result[name] = visitJsonWireValue(
            entry[1],
            propertySchema,
            `${path}.${name}`,
            decodeBytes
          );
        }
        return result;
      }
      default:
        return validated;
    }
  }
  function requiredPropertyError(path, name) {
    return new TypeError(`framework-json-v1 required property '${path}.${name}' is missing.`);
  }
  function additionalPropertyError(path) {
    return new TypeError(`framework-json-v1 property '${path}' is not allowed.`);
  }
  function validateDecimalInteger(value, path, signed) {
    if (typeof value !== "string" || !/^(?:0|[1-9][0-9]*|-[1-9][0-9]*)$/u.test(value)) {
      schemaFailure(
        path,
        signed ? "a canonical int64 decimal string" : "a canonical uint64 decimal string"
      );
    }
    const parsed = BigInt(value);
    const minimum = signed ? SIGNED_64_MIN : 0n;
    const maximum = signed ? (1n << 63n) - 1n : UNSIGNED_64_MAX;
    if (parsed < minimum || parsed > maximum)
      schemaFailure(path, signed ? "an int64 value" : "a uint64 value");
    return parsed;
  }
  function isJsonObject(value) {
    return typeof value === "object" && value !== null && !Array.isArray(value);
  }
  function schemaFailure(path, expected) {
    throw new TypeError(`framework-json-v1 value '${path}' must be ${expected}.`);
  }
  var propertyPlans = /* @__PURE__ */ new WeakMap();
  function knownProperties(properties) {
    const cached = propertyPlans.get(properties);
    if (cached !== void 0) return cached;
    const plan = /* @__PURE__ */ new Map();
    let index = 0;
    for (const [name, schema] of Object.entries(properties)) {
      plan.set(name, { schema, mask: index >= 32 ? 0 : 1 << index });
      index++;
    }
    if (Object.isFrozen(properties)) propertyPlans.set(properties, plan);
    return plan;
  }
  var JsonPropertyScanner = class {
    constructor(text, options) {
      this.text = text;
      this.options = options;
      __publicField(this, "index", 0);
      __publicField(this, "firstEscape");
      const escape = text.indexOf("\\");
      this.firstEscape = escape === -1 ? text.length : escape;
    }
    scan(schema) {
      this.scanValue(this.options.onDuplicateProperty === void 0 ? void 0 : [], schema);
      this.skipWhitespace();
      if (this.index !== this.text.length) this.fail("trailing data");
    }
    scanValue(path, schema) {
      this.skipWhitespace();
      const token = this.text[this.index];
      if (token === "{" || token === "[") {
        while ((schema == null ? void 0 : schema.type) === "nullable") schema = schema.value;
        return token === "{" ? this.scanObject(path, schema) : this.scanArray(path, (schema == null ? void 0 : schema.type) === "array" ? schema.items : void 0);
      }
      if (token === '"') {
        this.scanString(false);
        return;
      }
      if (token === "t") return this.scanLiteral("true");
      if (token === "f") return this.scanLiteral("false");
      if (token === "n") return this.scanLiteral("null");
      this.scanNumber();
    }
    scanObject(path, schema) {
      var _a, _b, _c, _d;
      this.index++;
      this.skipWhitespace();
      if (this.text[this.index] === "}") {
        this.index++;
        return;
      }
      const plan = (schema == null ? void 0 : schema.type) === "object" ? knownProperties(schema.properties) : void 0;
      const recordValue = (schema == null ? void 0 : schema.type) === "record" ? schema.values : void 0;
      let seen = 0;
      let other;
      for (; ; ) {
        if (this.text[this.index] !== '"') this.fail("object property name");
        const property = this.scanString(true);
        const known = plan == null ? void 0 : plan.get(property);
        const mask = (_a = known == null ? void 0 : known.mask) != null ? _a : 0;
        let duplicate;
        if (mask === 0) {
          other != null ? other : other = /* @__PURE__ */ new Set();
          duplicate = other.has(property);
          other.add(property);
        } else {
          duplicate = (seen & mask) !== 0;
          seen |= mask;
        }
        if (duplicate) {
          if (this.options.onDuplicateProperty !== void 0) {
            this.options.onDuplicateProperty(property, path != null ? path : []);
          } else {
            throw new SyntaxError(`framework-json-v1 duplicate property '${property}'.`);
          }
        }
        if (((_c = (_b = this.options).rejectPropertyName) == null ? void 0 : _c.call(_b, property)) === true) {
          throw new SyntaxError(`framework-json-v1 property '${property}' is not allowed.`);
        }
        const childSchema = (_d = known == null ? void 0 : known.schema) != null ? _d : recordValue;
        this.skipWhitespace();
        if (this.text[this.index] !== ":") this.fail("':' after object property");
        this.index++;
        this.scanValue(path === void 0 ? void 0 : [...path, property], childSchema);
        this.skipWhitespace();
        const delimiter = this.text[this.index++];
        if (delimiter === "}") return;
        if (delimiter !== ",") this.fail("',' or '}' after object property");
        this.skipWhitespace();
      }
    }
    scanArray(path, itemSchema) {
      this.index++;
      this.skipWhitespace();
      if (this.text[this.index] === "]") {
        this.index++;
        return;
      }
      for (; ; ) {
        this.scanValue(path === void 0 ? void 0 : [...path, "[]"], itemSchema);
        this.skipWhitespace();
        const delimiter = this.text[this.index++];
        if (delimiter === "]") return;
        if (delimiter !== ",") this.fail("',' or ']' after array item");
      }
    }
    scanString(readProperty) {
      const text = this.text;
      const start = this.index;
      let index = start + 1;
      const end = text.indexOf('"', index);
      if (end !== -1 && end < this.firstEscape) {
        this.index = end + 1;
        return readProperty ? text.slice(index, end) : void 0;
      }
      let sawEscape = false;
      for (; ; ) {
        if (index >= text.length) {
          this.index = index;
          this.fail("unterminated string");
        }
        const character = text[index++];
        if (character === '"') {
          this.index = index;
          if (sawEscape) return JSON.parse(text.slice(start, index));
          return readProperty ? text.slice(start + 1, index - 1) : void 0;
        }
        if (character === "\\") {
          sawEscape = true;
          if (index >= text.length) {
            this.index = index;
            this.fail("unterminated escape");
          }
          if (text[index++] === "u") index += 4;
        }
      }
    }
    scanLiteral(value) {
      if (!this.text.startsWith(value, this.index)) this.fail(value);
      this.index += value.length;
    }
    scanNumber() {
      NUMBER_TOKEN_PATTERN.lastIndex = this.index;
      const match = NUMBER_TOKEN_PATTERN.exec(this.text);
      if (match === null) this.fail("JSON value");
      if (!Number.isFinite(Number(match[0]))) {
        throw new TypeError("framework-json-v1 only accepts finite JSON numbers.");
      }
      this.index += match[0].length;
    }
    skipWhitespace() {
      for (; ; ) {
        const code = this.text.charCodeAt(this.index);
        if (code === 32 || code === 9 || code === 10 || code === 13) {
          this.index += 1;
          continue;
        }
        return;
      }
    }
    fail(expected) {
      throw new SyntaxError(`framework-json-v1 expected ${expected} at offset ${this.index}.`);
    }
  };
  var BASE64_STRING_CHUNK_BYTES = 8192;
  var BASE64_ALPHABET = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  function hasCanonicalBase64Padding(value) {
    if (value.endsWith("=="))
      return (BASE64_ALPHABET.indexOf(value.charAt(value.length - 3)) & 15) === 0;
    if (value.endsWith("="))
      return (BASE64_ALPHABET.indexOf(value.charAt(value.length - 2)) & 3) === 0;
    return true;
  }
  function encodeBase64(bytes) {
    let binary = "";
    for (let offset = 0; offset < bytes.length; offset += BASE64_STRING_CHUNK_BYTES) {
      binary += String.fromCharCode(...bytes.subarray(offset, offset + BASE64_STRING_CHUNK_BYTES));
    }
    return btoa(binary);
  }
  function decodeBase64(value) {
    const binary = atob(value);
    const bytes = new Uint8Array(binary.length);
    for (let index = 0; index < binary.length; index++) bytes[index] = binary.charCodeAt(index);
    return bytes;
  }
  var ASCII_ESCAPE_TABLE = new Uint8Array(128);
  for (let code = 0; code < 32; code++) {
    ASCII_ESCAPE_TABLE[code] = 1;
  }
  ASCII_ESCAPE_TABLE[34] = 1;
  ASCII_ESCAPE_TABLE[92] = 1;

  // packages/stream-wire/src/internal/packet-json-contract.ts
  var ZLINK_DECORATOR_METADATA = Symbol.for("@zlink-systems/framework:decorator");
  function readZLinkDecoratorMetadata(target) {
    if (!Object.prototype.hasOwnProperty.call(target, ZLINK_DECORATOR_METADATA)) {
      return [];
    }
    return target[ZLINK_DECORATOR_METADATA];
  }
  function readFrameworkPacketJsonContract(type, explicitPacketName) {
    const expectedPacketName = normalizePacketName(explicitPacketName);
    for (const metadata of readZLinkDecoratorMetadata(type)) {
      if (metadata.kind === "packet" && metadata.jsonContract !== void 0 && (expectedPacketName === void 0 || normalizePacketName(metadata.packetName) === expectedPacketName)) {
        return metadata.jsonContract;
      }
    }
    return void 0;
  }
  function normalizePacketName(value) {
    if (typeof value !== "string") {
      return void 0;
    }
    const trimmed = value.trim();
    return trimmed.length > 0 ? trimmed : void 0;
  }

  // packages/stream-connector/src/Contracts/ZlinkStreamJsonCodec.ts
  var zlinkStreamJsonCodecName = "json";
  var decoder = new PlatformTextDecoder("utf-8", { fatal: true, ignoreBOM: true });
  var codecOptions = {};
  var zlinkStreamJsonCodec = {
    configure(options) {
      codecOptions = options;
    },
    encode(payload, messageType) {
      return toJson(payload, messageType);
    },
    decode(payload, messageType) {
      return decodeJson(payload, messageType != null ? messageType : payload.messageType);
    }
  };
  function toJson(value, messageType) {
    var _a;
    const type = messageType != null ? messageType : inferMessageType(value);
    return {
      codec: 1 /* Json */,
      payload: utf8Encode(
        stringifyFrameworkJsonV1(
          value,
          type === void 0 ? void 0 : (_a = readFrameworkPacketJsonContract(type)) == null ? void 0 : _a.payload,
          codecOptions.replacer
        )
      ),
      messageType: type
    };
  }
  function fromJson(payload) {
    return decodeJson(payload, payload.messageType);
  }
  function decodeJson(payload, messageType) {
    var _a;
    ensureJson(payload);
    rejectProtobufDecode(protobufMessageTypes.ofDeclaredType(messageType));
    return parseFrameworkJsonV1(
      decoder.decode(payload.payload),
      { rejectPropertyName: isPrototypeKey },
      messageType === void 0 ? void 0 : (_a = readFrameworkPacketJsonContract(messageType)) == null ? void 0 : _a.payload,
      codecOptions.reviver
    );
  }
  function ensureJson(payload) {
    if (payload.codec !== 1 /* Json */) {
      throw new Error(`Stream payload codec is ${payload.codec}, not Json.`);
    }
  }
  function inferMessageType(value) {
    var _a;
    if (value === null || value === void 0) {
      return void 0;
    }
    const constructor = (_a = Object.getPrototypeOf(value)) == null ? void 0 : _a.constructor;
    return constructor === Object ? void 0 : constructor;
  }

  // packages/stream-connector/src/Runtime/ZlinkStreamSupport.ts
  var BACKING_ARRAY_COMPACTION_MIN_HEAD = 1024;
  function shouldCompactBackingArray(head, length) {
    return head >= BACKING_ARRAY_COMPACTION_MIN_HEAD && head * 2 >= length;
  }
  function connectorError(code, message, cause) {
    return new ZlinkStreamException({ code, message, cause });
  }
  function toStreamError(cause, code, message) {
    if (cause instanceof ZlinkStreamException) {
      return cause.error;
    }
    return { code, message, cause };
  }
  function unwrapStreamError(error) {
    if (error instanceof ZlinkStreamException) {
      return error.error;
    }
    throw error;
  }
  function subscription(dispose) {
    return { dispose };
  }
  function* currentRegistrations(registrations, snapshot = Array.from(registrations)) {
    for (const registration of snapshot) {
      if (registrations.has(registration)) yield registration;
    }
  }
  function registerHandler(handlers, handler) {
    const registration = { handler };
    handlers.add(registration);
    return subscription(() => handlers.delete(registration));
  }
  function throwIfAborted(signal) {
    if ((signal == null ? void 0 : signal.aborted) === true) {
      throw connectorError("disconnected" /* Disconnected */, "Operation canceled.");
    }
  }
  function delay(delayMs, signal) {
    throwIfAborted(signal);
    return new Promise((resolve, reject) => {
      const timeout = setTimeout(() => {
        signal == null ? void 0 : signal.removeEventListener("abort", onAbort);
        resolve();
      }, delayMs);
      const onAbort = () => {
        clearTimeout(timeout);
        reject(connectorError("disconnected" /* Disconnected */, "Operation canceled."));
      };
      signal == null ? void 0 : signal.addEventListener("abort", onAbort, { once: true });
    });
  }

  // packages/stream-connector/src/Runtime/ZlinkStreamAssertions.ts
  var zlinkStreamAssert = {
    ensure(condition, message) {
      if (typeof message !== "string" || message.trim().length === 0) {
        throw connectorError(
          "validationFailed" /* ValidationFailed */,
          "zlinkStreamAssert.ensure requires a non-empty diagnostic message."
        );
      }
      if (!condition) {
        throw connectorError("validationFailed" /* ValidationFailed */, message);
      }
    },
    async expectFailure(action, errorKind) {
      try {
        await action();
      } catch (failure) {
        if (!(failure instanceof ZlinkStreamException)) throw failure;
        const streamError = failure.error;
        if (errorKind !== void 0 && streamError.code !== errorKind) {
          throw connectorError(
            "validationFailed" /* ValidationFailed */,
            `Expected failure kind '${errorKind}', got '${streamError.code}'.`,
            failure
          );
        }
        return streamError;
      }
      throw connectorError("validationFailed" /* ValidationFailed */, "Expected action to fail.");
    },
    async expectTimeout(action) {
      try {
        await action();
      } catch (failure) {
        if (!(failure instanceof ZlinkStreamException) || failure.error.code !== "requestTimeout" /* RequestTimeout */ && failure.error.code !== "connectTimeout" /* ConnectTimeout */) {
          throw failure;
        }
        return;
      }
      throw connectorError("validationFailed" /* ValidationFailed */, "Expected action to time out.");
    }
  };

  // packages/stream-connector/src/Runtime/Protocol/ZlinkStreamPacketNameValidator.ts
  function validateName(name, allowReserved = false) {
    try {
      validateStreamWirePacketName(name);
    } catch (cause) {
      throw connectorError("validationFailed" /* ValidationFailed */, "Message name is invalid.", cause);
    }
    if (!allowReserved && name.startsWith(ZLINK_STREAM_RESERVED_PACKET_NAME_PREFIX)) {
      throw connectorError(
        "validationFailed" /* ValidationFailed */,
        "Message name uses a reserved zlink prefix."
      );
    }
  }

  // packages/stream-connector/src/Runtime/Calls/ZlinkStreamCallBuilders.ts
  var ZlinkStreamCallBuilderState = class {
    constructor(name, actorSlot, validateActor) {
      this.actorSlot = actorSlot;
      this.validateActor = validateActor;
      __publicField(this, "executed", false);
      __publicField(this, "name");
      __publicField(this, "metadata", ZlinkStreamMetadataMap.empty);
      __publicField(this, "timeoutMs");
      __publicField(this, "compress", false);
      this.name = name;
    }
    ensureNotExecuted() {
      var _a;
      if (this.executed) {
        throw connectorError(
          "validationFailed" /* ValidationFailed */,
          "Builder instances can be executed only once."
        );
      }
      this.executed = true;
      (_a = this.validateActor) == null ? void 0 : _a.call(this);
    }
    resolveMessageName() {
      if (this.name === void 0) {
        throw connectorError(
          "validationFailed" /* ValidationFailed */,
          "Message name is required when the encoded stream payload has no message type."
        );
      }
      return this.name;
    }
  };
  var ZlinkStreamSendBuilder = class {
    constructor(connector, name, payload, actorSlot, validateActor) {
      this.connector = connector;
      this.payload = payload;
      __publicField(this, "state");
      __publicField(this, "unreliableChannel");
      this.state = new ZlinkStreamCallBuilderState(name, actorSlot, validateActor);
    }
    packetName(name) {
      validateName(name);
      this.state.name = name;
      return this;
    }
    metadata(keyOrMetadata, value) {
      this.state.metadata = typeof keyOrMetadata === "string" ? this.state.metadata.with(keyOrMetadata, value != null ? value : "") : keyOrMetadata;
      return this;
    }
    compress() {
      this.state.compress = true;
      return this;
    }
    unreliable(channel) {
      if (!Number.isInteger(channel) || channel < 0 || channel > 255) {
        throw connectorError(
          "validationFailed" /* ValidationFailed */,
          "Unreliable channel must be an integer from 0 to 255."
        );
      }
      this.unreliableChannel = channel;
      return this;
    }
    async submit(signal) {
      throwIfAborted(signal);
      this.state.ensureNotExecuted();
      if (this.unreliableChannel !== void 0) {
        this.connector.sendUnreliableEncoded(
          this.state.resolveMessageName(),
          this.payload,
          this.state.metadata,
          this.state.compress,
          this.unreliableChannel,
          signal,
          this.state.actorSlot
        );
        return;
      }
      await this.connector.sendEncoded(
        1 /* Send */,
        this.state.resolveMessageName(),
        this.payload,
        this.state.metadata,
        this.state.compress,
        void 0,
        signal,
        void 0,
        this.state.actorSlot
      );
    }
  };
  var ZlinkStreamRequestBuilder = class {
    constructor(connector, name, payload, enqueueCallback, actorSlot, validateActor) {
      this.connector = connector;
      this.payload = payload;
      this.enqueueCallback = enqueueCallback;
      __publicField(this, "state");
      this.state = new ZlinkStreamCallBuilderState(name, actorSlot, validateActor);
    }
    packetName(name) {
      validateName(name);
      this.state.name = name;
      return this;
    }
    metadata(keyOrMetadata, value) {
      this.state.metadata = typeof keyOrMetadata === "string" ? this.state.metadata.with(keyOrMetadata, value != null ? value : "") : keyOrMetadata;
      return this;
    }
    timeout(timeoutMs) {
      this.state.timeoutMs = timeoutMs;
      return this;
    }
    compress() {
      this.state.compress = true;
      return this;
    }
    submit(replyTypeOrSignal, signal) {
      const replyType = typeof replyTypeOrSignal === "function" ? replyTypeOrSignal : void 0;
      return this.submitEncoded(
        replyType !== void 0 ? signal : replyTypeOrSignal
      ).then(
        (value) => {
          var _a;
          return ((_a = this.connector.options.codec) != null ? _a : zlinkStreamJsonCodec).decode(value, replyType);
        }
      );
    }
    submitCallback(replyTypeOrCallback, callback) {
      const operation = callback !== void 0 ? this.submit(replyTypeOrCallback) : this.submitEncoded();
      const handler = callback != null ? callback : replyTypeOrCallback;
      operation.then(
        (value) => this.enqueueCallback(() => handler({ isSuccess: true, value })),
        (error) => this.enqueueCallback(() => handler({ isSuccess: false, error: unwrapStreamError(error) }))
      );
    }
    submitEncoded(signal) {
      var _a;
      this.state.ensureNotExecuted();
      return this.connector.requestEncoded(
        this.state.resolveMessageName(),
        this.payload,
        this.state.metadata,
        this.state.compress,
        (_a = this.state.timeoutMs) != null ? _a : this.connector.options.requestTimeoutMs,
        signal,
        this.state.actorSlot
      );
    }
  };
  var ZlinkStreamWaitBuilder = class {
    constructor(connector, name, messageType) {
      this.connector = connector;
      this.name = name;
      this.messageType = messageType;
      __publicField(this, "executed", false);
      __publicField(this, "timeoutMs");
      __publicField(this, "predicate", () => true);
    }
    where(predicate) {
      this.ensureConfigurable();
      this.predicate = predicate;
      return this;
    }
    timeout(timeoutMs) {
      this.ensureConfigurable();
      this.timeoutMs = timeoutMs;
      return this;
    }
    async submit(signal) {
      var _a;
      this.markExecuted();
      const timeoutMs = (_a = this.timeoutMs) != null ? _a : this.connector.options.waitTimeoutMs;
      const message = await this.connector.waitForMessage(
        this.name,
        timeoutMs,
        this.predicate,
        signal,
        this.messageType
      );
      if (message === void 0) {
        throw connectorError(
          "validationFailed" /* ValidationFailed */,
          `No '${this.name}' message arrived within ${timeoutMs}ms.`
        );
      }
      return message;
    }
    ensureConfigurable() {
      if (this.executed) {
        throw connectorError(
          "validationFailed" /* ValidationFailed */,
          "Builder instances can be executed only once."
        );
      }
    }
    markExecuted() {
      this.ensureConfigurable();
      this.executed = true;
    }
  };

  // packages/stream-connector/src/Runtime/Calls/ZlinkStreamObservationBuilders.ts
  var ZlinkStreamExpectNoneBuilder = class {
    constructor(connector, name, messageType) {
      this.connector = connector;
      this.name = name;
      this.messageType = messageType;
      __publicField(this, "windowMs");
      __publicField(this, "executed", false);
    }
    within(windowMs) {
      this.ensureConfigurable();
      validateTimeout(windowMs);
      this.windowMs = windowMs;
      return this;
    }
    async run(signal) {
      this.markExecuted();
      if (this.windowMs === void 0) {
        throw connectorError(
          "validationFailed" /* ValidationFailed */,
          "expectNone requires within(windowMs)."
        );
      }
      const message = await this.connector.waitForMessage(
        this.name,
        this.windowMs,
        () => true,
        signal,
        this.messageType
      );
      if (message === void 0) {
        return;
      }
      throw connectorError(
        "validationFailed" /* ValidationFailed */,
        `Expected no '${this.name}' message within ${this.windowMs}ms.`
      );
    }
    ensureConfigurable() {
      if (this.executed) {
        throw connectorError(
          "validationFailed" /* ValidationFailed */,
          "Builder instances can be executed only once."
        );
      }
    }
    markExecuted() {
      this.ensureConfigurable();
      this.executed = true;
    }
  };
  var ZlinkStreamSequenceBuilder = class {
    constructor(connector, name, messageType) {
      this.connector = connector;
      this.name = name;
      this.messageType = messageType;
      __publicField(this, "predicates", []);
      __publicField(this, "timeoutMs");
      __publicField(this, "executed", false);
    }
    expect(predicate) {
      this.ensureConfigurable();
      this.predicates.push(predicate);
      return this;
    }
    timeout(timeoutMs) {
      this.ensureConfigurable();
      validateTimeout(timeoutMs);
      this.timeoutMs = timeoutMs;
      return this;
    }
    // Spec stream-connector 32 §10.1: the predicate reads the whole message, and
    // the call answers with the messages themselves, so a caller can assert on the
    // packet name and the metadata and not only on the payload.
    async run(signal) {
      var _a;
      this.markExecuted();
      if (this.predicates.length === 0) {
        throw connectorError(
          "validationFailed" /* ValidationFailed */,
          "waitForSequence requires at least one expectation."
        );
      }
      const timeoutMs = (_a = this.timeoutMs) != null ? _a : this.connector.options.waitTimeoutMs;
      const deadline = Date.now() + timeoutMs;
      const messages = [];
      for (const predicate of this.predicates) {
        const message = await this.connector.waitForMessage(
          this.name,
          Math.max(0, deadline - Date.now()),
          (candidate) => {
            if (!predicate(candidate)) {
              throw connectorError(
                "validationFailed" /* ValidationFailed */,
                `Message '${this.name}' arrived out of the expected sequence.`
              );
            }
            return true;
          },
          signal,
          this.messageType
        );
        if (message === void 0) {
          throw connectorError(
            "validationFailed" /* ValidationFailed */,
            `The '${this.name}' sequence did not complete within ${timeoutMs}ms.`
          );
        }
        messages.push(message);
      }
      return messages;
    }
    ensureConfigurable() {
      if (this.executed) {
        throw connectorError(
          "validationFailed" /* ValidationFailed */,
          "Builder instances can be executed only once."
        );
      }
    }
    markExecuted() {
      this.ensureConfigurable();
      this.executed = true;
    }
  };
  function validateTimeout(timeoutMs) {
    if (!Number.isFinite(timeoutMs) || timeoutMs < 0) {
      throw connectorError(
        "validationFailed" /* ValidationFailed */,
        "Timeout must be a non-negative finite number."
      );
    }
  }

  // packages/stream-connector/src/Runtime/Protocol/Compression/ZlinkStreamCompressionCodec.ts
  var zlinkStreamLz4CompressionCodec = {
    compress(payload) {
      return lz4PickleUncompressed2(payload);
    },
    decompress(payload) {
      return lz4UnpicklePayload2(payload, Infinity);
    }
  };
  function compressPayload(payload, compression, compressionCodec) {
    const codec = resolveCompressionCodec(compression, compressionCodec);
    if (codec === void 0) {
      throw connectorError(
        "compressionFailed" /* CompressionFailed */,
        "Compression codec is not configured."
      );
    }
    try {
      return codec.compress(payload);
    } catch (cause) {
      throw connectorError("compressionFailed" /* CompressionFailed */, "Compression failed.", cause);
    }
  }
  function decompressIfNeeded(header, payload, compression, compressionCodec) {
    if ((header.flags & 4 /* PayloadCompressed */) === 0) {
      return payload;
    }
    const codec = resolveCompressionCodec(compression, compressionCodec);
    if (codec === void 0) {
      throw connectorError(
        "decompressionFailed" /* DecompressionFailed */,
        "Compression codec is not configured."
      );
    }
    try {
      return codec.decompress(payload);
    } catch (cause) {
      if (cause instanceof ZlinkStreamException) throw cause;
      throw connectorError("decompressionFailed" /* DecompressionFailed */, "Decompression failed.", cause);
    }
  }
  function resolveCompressionCodec(compression, compressionCodec) {
    if (compression === "none" /* None */) {
      return void 0;
    }
    return compressionCodec != null ? compressionCodec : zlinkStreamLz4CompressionCodec;
  }

  // packages/stream-connector/src/Runtime/Protocol/ZlinkStreamFrameCodec.ts
  var ZlinkStreamFrameCodec = class {
    static encode(header, payload) {
      try {
        return encodeStreamWireFrame(header, payload);
      } catch (cause) {
        throw connectorError(
          "validationFailed" /* ValidationFailed */,
          "Frame cannot be encoded.",
          cause
        );
      }
    }
    static decode(frame) {
      try {
        return decodeStreamWireFrame(frame);
      } catch (cause) {
        throw connectorError(
          "frameDecodeFailed" /* FrameDecodeFailed */,
          "Frame length does not match prefix.",
          cause
        );
      }
    }
  };
  function splitZlinkStreamFrames(chunk) {
    try {
      return splitStreamWireFrames(chunk);
    } catch (cause) {
      throw connectorError(
        "frameDecodeFailed" /* FrameDecodeFailed */,
        cause instanceof Error ? cause.message : "Frame length does not match prefix."
      );
    }
  }

  // packages/stream-connector/src/Runtime/Protocol/ZlinkStreamMetadataCodec.ts
  var ZlinkStreamMetadataCodec = class {
    static size(metadata) {
      let size;
      try {
        size = metadata.count === 0 ? 0 : streamWireMetadataSize(metadata.values);
      } catch (cause) {
        throw connectorError(
          "validationFailed" /* ValidationFailed */,
          cause instanceof Error ? cause.message : "Metadata is invalid.",
          cause
        );
      }
      if (size > ZLINK_STREAM_MAX_METADATA_BYTES) {
        throw connectorError(
          "validationFailed" /* ValidationFailed */,
          `Metadata must not exceed ${ZLINK_STREAM_MAX_METADATA_BYTES} bytes.`
        );
      }
      return size;
    }
  };

  // packages/stream-connector/src/Runtime/Protocol/ZlinkStreamAdmissionQueue.ts
  var ADMISSION_ENQUEUE = "$zlink.admission.enqueue";
  var ADMISSION_POSITION = "$zlink.admission.position";
  var ADMISSION_TICKET = "$zlink.admission.ticket";
  var ADMISSION_QUEUE_REQUIRED = "$zlink.admission.queueRequired";
  var ADMISSION_RETRY_AFTER = "$zlink.admission.retryAfterMs";
  var admissionTicketEncodedSize = 66;
  var admissionTicketPattern = new RegExp(
    `^[A-Za-z0-9_-]{${admissionTicketEncodedSize - 1}}[AQgw]$`
  );
  function integer(value, minimum, maximum = Number.MAX_SAFE_INTEGER) {
    return typeof value === "number" && Number.isSafeInteger(value) && value >= minimum && value <= maximum;
  }
  function decodeAdmissionQueue(codec, payload, name) {
    try {
      if (codec === 1 /* Json */) {
        const value = JSON.parse(utf8Decode(payload()));
        if (value !== null && typeof value === "object") {
          if (name !== ADMISSION_POSITION && value.position === void 0 && value.estimatedWaitMs === void 0 && typeof value.ticket === "string" && admissionTicketPattern.test(value.ticket) && integer(value.expiresInMs, 1)) {
            return { ticket: value.ticket, expiresInMs: value.expiresInMs };
          }
          if (name !== ADMISSION_TICKET && value.ticket === void 0 && value.expiresInMs === void 0 && integer(value.position, 1) && integer(value.estimatedWaitMs, 0, 2147483647)) {
            return { position: value.position, estimatedWaitMs: value.estimatedWaitMs };
          }
        }
      }
    } catch (cause) {
      throw connectorError(
        "frameDecodeFailed" /* FrameDecodeFailed */,
        "Invalid admission queue payload.",
        cause
      );
    }
    throw connectorError("frameDecodeFailed" /* FrameDecodeFailed */, "Invalid admission queue payload.");
  }

  // packages/stream-connector/src/Runtime/Protocol/ZlinkStreamHeaderCodec.ts
  var ZlinkStreamHeaderCodec = class {
    static encodeRetryHeader(firstRequestHeader, requestSeq) {
      const header = firstRequestHeader.slice();
      new DataView(header.buffer).setBigUint64(4, requestSeq);
      return header;
    }
    static encode(header) {
      const reply = isReplyKind2(header.kind);
      if (!reply) {
        validateName(
          header.name,
          header.kind === 5 /* Control */ || header.kind === 2 /* Request */ && header.name === ADMISSION_ENQUEUE
        );
      }
      validateEncodeFlags(header.flags);
      validateHeaderSemantics(header);
      ZlinkStreamMetadataCodec.size(header.metadata);
      try {
        return encodeStreamWireHeader({
          kind: header.kind,
          codec: header.codec,
          flags: header.flags,
          requestSeq: header.requestSeq,
          name: header.name,
          metadata: header.metadata.values,
          correlationId: header.correlationId,
          actorSlot: header.actorSlot,
          channel: header.channel,
          bindingGeneration: header.bindingGeneration
        });
      } catch (cause) {
        throw connectorError(
          "validationFailed" /* ValidationFailed */,
          streamWireErrorMessage(cause),
          cause
        );
      }
    }
    static decode(header) {
      let decoded;
      try {
        const wire = decodeStreamWireHeader(header, void 0, false);
        const metadata = wire.metadata.size === 0 ? ZlinkStreamMetadataMap.empty : ZlinkStreamMetadataMap.from(wire.metadata);
        decoded = {
          kind: wire.kind,
          codec: wire.codec,
          flags: wire.flags,
          requestSeq: wire.requestSeq,
          name: wire.name,
          metadata,
          correlationId: wire.correlationId,
          actorSlot: wire.actorSlot,
          channel: wire.channel,
          bindingGeneration: wire.bindingGeneration
        };
        if (!isReplyKind2(decoded.kind)) {
          validateName(
            decoded.name,
            decoded.kind === 5 /* Control */ || decoded.kind === 6 /* Unreliable */ || decoded.kind === 1 /* Send */ && (decoded.name === ADMISSION_POSITION || decoded.name === ADMISSION_TICKET)
          );
        }
        validateHeaderSemantics(decoded);
      } catch (cause) {
        throw connectorError(
          "frameDecodeFailed" /* FrameDecodeFailed */,
          streamWireErrorMessage(cause),
          cause
        );
      }
      return decoded;
    }
  };
  function isReplyKind2(kind) {
    return kind === 3 /* Response */ || kind === 4 /* Error */;
  }
  function streamWireErrorMessage(cause) {
    return cause instanceof Error ? cause.message : "Stream header is invalid.";
  }
  function buildHeader(kind, name, codec, metadata, compress, requestSeq, correlationId, actorSlot, unreliable) {
    let flags = 0 /* None */;
    if (requestSeq !== void 0) {
      flags |= 1 /* HasRequestSeq */;
    }
    if (metadata.count > 0) {
      flags |= 2 /* HasMetadata */;
    }
    if (compress) {
      flags |= 4 /* PayloadCompressed */;
    }
    if (correlationId !== void 0 && correlationId.length > 0) {
      flags |= 8 /* HasCorrelationId */;
    }
    if (actorSlot !== void 0) flags |= 32 /* HasActorSlot */;
    return {
      kind,
      codec,
      flags,
      requestSeq,
      name,
      metadata,
      correlationId,
      actorSlot,
      channel: unreliable == null ? void 0 : unreliable.channel,
      bindingGeneration: unreliable == null ? void 0 : unreliable.bindingGeneration
    };
  }
  function validateHeaderSemantics(header) {
    const hasRequestSeq = header.requestSeq !== void 0 || (header.flags & 1 /* HasRequestSeq */) !== 0;
    if (header.kind === 1 /* Send */ && hasRequestSeq) {
      throw connectorError(
        "frameDecodeFailed" /* FrameDecodeFailed */,
        "Send packet must not contain a request sequence."
      );
    }
    if ((header.kind === 2 /* Request */ || header.kind === 3 /* Response */) && !hasRequestSeq) {
      throw connectorError(
        "frameDecodeFailed" /* FrameDecodeFailed */,
        "Request and response packets must contain a request sequence."
      );
    }
    if (header.kind === 4 /* Error */ && header.codec !== 1 /* Json */) {
      throw connectorError(
        "frameDecodeFailed" /* FrameDecodeFailed */,
        "Error packet must use the JSON codec."
      );
    }
  }
  function validateEncodeFlags(flags) {
    const known = 1 /* HasRequestSeq */ | 2 /* HasMetadata */ | 4 /* PayloadCompressed */ | 8 /* HasCorrelationId */ | 16 /* HasFlowId */ | 32 /* HasActorSlot */;
    if ((flags & ~known) !== 0) {
      throw connectorError("frameDecodeFailed" /* FrameDecodeFailed */, "Unknown stream header flag.");
    }
  }

  // packages/stream-connector/src/Runtime/Protocol/ZlinkStreamFrameProtocol.ts
  var ZLINK_STREAM_HEARTBEAT_PING = ZlinkStreamControlPacket.HeartbeatPing;
  var ZLINK_STREAM_HEARTBEAT_PONG = ZlinkStreamControlPacket.HeartbeatPong;
  var ZlinkStreamFrameProtocol = class {
    constructor(options) {
      this.options = options;
    }
    encode(kind, name, payload, metadata, compress, requestSeq, correlationId, actorSlot, unreliable) {
      const payloadBytes = compress ? compressPayload(payload.payload, this.options.compression, this.options.compressionCodec) : payload.payload;
      const header = buildHeader(
        kind,
        name,
        payload.codec,
        metadata,
        compress,
        requestSeq,
        correlationId,
        actorSlot,
        unreliable
      );
      return this.encodeFrame(header, payloadBytes);
    }
    reencodeRequest(frame, requestSeq, ticket) {
      const headerLength = new DataView(frame.buffer, frame.byteOffset, frame.byteLength).getUint16(
        0
      );
      const payloadOffset = ZLINK_STREAM_FRAME_PREFIX_BYTES + headerLength;
      const original = frame.subarray(ZLINK_STREAM_FRAME_PREFIX_BYTES, payloadOffset);
      const header = ticket === void 0 ? ZlinkStreamHeaderCodec.encodeRetryHeader(original, requestSeq) : this.encodeTicketHeader(original, requestSeq, ticket);
      return ZlinkStreamFrameCodec.encode(header, frame.subarray(payloadOffset));
    }
    encodeTicketHeader(original, requestSeq, ticket) {
      const header = ZlinkStreamHeaderCodec.decode(original);
      return ZlinkStreamHeaderCodec.encode({
        ...header,
        requestSeq,
        flags: header.flags | 2 /* HasMetadata */,
        metadata: header.metadata.with(ADMISSION_TICKET, ticket)
      });
    }
    encodeControl(name, payload = new Uint8Array()) {
      return this.encodeFrame(
        {
          kind: 5 /* Control */,
          codec: 0 /* Raw */,
          flags: 0 /* None */,
          name,
          metadata: ZlinkStreamMetadataMap.empty
        },
        payload
      );
    }
    decode(frameBytes) {
      const frame = ZlinkStreamFrameCodec.decode(frameBytes);
      return {
        header: ZlinkStreamHeaderCodec.decode(frame.header),
        payload: frame.payload
      };
    }
    decodeFrames(chunk) {
      return splitZlinkStreamFrames(chunk).map((frame) => this.decode(frame));
    }
    decodePayload(header, payload) {
      return decompressIfNeeded(
        header,
        payload,
        this.options.compression,
        this.options.compressionCodec
      );
    }
    encodeFrame(header, payload) {
      return ZlinkStreamFrameCodec.encode(ZlinkStreamHeaderCodec.encode(header), payload);
    }
  };

  // packages/stream-connector/src/Runtime/Transport/ZlinkStreamUrlHost.ts
  var hostDecoder = new PlatformTextDecoder("utf-8", { ignoreBOM: true });
  var ignoredCodePoints = /[\u00ad\u034f\u180b-\u180d\u180f\u200b\u2060\u2064\ufe00-\ufe0f\ufeff\u{e0100}-\u{e01ef}]/gu;
  var disallowedCodePoints = /(?![\u200c\u200d])[\p{C}\p{Z}\ufffd]/u;
  var misplacedJoiner = /(?:^|[^\p{M}])\u200d|(?:^|[^\p{M}\p{L}])\u200c/u;
  function isUrlHost(host, opaque) {
    if (host.startsWith("[")) return host.endsWith("]") && isIpv6(host.slice(1, -1));
    if (opaque) return !hasForbiddenCharacter(host, false);
    const domain = mapDomain(percentDecode(host));
    if (domain === "" || hasForbiddenCharacter(domain, true)) return false;
    return domain.split(".").every(isDomainLabel) && (!endsInNumber(domain) || isIpv4(domain));
  }
  function hasForbiddenCharacter(host, domain) {
    for (let index = 0; index < host.length; index += 1) {
      const code = host.charCodeAt(index);
      if (code === 0 || code === 32 || "#/:<>?@[\\]^|".includes(host[index])) return true;
      if (domain && (code < 32 || code === 127 || code === 37)) return true;
    }
    return false;
  }
  function percentDecode(host) {
    if (!host.includes("%")) return host;
    const bytes = [];
    const source = utf8Encode(host);
    for (let index = 0; index < source.length; index += 1) {
      const hex = source[index] === 37 ? String.fromCharCode(source[index + 1], source[index + 2]) : "";
      if (/^[0-9a-f]{2}$/i.test(hex)) {
        bytes.push(parseInt(hex, 16));
        index += 2;
      } else {
        bytes.push(source[index]);
      }
    }
    return hostDecoder.decode(new Uint8Array(bytes));
  }
  function isAscii(text) {
    for (let index = 0; index < text.length; index += 1) {
      if (text.charCodeAt(index) > 127) return false;
    }
    return true;
  }
  function mapDomain(domain) {
    if (isAscii(domain)) return domain.toLowerCase();
    return domain.replace(ignoredCodePoints, "").normalize("NFKC").toLowerCase().normalize("NFKC").replace(/\u3002/g, ".");
  }
  function isDomainLabel(label) {
    return isAscii(label) || !(label.startsWith("xn--") || /^\p{M}/u.test(label) || disallowedCodePoints.test(label) || misplacedJoiner.test(label));
  }
  function ipv4Parts(domain) {
    const parts = domain.split(".");
    if (parts.length > 1 && parts[parts.length - 1] === "") parts.pop();
    return parts;
  }
  function ipv4Number(part) {
    if (/^0x[0-9a-f]*$/.test(part)) return part.length === 2 ? 0 : parseInt(part.slice(2), 16);
    if (/^0[0-7]*$/.test(part)) return parseInt(part, 8);
    return /^[1-9][0-9]*$/.test(part) ? Number(part) : NaN;
  }
  function endsInNumber(domain) {
    const parts = ipv4Parts(domain);
    const last = parts[parts.length - 1];
    return /^[0-9]+$/.test(last) || !Number.isNaN(ipv4Number(last));
  }
  function isIpv4(domain) {
    const numbers = ipv4Parts(domain).map(ipv4Number);
    if (numbers.length > 4) return false;
    return numbers.every(
      (value, index) => index < numbers.length - 1 ? value <= 255 : value < 256 ** (5 - numbers.length)
    );
  }
  function isIpv6(address) {
    const halves = address.split("::");
    if (halves.length > 2) return false;
    let pieces = 0;
    for (let half = 0; half < halves.length; half += 1) {
      if (halves[half] === "" && halves.length === 2) continue;
      const groups = halves[half].split(":");
      for (let index = 0; index < groups.length; index += 1) {
        const last = half === halves.length - 1 && index === groups.length - 1;
        if (/^[0-9a-f]{1,4}$/i.test(groups[index])) pieces += 1;
        else if (last && isDottedQuad(groups[index])) pieces += 2;
        else return false;
      }
    }
    return halves.length === 2 ? pieces <= 7 : pieces === 8;
  }
  function isDottedQuad(text) {
    const parts = text.split(".");
    return parts.length === 4 && parts.every((part) => /^(?:0|[1-9][0-9]{0,2})$/.test(part) && Number(part) <= 255);
  }

  // packages/stream-connector/src/Runtime/Transport/ZlinkStreamEndpoint.ts
  var PORT_MAX = 65535;
  function inferTransport(endpoint) {
    const scheme = validUrlScheme(endpoint);
    if (scheme === void 0) {
      throw connectorError(
        "configurationError" /* ConfigurationError */,
        "Endpoint is invalid.",
        new TypeError("Invalid URL")
      );
    }
    switch (scheme) {
      case "ws":
        return "webSocket" /* WebSocket */;
      case "wss":
        return "webSocketSecure" /* WebSocketSecure */;
      default:
        throw connectorError(
          "configurationError" /* ConfigurationError */,
          "The TypeScript Stream Connector supports only ws:// and wss:// endpoints."
        );
    }
  }
  function validUrlScheme(endpoint) {
    var _a, _b;
    const parts = /^([a-z][a-z0-9+.-]*):([\s\S]*)$/i.exec(withoutIgnoredCharacters(endpoint));
    if (parts === null) return void 0;
    const scheme = parts[1].toLowerCase();
    const rest = parts[2];
    let valid;
    switch (scheme) {
      case "ws":
      case "wss":
      case "http":
      case "https":
      case "ftp":
        valid = isAuthority(/^[/\\]*([^/\\?#]*)/.exec(rest)[1], false);
        break;
      case "file": {
        const host = (_a = /^[/\\]{2}([^/\\?#]+)/.exec(rest)) == null ? void 0 : _a[1];
        valid = host === void 0 || /^[a-z][:|]$/i.test(host) || isUrlHost(host, false);
        break;
      }
      default: {
        const authority = (_b = /^\/\/([^/?#]*)/.exec(rest)) == null ? void 0 : _b[1];
        valid = authority === void 0 || authority === "" || isAuthority(authority, true);
      }
    }
    return valid ? scheme : void 0;
  }
  function withoutIgnoredCharacters(endpoint) {
    let start = 0;
    let end = endpoint.length;
    while (start < end && endpoint.charCodeAt(start) <= 32) start += 1;
    while (end > start && endpoint.charCodeAt(end - 1) <= 32) end -= 1;
    return endpoint.slice(start, end).replace(/[\t\n\r]/g, "");
  }
  function isAuthority(authority, opaqueHost) {
    const hostAndPort = authority.slice(authority.lastIndexOf("@") + 1);
    const parts = /^((?:\[[^\]]*(?:\]|$)|[^:[])*)(?::([\s\S]*))?$/.exec(hostAndPort);
    if (parts === null || parts[1] === "") return false;
    const port = parts[2];
    if (port !== void 0 && !(/^[0-9]*$/.test(port) && Number(port) <= PORT_MAX)) return false;
    return isUrlHost(parts[1], opaqueHost);
  }

  // packages/stream-connector/src/Runtime/ZlinkStreamConnectorOptions.ts
  var DEFAULT_CONNECT_TIMEOUT_MS = 5e3;
  var DEFAULT_REQUEST_TIMEOUT_MS = 3e4;
  var DEFAULT_WAIT_TIMEOUT_MS = 5e3;
  var DEFAULT_HEARTBEAT_INTERVAL_MS = 1e3;
  var DEFAULT_HEARTBEAT_TIMEOUT_MS = 5e3;
  var DEFAULT_RECONNECT_INITIAL_DELAY_MS = 250;
  var DEFAULT_RECONNECT_MAX_DELAY_MS = 5e3;
  var DEFAULT_RECONNECT_BACKOFF_FACTOR = 2;
  var DEFAULT_RECONNECT_MAX_ATTEMPTS = 3;
  function normalizeOptions(options, defaultTransportFactory) {
    var _a, _b, _c, _d, _e, _f, _g, _h, _i, _j, _k, _l, _m, _n, _o, _p, _q, _r, _s, _t, _u, _v, _w, _x;
    const endpoint = options.endpoint;
    if (endpoint.trim().length === 0) {
      throw connectorError("configurationError" /* ConfigurationError */, "Endpoint must not be empty.");
    }
    const inferredTransport = inferTransport(endpoint);
    if (options.transport !== void 0 && options.transport !== inferredTransport) {
      throw connectorError(
        "configurationError" /* ConfigurationError */,
        "Configured transport conflicts with endpoint scheme."
      );
    }
    const normalized = {
      endpoint,
      transport: inferredTransport,
      connectTimeoutMs: (_a = options.connectTimeoutMs) != null ? _a : DEFAULT_CONNECT_TIMEOUT_MS,
      requestTimeoutMs: (_b = options.requestTimeoutMs) != null ? _b : DEFAULT_REQUEST_TIMEOUT_MS,
      maxAdmissionWaitMs: options.maxAdmissionWaitMs,
      waitTimeoutMs: (_c = options.waitTimeoutMs) != null ? _c : DEFAULT_WAIT_TIMEOUT_MS,
      heartbeat: {
        enabled: (_e = (_d = options.heartbeat) == null ? void 0 : _d.enabled) != null ? _e : true,
        intervalMs: (_g = (_f = options.heartbeat) == null ? void 0 : _f.intervalMs) != null ? _g : DEFAULT_HEARTBEAT_INTERVAL_MS,
        timeoutMs: (_i = (_h = options.heartbeat) == null ? void 0 : _h.timeoutMs) != null ? _i : DEFAULT_HEARTBEAT_TIMEOUT_MS
      },
      reconnect: {
        enabled: (_k = (_j = options.reconnect) == null ? void 0 : _j.enabled) != null ? _k : true,
        initialDelayMs: (_m = (_l = options.reconnect) == null ? void 0 : _l.initialDelayMs) != null ? _m : DEFAULT_RECONNECT_INITIAL_DELAY_MS,
        maxDelayMs: (_o = (_n = options.reconnect) == null ? void 0 : _n.maxDelayMs) != null ? _o : DEFAULT_RECONNECT_MAX_DELAY_MS,
        backoffFactor: (_q = (_p = options.reconnect) == null ? void 0 : _p.backoffFactor) != null ? _q : DEFAULT_RECONNECT_BACKOFF_FACTOR,
        maxAttempts: ((_r = options.reconnect) == null ? void 0 : _r.maxAttempts) === void 0 ? DEFAULT_RECONNECT_MAX_ATTEMPTS : options.reconnect.maxAttempts
      },
      dispatchMode: (_s = options.dispatchMode) != null ? _s : "manual" /* Manual */,
      compression: (_t = options.compression) != null ? _t : "lz4" /* Lz4 */,
      compressionCodec: options.compressionCodec,
      nameResolver: (_u = options.nameResolver) != null ? _u : defaultPacketNameResolver,
      transportFactory: (_v = options.transportFactory) != null ? _v : defaultTransportFactory,
      codec: options.codec
    };
    validatePositive(normalized.connectTimeoutMs, "ConnectTimeout");
    validatePositive(normalized.requestTimeoutMs, "RequestTimeout");
    if (normalized.maxAdmissionWaitMs !== void 0) {
      validatePositive(normalized.maxAdmissionWaitMs, "MaxAdmissionWait");
    }
    validatePositive(normalized.waitTimeoutMs, "WaitTimeout");
    validateHeartbeat(normalized.heartbeat);
    validateReconnect(normalized.reconnect);
    if (((_w = options.heartbeat) == null ? void 0 : _w.enabled) !== void 0 && typeof options.heartbeat.enabled !== "boolean") {
      throw connectorError(
        "validationFailed" /* ValidationFailed */,
        "Heartbeat enabled must be boolean."
      );
    }
    if (((_x = options.reconnect) == null ? void 0 : _x.enabled) !== void 0 && typeof options.reconnect.enabled !== "boolean") {
      throw connectorError(
        "validationFailed" /* ValidationFailed */,
        "Reconnect enabled must be boolean."
      );
    }
    if (options.compressionCodec !== void 0 && !hasMethods(options.compressionCodec, "compress", "decompress")) {
      throw connectorError("validationFailed" /* ValidationFailed */, "Compression codec is invalid.");
    }
    if (options.codec !== void 0 && !hasMethods(options.codec, "encode", "decode")) {
      throw connectorError("validationFailed" /* ValidationFailed */, "Payload codec is invalid.");
    }
    if (options.nameResolver !== void 0 && !hasMethods(options.nameResolver, "resolve")) {
      throw connectorError("validationFailed" /* ValidationFailed */, "Packet name resolver is invalid.");
    }
    if (options.transportFactory !== void 0 && !hasMethods(options.transportFactory, "connect")) {
      throw connectorError("validationFailed" /* ValidationFailed */, "Transport factory is invalid.");
    }
    if (!Object.values(ZlinkStreamDispatchMode).includes(normalized.dispatchMode)) {
      throw connectorError("validationFailed" /* ValidationFailed */, "DispatchMode is invalid.");
    }
    if (!Object.values(ZlinkStreamCompression).includes(normalized.compression)) {
      throw connectorError("validationFailed" /* ValidationFailed */, "Compression is invalid.");
    }
    validateCompressionCodec(normalized);
    return normalized;
  }
  var defaultPacketNameResolver = {
    resolve(payloadType) {
      const declared = payloadType.packetName;
      if (typeof declared === "string" && declared.length > 0) {
        return declared;
      }
      return payloadType.name;
    }
  };
  function validateCompressionCodec(options) {
    const compression = options.compression;
    if (compression === "none" /* None */) {
      if (options.compressionCodec !== void 0) {
        throw connectorError(
          "configurationError" /* ConfigurationError */,
          "compressionCodec cannot be set when compression is none."
        );
      }
    }
  }
  function validatePositive(value, name) {
    if (!Number.isFinite(value) || value <= 0) {
      throw connectorError("validationFailed" /* ValidationFailed */, `${name} must be positive.`);
    }
  }
  function hasMethods(value, ...names) {
    if (value === null || typeof value !== "object") return false;
    const candidate = value;
    return names.every((name) => typeof candidate[name] === "function");
  }
  function validateHeartbeat(options) {
    const intervalMs = options.intervalMs;
    const timeoutMs = options.timeoutMs;
    validatePositive(intervalMs, "Heartbeat interval");
    validatePositive(timeoutMs, "Heartbeat timeout");
  }
  function validateReconnect(options) {
    validatePositive(options.initialDelayMs, "Reconnect InitialDelay");
    validatePositive(options.maxDelayMs, "Reconnect MaxDelay");
    validatePositive(options.backoffFactor, "Reconnect BackoffFactor");
    const maxAttempts = options.maxAttempts;
    if (maxAttempts !== null && !(Number.isFinite(maxAttempts) && maxAttempts > 0)) {
      throw connectorError(
        "validationFailed" /* ValidationFailed */,
        "Reconnect MaxAttempts must be null or positive."
      );
    }
  }

  // packages/stream-connector/src/Runtime/ZlinkStreamPendingRequests.ts
  var MAX_TIMER_DELAY_MS = 2147483647;
  var QUEUE_SILENCE_MS = 15e3;
  var ZlinkStreamPendingRequests = class {
    constructor(sendEnqueue, onQueued, onPosition) {
      this.sendEnqueue = sendEnqueue;
      this.onQueued = onQueued;
      this.onPosition = onPosition;
      __publicField(this, "nextRequestSeq", 1n);
      __publicField(this, "active", /* @__PURE__ */ new Set());
      __publicField(this, "attempts", /* @__PURE__ */ new Map());
      __publicField(this, "queue");
    }
    submit(options) {
      const packetName = options.packetName;
      const signal = options.signal;
      const timeoutMs = Number.isFinite(options.timeoutMs) ? Math.max(1, options.timeoutMs) : 1;
      const writeLifetime = new AbortController();
      let requestSeq;
      let timer;
      let deadline = Infinity;
      let firstRejectionAt;
      let ticket;
      let resolve;
      let reject;
      const promise = new Promise((accept, fail) => {
        resolve = accept;
        reject = fail;
      });
      const timeoutError = () => connectorError("requestTimeout" /* RequestTimeout */, `Request '${packetName}' timed out.`);
      const removeAttempt = () => {
        if (requestSeq === void 0) return;
        this.attempts.delete(requestSeq);
        requestSeq = void 0;
      };
      const finish = () => {
        if (!this.active.delete(pending)) return false;
        removeAttempt();
        clearTimeout(timer);
        this.removeQueueWaiter(pending);
        signal == null ? void 0 : signal.removeEventListener("abort", cancel);
        writeLifetime.abort();
        return true;
      };
      const cancel = () => pending.reject(connectorError("disconnected" /* Disconnected */, "Operation canceled."));
      const schedule = (retryAt = Infinity) => {
        clearTimeout(timer);
        const queue = this.queue;
        const watchesQueue = queue !== void 0 && queue.waiting.values().next().value === pending;
        const wakeAt = Math.min(deadline, retryAt, watchesQueue ? queue.wakeAt : Infinity);
        timer = setTimeout(
          () => {
            const now = performance.now();
            if (pending.expireIfDue(now)) return;
            if (watchesQueue && now >= queue.wakeAt) this.enqueue(queue, now);
            else if (now >= retryAt) sendAttempt(true);
            else schedule(retryAt);
          },
          Math.min(Math.ceil(wakeAt - performance.now()), MAX_TIMER_DELAY_MS)
        );
      };
      const sendAttempt = (retry) => {
        if (this.nextRequestSeq > UINT64_MAX) {
          pending.reject(
            connectorError("sendFailed" /* SendFailed */, "Request sequence is exhausted.")
          );
          return;
        }
        requestSeq = this.nextRequestSeq++;
        this.attempts.set(requestSeq, pending);
        if (retry) schedule();
        void options.send(
          requestSeq,
          {
            signal: writeLifetime.signal,
            onAccepted: retry ? void 0 : () => {
              deadline = performance.now() + timeoutMs;
              schedule();
            },
            beforeWrite: retry ? () => {
              if (performance.now() >= deadline) throw timeoutError();
            } : void 0,
            onFailure: pending.reject
          },
          ticket
        ).catch(pending.reject);
      };
      const beginAdmissionWait = (receivedAt) => {
        var _a;
        removeAttempt();
        firstRejectionAt != null ? firstRejectionAt : firstRejectionAt = receivedAt;
        deadline = Math.min(deadline, firstRejectionAt + ((_a = options.maxAdmissionWaitMs) != null ? _a : timeoutMs));
      };
      const pending = {
        resolve: (value, metadata) => {
          if (pending.expireIfDue(performance.now())) return;
          const payload = value();
          if (finish()) resolve({ name: packetName, metadata, payload });
        },
        reject: (error) => {
          if (finish()) reject(error);
        },
        expireIfDue: (now) => {
          if (now < deadline) return false;
          pending.reject(timeoutError());
          return true;
        },
        waitForAdmission: (retryAfterMs, receivedAt) => {
          beginAdmissionWait(receivedAt);
          schedule(receivedAt + retryAfterMs + Math.floor(Math.random() * 51));
          options.onAdmissionWaiting(retryAfterMs);
        },
        waitForQueue: (receivedAt) => {
          beginAdmissionWait(receivedAt);
          ticket = void 0;
          this.waitInQueue(pending, receivedAt);
        },
        scheduleQueueWake: () => schedule(),
        retryWithTicket: (issued) => {
          if (pending.expireIfDue(performance.now())) return;
          ticket = issued;
          sendAttempt(true);
        }
      };
      this.active.add(pending);
      signal == null ? void 0 : signal.addEventListener("abort", cancel, { once: true });
      if ((signal == null ? void 0 : signal.aborted) === true) cancel();
      else sendAttempt(false);
      return promise;
    }
    /* Stream connector spec §5.2 matches replies by the current request sequence. */
    resolve(requestSeq, value, metadata) {
      var _a;
      (_a = this.attempts.get(requestSeq)) == null ? void 0 : _a.resolve(value, metadata);
    }
    reject(requestSeq, error, retryAfter, receivedAt = performance.now(), queueRequired) {
      var _a;
      const queue = this.queue;
      if (((_a = queue == null ? void 0 : queue.attempt) == null ? void 0 : _a.seq) === requestSeq) {
        const request = queue.attempt.request;
        this.clearEnqueue(queue);
        if (!request.expireIfDue(receivedAt)) {
          request.reject(connectorError(error.code, error.message, error.cause));
        }
        return true;
      }
      const pending = this.attempts.get(requestSeq);
      if (pending === void 0) return false;
      if (pending.expireIfDue(receivedAt)) return true;
      if (queueRequired !== void 0) {
        if (queueRequired === "1" && retryAfter === void 0) {
          pending.waitForQueue(receivedAt);
        } else {
          pending.reject(
            connectorError(
              "frameDecodeFailed" /* FrameDecodeFailed */,
              "Invalid admission queue metadata."
            )
          );
        }
      } else if (retryAfter === void 0) {
        pending.reject(connectorError(error.code, error.message, error.cause));
      } else {
        const retryAfterMs = Number(retryAfter);
        if (!Number.isInteger(retryAfterMs) || retryAfterMs < 0 || retryAfterMs > MAX_TIMER_DELAY_MS || String(retryAfterMs) !== retryAfter) {
          pending.reject(
            connectorError(
              "frameDecodeFailed" /* FrameDecodeFailed */,
              "Invalid authentication admission retry delay."
            )
          );
        } else {
          pending.waitForAdmission(retryAfterMs, receivedAt);
        }
      }
      return true;
    }
    failAll(error) {
      if (this.queue !== void 0) {
        const queue = this.queue;
        this.queue = void 0;
        this.clearEnqueue(queue);
      }
      for (const pending of this.active) {
        pending.reject(connectorError(error.code, error.message, error.cause));
      }
    }
    resolveEnqueue(seq, codec, payload) {
      var _a;
      const queue = this.queue;
      if (((_a = queue == null ? void 0 : queue.attempt) == null ? void 0 : _a.seq) !== seq) return false;
      const request = queue.attempt.request;
      this.clearEnqueue(queue);
      if (!this.hasQueueWaiters(queue, performance.now())) return true;
      try {
        this.acceptQueuePayload(queue, decodeAdmissionQueue(codec, payload), false);
      } catch (error) {
        request.reject(error);
      }
      return true;
    }
    receiveQueuePush(name, codec, payload) {
      const queue = this.queue;
      if (queue === void 0) return;
      if (!this.hasQueueWaiters(queue, performance.now())) return;
      let value;
      try {
        value = decodeAdmissionQueue(codec, payload, name);
      } catch (error) {
        for (const request of queue.waiting) request.reject(error);
        throw error;
      }
      this.acceptQueuePayload(queue, value, true);
    }
    waitInQueue(request, now) {
      if (this.queue !== void 0) {
        this.queue.waiting.add(request);
        request.scheduleQueueWake();
        return;
      }
      const queue = { waiting: /* @__PURE__ */ new Set([request]), wakeAt: now };
      this.queue = queue;
      this.onQueued();
      this.enqueue(queue, now);
    }
    enqueue(queue, now) {
      const request = queue.waiting.values().next().value;
      if (request === void 0 || this.queue !== queue) return;
      this.clearEnqueue(queue);
      if (this.nextRequestSeq > UINT64_MAX) {
        const error = connectorError(
          "sendFailed" /* SendFailed */,
          "Request sequence is exhausted."
        );
        for (const waiting of queue.waiting) waiting.reject(error);
        return;
      }
      const seq = this.nextRequestSeq++;
      const lifetime = new AbortController();
      queue.attempt = { seq, request, lifetime };
      queue.wakeAt = now + QUEUE_SILENCE_MS;
      request.scheduleQueueWake();
      void this.sendEnqueue(seq, {
        signal: lifetime.signal,
        beforeWrite: () => {
          if (!this.hasQueueWaiters(queue, performance.now())) {
            throw connectorError("requestTimeout" /* RequestTimeout */, "Admission queue wait ended.");
          }
        }
      }).catch((error) => {
        var _a;
        if (((_a = queue.attempt) == null ? void 0 : _a.seq) !== seq) return;
        this.clearEnqueue(queue);
        request.reject(error);
      });
    }
    acceptQueuePayload(queue, value, push) {
      var _a;
      const now = performance.now();
      if ("ticket" in value) {
        this.queue = void 0;
        this.clearEnqueue(queue);
        for (const request of queue.waiting) request.retryWithTicket(value.ticket);
        return;
      }
      if (push) {
        queue.wakeAt = now + QUEUE_SILENCE_MS;
        (_a = queue.waiting.values().next().value) == null ? void 0 : _a.scheduleQueueWake();
      }
      this.onPosition(value);
    }
    hasQueueWaiters(queue, now) {
      if (this.queue !== queue) return false;
      for (const request of queue.waiting) request.expireIfDue(now);
      return this.queue === queue;
    }
    removeQueueWaiter(request) {
      const queue = this.queue;
      if (queue === void 0) return;
      const leader = queue.waiting.values().next().value;
      if (!queue.waiting.delete(request) || leader !== request) return;
      const next = queue.waiting.values().next().value;
      if (next === void 0) {
        this.queue = void 0;
        this.clearEnqueue(queue);
      } else {
        next.scheduleQueueWake();
      }
    }
    clearEnqueue(queue) {
      const attempt = queue.attempt;
      queue.attempt = void 0;
      attempt == null ? void 0 : attempt.lifetime.abort();
    }
  };

  // packages/stream-connector/src/Runtime/ZlinkStreamActors.ts
  var ACTOR_BOUND = ZlinkStreamControlPacket.ActorBound;
  var ACTOR_UNBOUND = ZlinkStreamControlPacket.ActorUnbound;
  var ACTOR_GENERATION = ZlinkStreamControlPacket.ActorGeneration;
  var zlinkStreamActorBinding = Symbol("zlink.stream.actorBinding");
  var DefaultZlinkStreamActor = class {
    constructor(connector, actorId, slot) {
      this.connector = connector;
      this.actorId = actorId;
      this.slot = slot;
      __publicField(this, "bound", true);
      /**
       * The slot's binding generation, only from `$zlink.actor.generation` (spec 32 §5.6); the
       * connector never makes one up. It is unset between `$zlink.actor.bound` and that control.
       */
      __publicField(this, "bindingGeneration");
    }
    get isBound() {
      return this.bound;
    }
    send(payload, messageType) {
      this.ensureBound();
      return this.connector.sendForActor(this, payload, messageType);
    }
    request(payload, messageType) {
      this.ensureBound();
      return this.connector.requestForActor(this, payload, messageType);
    }
    on(nameOrType, handler, messageType) {
      return this.connector.onActorMessage(this, nameOrType, handler, messageType);
    }
    ensureBound() {
      if (!this.bound) {
        throw connectorError(
          "validationFailed" /* ValidationFailed */,
          `Actor '${this.actorId}' is no longer bound.`
        );
      }
    }
    close() {
      this.bound = false;
    }
  };
  var ZlinkStreamActors = class {
    constructor(connector, receivedMessages, events) {
      this.connector = connector;
      this.receivedMessages = receivedMessages;
      this.events = events;
      __publicField(this, "bySlot", /* @__PURE__ */ new Map());
      __publicField(this, "byId", /* @__PURE__ */ new Map());
      __publicField(this, "boundHandlers", /* @__PURE__ */ new Set());
      __publicField(this, "unboundHandlers", /* @__PURE__ */ new Set());
    }
    get snapshot() {
      return Object.freeze(Array.from(this.bySlot.values()));
    }
    find(actorId) {
      return this.byId.get(actorId);
    }
    onBound(handler) {
      return registerHandler(this.boundHandlers, handler);
    }
    onUnbound(handler) {
      return registerHandler(this.unboundHandlers, handler);
    }
    processControl(name, payload, signal) {
      if (name === ACTOR_BOUND) {
        this.bind(payload, signal);
        return true;
      }
      if (name === ACTOR_UNBOUND) {
        this.unbind(payload, signal);
        return true;
      }
      if (name === ACTOR_GENERATION) {
        this.setBindingGeneration(payload);
        return true;
      }
      return false;
    }
    /** The bound Actor of a slot, or undefined; unlike {@link resolve} it never throws. */
    findSlot(slot) {
      return this.bySlot.get(slot);
    }
    setBindingGeneration(payload) {
      let decoded;
      try {
        decoded = decodeStreamWireActorGenerationPayload(payload);
      } catch (cause) {
        throw invalidControl("Actor generation control payload is invalid.");
      }
      const actor = this.bySlot.get(decoded.slot);
      if (actor === void 0) throw invalidControl(`Actor slot '${decoded.slot}' is not bound.`);
      actor.bindingGeneration = decoded.generation;
    }
    resolve(slot) {
      const actor = this.bySlot.get(slot);
      if (actor === void 0) {
        throw connectorError(
          "frameDecodeFailed" /* FrameDecodeFailed */,
          `Actor slot '${slot}' is not bound.`
        );
      }
      return actor;
    }
    closeAll(signal) {
      for (const actor of this.bySlot.values()) {
        this.bySlot.delete(actor.slot);
        this.byId.delete(actor.actorId);
        actor.close();
        this.queue(this.unboundHandlers, actor, signal);
      }
    }
    bind(payload, signal) {
      let binding;
      try {
        binding = decodeStreamWireActorBoundPayload(payload);
      } catch (cause) {
        throw connectorError(
          "frameDecodeFailed" /* FrameDecodeFailed */,
          cause instanceof Error ? cause.message : "Actor bound payload is invalid.",
          cause instanceof Error ? cause.cause : void 0
        );
      }
      const slot = binding.slot;
      const actorId = binding.actorId;
      if (actorId.length === 0 || this.bySlot.has(slot) || this.byId.has(actorId)) {
        throw invalidControl("Actor bound identity is already in use.");
      }
      const actor = new DefaultZlinkStreamActor(this.connector, actorId, slot);
      this.bySlot.set(slot, actor);
      this.byId.set(actorId, actor);
      this.queue(this.boundHandlers, actor, signal);
    }
    unbind(payload, signal) {
      let slot;
      try {
        slot = decodeStreamWireActorUnboundPayload(payload);
      } catch (cause) {
        throw connectorError(
          "frameDecodeFailed" /* FrameDecodeFailed */,
          cause instanceof Error ? cause.message : "Actor unbound payload is invalid."
        );
      }
      const actor = this.bySlot.get(slot);
      if (slot === 0 || actor === void 0) {
        throw invalidControl(`Actor slot '${slot}' is not bound.`);
      }
      this.bySlot.delete(slot);
      this.byId.delete(actor.actorId);
      actor.close();
      this.queue(this.unboundHandlers, actor, signal);
    }
    queue(handlers, actor, signal) {
      this.receivedMessages.enqueueCallback(
        () => {
          for (const { handler } of currentRegistrations(handlers)) {
            this.events.runUserCallback(
              () => handler(actor, signal),
              "Actor lifecycle handler failed.",
              signal
            );
          }
        },
        () => handlers.size
      );
    }
  };
  function invalidControl(message) {
    return connectorError("frameDecodeFailed" /* FrameDecodeFailed */, message);
  }

  // packages/stream-connector/src/Runtime/ZlinkStreamReceivedMessages.ts
  function receives(registration, message) {
    return registration.actor === void 0 || registration.actor.isBound && registration.actor === message[zlinkStreamActorBinding];
  }
  var ZlinkStreamReceivedMessages = class {
    /**
     * @param deliverOnArrival `Immediate` runs registered handlers on the receive
     *   path; `Manual` leaves them queued until {@link pump} runs them on the
     *   caller's thread (spec stream-connector 32 §7). Wait surfaces observe the
     *   queue in both modes, so they never depend on this flag.
     */
    constructor(events, deliverOnArrival) {
      this.events = events;
      this.deliverOnArrival = deliverOnArrival;
      __publicField(this, "handlers", /* @__PURE__ */ new Map());
      __publicField(this, "observers", /* @__PURE__ */ new Map());
      // A handler can be registered after messages for another name arrive, so the
      // queue is not a simple FIFO. Tombstones let us remove a deliverable entry
      // without shifting every later message on the hot receive path.
      __publicField(this, "queue", []);
      __publicField(this, "deliverable", []);
      __publicField(this, "queueHead", 0);
      __publicField(this, "queuedCount", 0);
      // True for as long as `pump` is on the stack. It
      // marks the execution context a registered handler runs in, so a `dispatch`
      // made from inside a handler is recognised as re-entry rather than a fresh
      // pump. It is not a lock: a single event loop admits no second thread, and
      // nothing ever waits for this flag to fall.
      __publicField(this, "draining", false);
      // Spec stream-connector 32 §10: arrivals per packet name on the current
      // connection. It is raised where a packet arrives, never where one is taken,
      // so consuming does not lower it and the dispatch mode does not change it.
      __publicField(this, "receivedCounts", /* @__PURE__ */ new Map());
    }
    /**
     * @param actor The Actor handle that registers the handler, if any. Its
     *   handler receives only that Actor's packets.
     */
    on(name, handler, actor) {
      validateName(name);
      let set = this.handlers.get(name);
      if (set === void 0) {
        set = /* @__PURE__ */ new Set();
        this.handlers.set(name, set);
      }
      const registration = { handle: handler, actor };
      set.add(registration);
      let newlyDeliverable = false;
      for (let index = this.queueHead; index < this.queue.length; index += 1) {
        const queued = this.queue[index];
        if ((queued == null ? void 0 : queued.kind) === "message" && queued.indexed !== true && queued.message.name === name && receives(registration, queued.message)) {
          this.indexDeliverable(index);
          newlyDeliverable = true;
        }
      }
      if (this.deliverOnArrival && newlyDeliverable) {
        queueMicrotask(() => this.pump());
      }
      return subscription(() => {
        set.delete(registration);
        if (set.size === 0 && this.handlers.get(name) === set) {
          this.handlers.delete(name);
        }
      });
    }
    /**
     * Registers a wait surface over the receive queue. Spec stream-connector 32
     * §7: these are not registered callbacks — they observe and consume the
     * packets the queue has not delivered yet, in both dispatch modes, so
     * `Manual` needs no dispatch pump to complete a wait. The queue is scanned in
     * a microtask so a message that arrived before the wait started is still
     * observed, and so the caller has its subscription in hand by then.
     *
     * @param onConnectionEnded Called, instead of {@link observer}, when
     *   {@link connectionEnded} abandons this registration because the
     *   connection it was watching ended before a message matched (spec
     *   stream-connector 32 §10.1.1: "연결이 끝나 대기를 이어갈 수 없으면
     *   `Disconnected`다", released when that connection ends).
     * @param expireIfDue Ends the wait and returns true when its deadline has
     *   passed. An arriving message asks it first, because a suspended
     *   application runs the timer of the wait late (spec §2.2).
     */
    observe(name, observer, onConnectionEnded, expireIfDue) {
      validateName(name);
      let set = this.observers.get(name);
      if (set === void 0) {
        set = /* @__PURE__ */ new Set();
        this.observers.set(name, set);
      }
      const registration = {
        consume: observer,
        onConnectionEnded,
        expireIfDue
      };
      set.add(registration);
      queueMicrotask(() => {
        var _a;
        if (((_a = this.observers.get(name)) == null ? void 0 : _a.has(registration)) === true) {
          this.offerQueued(name, registration);
        }
      });
      return subscription(() => {
        set.delete(registration);
        if (set.size === 0 && this.observers.get(name) === set) {
          this.observers.delete(name);
        }
      });
    }
    /** Spec stream-connector 32 §10: arrivals under `name` on this connection. */
    receivedCount(name) {
      var _a;
      return (_a = this.receivedCounts.get(name)) != null ? _a : 0;
    }
    /**
     * Rebaselines the queue for a connection that was just established. Spec
     * stream-connector 32 §10 (line ~649): the reference point is the moment a
     * connection is established, so counts restart at 0 and whatever the
     * previous connection left unconsumed goes with it — keeping the queue
     * while only the counts reset would let counts and queue describe two
     * different connections, and let `waitFor` hand back a packet from before
     * the drop as if the new connection had delivered it.
     *
     * `ZlinkStreamMessage`/`ZlinkStreamEncodedPayload` are plain data (name,
     * metadata, a `Uint8Array` payload) with no dispose/close of their own —
     * unlike Java's queued frames, which `closeMessage` releases — so dropping
     * the queue's references is the whole of the release here.
     *
     * Wait surfaces are not touched here. The ones of the previous connection
     * were released by {@link connectionEnded} when that connection ended, and
     * one registered since then is waiting for this connection.
     */
    resetForNewConnection() {
      this.receivedCounts.clear();
      const submittedCallbacks = this.queue.slice(this.queueHead).filter((item) => (item == null ? void 0 : item.kind) === "callback");
      this.queue.length = 0;
      this.queue.push(...submittedCallbacks);
      this.queueHead = 0;
      this.queuedCount = submittedCallbacks.length;
      this.deliverable.length = 0;
      for (let index = 0; index < this.queue.length; index += 1) {
        this.queue[index].indexed = false;
        this.indexDeliverable(index);
      }
    }
    /**
     * Releases every registered wait surface because the connection it was
     * watching has ended — a transport loss, a server close, or `close()`.
     * Spec stream-connector 32 §10.1.1: "푸는 시점은 연결이 끝난 때이지 다음
     * 연결이 성립한 때가 아니다". The release belongs to the ending, so a wait
     * does not hang until its own timeout when no next connection comes
     * (reconnect off, attempts spent) and does not silently rebind to the next
     * one when it does. The queue and the counts stay: they are rebaselined by
     * the next {@link resetForNewConnection}, not by the ending (§10).
     */
    connectionEnded() {
      if (this.observers.size === 0) {
        return;
      }
      const abandoned = Array.from(this.observers.values()).flatMap((set) => Array.from(set));
      this.observers.clear();
      for (const registration of abandoned) {
        registration.onConnectionEnded();
      }
    }
    enqueue(message, signal) {
      var _a, _b;
      this.receivedCounts.set(message.name, ((_a = this.receivedCounts.get(message.name)) != null ? _a : 0) + 1);
      for (const registration of Array.from((_b = this.observers.get(message.name)) != null ? _b : [])) {
        if (!registration.expireIfDue() && registration.consume(message)) {
          return;
        }
      }
      this.queue.push({ kind: "message", message, signal });
      this.queuedCount += 1;
      this.indexDeliverable(this.queue.length - 1);
      if (this.deliverOnArrival) {
        this.pump();
      }
    }
    /**
     * @param callbacks The number of handler calls `callback` makes when it runs
     *   with the handlers registered at that moment; a callback that runs a set
     *   of handlers reads the set's size. One callback by default.
     */
    enqueueCallback(callback, callbacks = () => 1) {
      this.queue.push({ kind: "callback", callback, callbacks });
      this.queuedCount += 1;
      this.indexDeliverable(this.queue.length - 1);
      if (this.deliverOnArrival) {
        this.pump();
      }
    }
    /**
     * Runs the registered handlers the receive path left queued. `Manual` calls
     * this from `dispatch`; `Immediate` drains on arrival.
     *
     * The drain is synchronous: the connector does not wait for a handler
     * (spec stream-connector 32 §7), so nothing inside it awaits. A handler that
     * calls `dispatch` arrives back here from inside the drain it was started by;
     * the running loop already takes every deliverable entry, so returning is the
     * whole of the correct behaviour.
     */
    pump() {
      if (this.draining) {
        return;
      }
      this.draining = true;
      try {
        for (let index = this.findDeliverableIndex(); index >= 0; index = this.findDeliverableIndex()) {
          const queued = this.queue[index];
          if (queued === void 0) continue;
          this.removeAt(index);
          if (queued.kind === "callback") {
            this.events.runUserCallback(queued.callback, "Connector callback failed.");
            continue;
          }
          const message = queued.message;
          const signal = queued.signal;
          const handlers = this.receiversOf(message);
          for (const handler of currentRegistrations(this.handlers.get(message.name), handlers)) {
            if (!receives(handler, message)) continue;
            this.events.runUserCallback(
              () => handler.handle(message, signal),
              "Typed message handler failed.",
              signal
            );
          }
        }
      } finally {
        this.draining = false;
      }
    }
    /**
     * True while a registered callback runs from {@link pump}: the execution
     * context spec stream-connector 32 §7 calls "inside a handler".
     */
    get dispatching() {
      return this.draining;
    }
    get pendingCallbacks() {
      let count = 0;
      for (let index = this.queueHead; index < this.queue.length; index += 1) {
        const queued = this.queue[index];
        if ((queued == null ? void 0 : queued.kind) === "callback" && queued.callbacks() > 0) count += 1;
        if ((queued == null ? void 0 : queued.kind) === "message" && this.receiversOf(queued.message).length > 0) count += 1;
      }
      return count;
    }
    offerQueued(name, registration) {
      for (let index = this.queueHead; index < this.queue.length; index += 1) {
        const queued = this.queue[index];
        if (queued === void 0 || queued.kind !== "message" || queued.message.name !== name) {
          continue;
        }
        if (!registration.consume(queued.message)) {
          continue;
        }
        this.removeAt(index);
        return;
      }
    }
    removeAt(index) {
      this.queue[index] = void 0;
      this.queuedCount -= 1;
      this.advanceHead();
      this.compactQueue();
    }
    findDeliverableIndex() {
      while (this.deliverable.length > 0) {
        const index = this.deliverable[0];
        const queued = this.queue[index];
        if (this.isDeliverable(queued)) {
          return index;
        }
        if (queued !== void 0) queued.indexed = false;
        this.removeDeliverable();
      }
      return -1;
    }
    indexDeliverable(index) {
      const queued = this.queue[index];
      if (queued === void 0 || !this.isDeliverable(queued) || queued.indexed === true) return;
      queued.indexed = true;
      let position = this.deliverable.length;
      this.deliverable.push(index);
      while (position > 0) {
        const parent = Math.floor((position - 1) / 2);
        if (this.deliverable[parent] <= index) break;
        this.deliverable[position] = this.deliverable[parent];
        position = parent;
      }
      this.deliverable[position] = index;
    }
    isDeliverable(queued) {
      return (queued == null ? void 0 : queued.kind) === "callback" || (queued == null ? void 0 : queued.kind) === "message" && this.receiversOf(queued.message).length > 0;
    }
    /**
     * Spec stream-connector 32 §7 and §10: the handlers that receive `message`
     * are the connector handlers for its name and the handle handlers of the
     * Actor it carries. A packet no handler receives stays in the queue for the
     * wait surfaces. This is the one place that decides it.
     */
    receiversOf(message) {
      const set = this.handlers.get(message.name);
      if (set === void 0) return [];
      return Array.from(set).filter((registration) => receives(registration, message));
    }
    removeDeliverable() {
      if (this.deliverable.length === 0) return;
      const last = this.deliverable.pop();
      if (this.deliverable.length === 0) return;
      let position = 0;
      for (; ; ) {
        const left = position * 2 + 1;
        if (left >= this.deliverable.length) break;
        const right = left + 1;
        const child = right < this.deliverable.length && this.deliverable[right] < this.deliverable[left] ? right : left;
        if (this.deliverable[child] >= last) break;
        this.deliverable[position] = this.deliverable[child];
        position = child;
      }
      this.deliverable[position] = last;
    }
    advanceHead() {
      while (this.queueHead < this.queue.length && this.queue[this.queueHead] === void 0) {
        this.queueHead += 1;
      }
    }
    compactQueue() {
      if (this.queuedCount === 0) {
        this.queue.length = 0;
        this.queueHead = 0;
        this.deliverable.length = 0;
        return;
      }
      const removed = this.queue.length - this.queuedCount;
      if (shouldCompactBackingArray(removed, this.queue.length)) {
        let destination = 0;
        for (let source = this.queueHead; source < this.queue.length; source += 1) {
          const queued = this.queue[source];
          if (queued !== void 0) this.queue[destination++] = queued;
        }
        this.queue.length = destination;
        this.queueHead = 0;
        this.deliverable.length = 0;
        for (let index = 0; index < this.queue.length; index += 1) {
          const queued = this.queue[index];
          if (queued === void 0) continue;
          queued.indexed = false;
          this.indexDeliverable(index);
        }
      }
    }
  };

  // packages/stream-connector/src/Runtime/ZlinkStreamFrameSender.ts
  var ZLINK_STREAM_MAX_UNRELIABLE_BODY = 890;
  function ignoreUnreliableCompletion() {
  }
  var ZlinkStreamConnectionWriteQueue = class {
    /**
     * @param writeFailed Ends the connection whose transport write failed (spec
     *   stream-connector 32 §9: a transport write failure ends the connection as
     *   `TransportError`).
     */
    constructor(connection, writeFailed) {
      this.connection = connection;
      this.writeFailed = writeFailed;
      __publicField(this, "queue", /* @__PURE__ */ new Set());
      // Only the latest unreliable frame per channel waits here; a newer one replaces it.
      __publicField(this, "latestByChannel", /* @__PURE__ */ new Map());
      __publicField(this, "unreliableTurn", false);
      __publicField(this, "active");
    }
    enqueue(operation) {
      this.queue.add(operation);
      this.advance();
    }
    enqueueUnreliable(channel, operation) {
      this.latestByChannel.set(channel, operation);
      this.advance();
    }
    cancel(operation, error) {
      if (this.queue.delete(operation) || this.active === operation) operation.fail(error);
    }
    /**
     * Spec stream-connector 32 §7: when the connection ends, frames that have not
     * reached the transport are not written and the frame being written is not
     * waited for. The operations of both fail with `error`.
     */
    failAll(error) {
      const operations = Array.from(this.queue);
      if (this.active !== void 0) operations.unshift(this.active);
      this.queue.clear();
      this.latestByChannel.clear();
      this.active = void 0;
      for (const operation of operations) operation.fail(error);
    }
    advance() {
      var _a;
      while (this.active === void 0) {
        const next = this.takeNext();
        if (next === void 0) return;
        try {
          (_a = next.beforeWrite) == null ? void 0 : _a.call(next);
        } catch (error) {
          next.fail(error);
          continue;
        }
        this.start(next);
      }
    }
    takeNext() {
      if (this.unreliableTurn) {
        const turn = this.takeUnreliable();
        if (turn !== void 0) {
          this.unreliableTurn = false;
          return turn;
        }
      }
      for (const next of this.queue) {
        this.queue.delete(next);
        this.unreliableTurn = true;
        return next;
      }
      return this.takeUnreliable();
    }
    takeUnreliable() {
      for (const [channel, operation] of this.latestByChannel) {
        this.latestByChannel.delete(channel);
        return operation;
      }
      return void 0;
    }
    start(next) {
      this.active = next;
      let write;
      try {
        write = Promise.resolve(this.connection.write(next.frame));
      } catch (error) {
        write = Promise.reject(error);
      }
      void write.then(
        () => next.complete(),
        (cause) => this.failWrite(next, cause)
      ).finally(() => {
        if (this.active !== next) return;
        this.active = void 0;
        this.advance();
      });
    }
    /**
     * Spec stream-connector 32 §9: a transport write failure is `SendFailed` for
     * the operation of that write, and it ends the connection. The ending fails
     * every other operation of the connection with `Disconnected`. A write that
     * fails after the connection already ended belongs to that ending, which has
     * already failed its operation with `Disconnected`.
     */
    failWrite(operation, cause) {
      if (this.active !== operation) return;
      const error = {
        code: "sendFailed" /* SendFailed */,
        message: `Frame write failed: ${cause instanceof Error ? cause.message : String(cause)}`,
        cause
      };
      operation.fail(new ZlinkStreamException(error));
      this.writeFailed(error);
    }
  };
  var ZlinkStreamFrameSender = class {
    constructor(protocol) {
      this.protocol = protocol;
      __publicField(this, "queues", /* @__PURE__ */ new Map());
    }
    async send(connection, kind, name, payload, metadata, compress, requestSeq, correlationId, actorSlot, options) {
      throwIfAborted(options == null ? void 0 : options.signal);
      await this.write(
        connection,
        this.protocol.encode(
          kind,
          name,
          payload,
          metadata,
          compress,
          requestSeq,
          correlationId,
          actorSlot
        ),
        options
      );
    }
    /**
     * Accepts one `Unreliable` (kind 6) message into the connection's latest-per-channel queue.
     * Header plus payload over {@link ZLINK_STREAM_MAX_UNRELIABLE_BODY} fails before any write. The
     * call completes on acceptance; nobody waits for the write and a replaced message is dropped.
     */
    sendUnreliable(connection, name, payload, metadata, actorSlot, channel, bindingGeneration) {
      const frame = this.protocol.encode(
        6 /* Unreliable */,
        name,
        payload,
        metadata,
        false,
        void 0,
        void 0,
        actorSlot,
        { channel, bindingGeneration }
      );
      const queue = this.queues.get(connection);
      if (queue === void 0) {
        throw connectorError("disconnected" /* Disconnected */, "Connector is not connected.");
      }
      if (frame.length - ZLINK_STREAM_FRAME_PREFIX_BYTES > ZLINK_STREAM_MAX_UNRELIABLE_BODY) {
        throw connectorError(
          "validationFailed" /* ValidationFailed */,
          `An unreliable message exceeds ${ZLINK_STREAM_MAX_UNRELIABLE_BODY} bytes of header and payload.`
        );
      }
      queue.enqueueUnreliable(channel, {
        frame,
        complete: ignoreUnreliableCompletion,
        fail: ignoreUnreliableCompletion
      });
    }
    createRequestSender(connection, name, payload, metadata, compress, correlationId, actorSlot) {
      let firstFrame;
      return async (requestSeq, options, ticket) => {
        throwIfAborted(options.signal);
        const frame = firstFrame === void 0 ? firstFrame = this.protocol.encode(
          2 /* Request */,
          name,
          payload,
          metadata,
          compress,
          requestSeq,
          correlationId,
          actorSlot
        ) : this.protocol.reencodeRequest(firstFrame, requestSeq, ticket);
        await this.write(connection, frame, options);
      };
    }
    /**
     * Writes a control frame (heartbeat ping or pong). A control frame belongs to
     * no operation: its write failure ends the connection through the write
     * queue like any other write (spec stream-connector 32 §9), and a connection
     * that has already ended does not write it. The promise settles when the
     * write has ended either way.
     */
    sendControl(connection, name) {
      const queue = this.queues.get(connection);
      if (queue === void 0) return Promise.resolve();
      const frame = this.protocol.encodeControl(name);
      return new Promise((resolve) => {
        queue.enqueue({ frame, complete: resolve, fail: () => resolve() });
      });
    }
    /**
     * Gives a connection that has just been established its own write queue.
     * `writeFailed` ends that connection when one of its transport writes fails.
     */
    open(connection, writeFailed) {
      this.queues.set(connection, new ZlinkStreamConnectionWriteQueue(connection, writeFailed));
    }
    /**
     * Ends the write queue of a connection that has ended, by close and by
     * transport loss alike. Every operation still in it fails with `error`.
     */
    failUnwritten(connection, error) {
      const queue = this.queues.get(connection);
      if (queue === void 0) return;
      this.queues.delete(connection);
      queue.failAll(error);
    }
    write(connection, frame, options = {}) {
      const signal = options.signal;
      const beforeWrite = options.beforeWrite;
      const onAccepted = options.onAccepted;
      const onFailure = options.onFailure;
      throwIfAborted(signal);
      const queue = this.queues.get(connection);
      if (queue === void 0) {
        throw connectorError("disconnected" /* Disconnected */, "Connector is not connected.");
      }
      let operation;
      let settled = false;
      const promise = new Promise((resolve, reject) => {
        const cleanup = () => signal == null ? void 0 : signal.removeEventListener("abort", onAbort);
        const onAbort = () => queue.cancel(
          operation,
          connectorError("disconnected" /* Disconnected */, "Operation canceled.")
        );
        operation = {
          frame,
          beforeWrite,
          complete: () => {
            if (settled) return;
            settled = true;
            cleanup();
            resolve();
          },
          fail: (error) => {
            if (settled) return;
            settled = true;
            cleanup();
            reject(error);
            onFailure == null ? void 0 : onFailure(error);
          }
        };
        signal == null ? void 0 : signal.addEventListener("abort", onAbort, { once: true });
        onAccepted == null ? void 0 : onAccepted();
        queue.enqueue(operation);
      });
      return promise;
    }
  };

  // packages/stream-connector/src/Runtime/Protocol/ZlinkSessionClosing.ts
  var ZLINK_SESSION_CLOSING = ZlinkStreamControlPacket.SessionClosing;

  // packages/stream-connector/src/Runtime/ZlinkStreamReceiveDispatcher.ts
  function closeReasonFor(error) {
    return error.code === "frameDecodeFailed" /* FrameDecodeFailed */ ? "ProtocolError" : "TransportError";
  }
  var ZlinkStreamConnectionEnd = class extends Error {
    constructor(error) {
      super(error.message);
      this.error = error;
    }
  };
  var ZlinkStreamReceiveDispatcher = class {
    constructor(protocol, pendingRequests, receivedMessages, frameSender, events, actors, serverClosing) {
      this.protocol = protocol;
      this.pendingRequests = pendingRequests;
      this.receivedMessages = receivedMessages;
      this.frameSender = frameSender;
      this.events = events;
      this.actors = actors;
      this.serverClosing = serverClosing;
      __publicField(this, "unreliableDrops", {
        unknownActorSlot: 0,
        actorGenerationUnavailable: 0,
        bindingGenerationMismatch: 0
      });
    }
    /**
     * @param isCurrent Tells whether the connection this batch was read from is
     *   still the connector's connection. It is asked again at the head of every
     *   frame, not only after the read: `dispatch` awaits application code —
     *   registered handlers in `Immediate`, the error handler on a failed frame —
     *   and a disconnect and reconnect can complete inside that await. Without
     *   the recheck the rest of a dead connection's batch lands on the new
     *   connection's state, and the §10 arrival counts, which start at 0 when a
     *   connection is established, take the stale frames on top.
     */
    async readAndDispatch(connection, signal, isCurrent) {
      if ((connection == null ? void 0 : connection.read) === void 0) {
        return { available: false, inbound: false };
      }
      let frameBytes;
      try {
        frameBytes = await connection.read(signal);
      } catch (cause) {
        if ((signal == null ? void 0 : signal.aborted) === true) throw cause;
        throw new ZlinkStreamConnectionEnd(
          toStreamError(cause, "disconnected" /* Disconnected */, "Transport read failed.")
        );
      }
      if (isCurrent !== void 0 && !isCurrent()) {
        return { available: false, inbound: false };
      }
      if (frameBytes === void 0) {
        return { available: false, inbound: false };
      }
      let frames;
      try {
        frames = this.protocol.decodeFrames(frameBytes);
      } catch (cause) {
        throw new ZlinkStreamConnectionEnd(
          toStreamError(cause, "frameDecodeFailed" /* FrameDecodeFailed */, "Frame decode failed.")
        );
      }
      for (const frame of frames) {
        if (isCurrent !== void 0 && !isCurrent()) {
          break;
        }
        try {
          await this.dispatch(connection, frame.header, frame.payload, signal);
        } catch (cause) {
          if (cause instanceof ZlinkStreamConnectionEnd) throw cause;
          const error = toStreamError(
            cause,
            "frameDecodeFailed" /* FrameDecodeFailed */,
            "Frame dispatch failed."
          );
          if (error.code === "frameDecodeFailed" /* FrameDecodeFailed */) {
            throw new ZlinkStreamConnectionEnd(error);
          }
          this.events.publishError(error, signal);
        }
      }
      return { available: true, inbound: true };
    }
    async dispatch(connection, header, payload, signal) {
      if (header.kind === 5 /* Control */) {
        await this.dispatchControl(connection, header, payload, signal);
        return;
      }
      if (header.kind === 6 /* Unreliable */) {
        this.dispatchUnreliable(header, payload, signal);
        return;
      }
      if (header.kind === 1 /* Send */ && (header.name === ADMISSION_POSITION || header.name === ADMISSION_TICKET)) {
        this.pendingRequests.receiveQueuePush(
          header.name,
          header.codec,
          () => this.protocol.decodePayload(header, payload)
        );
        return;
      }
      const actor = header.actorSlot === void 0 ? void 0 : this.actors.resolve(header.actorSlot);
      if (header.kind === 3 /* Response */ && header.requestSeq !== void 0) {
        if (this.pendingRequests.resolveEnqueue(
          header.requestSeq,
          header.codec,
          () => this.protocol.decodePayload(header, payload)
        ))
          return;
        try {
          this.pendingRequests.resolve(
            header.requestSeq,
            () => ({
              codec: header.codec,
              payload: this.protocol.decodePayload(header, payload)
            }),
            header.metadata
          );
        } catch (cause) {
          if (cause instanceof ZlinkStreamConnectionEnd) throw cause;
          const decodeError = toStreamError(
            cause,
            "decompressionFailed" /* DecompressionFailed */,
            "Decompression failed."
          );
          if (!this.pendingRequests.reject(header.requestSeq, decodeError)) {
            this.events.publishError(decodeError, signal);
          }
        }
        return;
      }
      if (header.kind === 4 /* Error */) {
        const receivedAt = performance.now();
        let error;
        let retryAfter;
        let queueRequired;
        try {
          const remote = decodeRemoteError(this.protocol.decodePayload(header, payload));
          error = remote;
          if (remote.cause.code === "unavailable") {
            retryAfter = header.metadata.get(ADMISSION_RETRY_AFTER);
            queueRequired = header.metadata.get(ADMISSION_QUEUE_REQUIRED);
          }
        } catch (cause) {
          if (cause instanceof ZlinkStreamConnectionEnd) throw cause;
          error = toStreamError(
            cause,
            "frameDecodeFailed" /* FrameDecodeFailed */,
            "Remote error payload is invalid."
          );
        }
        if (header.requestSeq === void 0 || !this.pendingRequests.reject(
          header.requestSeq,
          error,
          retryAfter,
          receivedAt,
          queueRequired
        )) {
          this.events.publishError(error, signal);
        }
        return;
      }
      if (header.kind === 1 /* Send */) {
        this.enqueueSend(header, payload, actor, signal);
      }
    }
    dispatchUnreliable(header, payload, signal) {
      let actor;
      let generation = 0;
      if (header.actorSlot !== void 0) {
        actor = this.actors.findSlot(header.actorSlot);
        if (actor === void 0) {
          this.unreliableDrops.unknownActorSlot += 1;
          return;
        }
        if (actor.bindingGeneration === void 0) {
          this.unreliableDrops.actorGenerationUnavailable += 1;
          return;
        }
        generation = actor.bindingGeneration;
      }
      if (header.bindingGeneration !== generation) {
        this.unreliableDrops.bindingGenerationMismatch += 1;
        return;
      }
      this.enqueueSend(header, payload, actor, signal);
    }
    enqueueSend(header, payload, actor, signal) {
      this.receivedMessages.enqueue(
        {
          name: header.name,
          metadata: header.metadata,
          payload: { codec: header.codec, payload: this.protocol.decodePayload(header, payload) },
          actorId: actor == null ? void 0 : actor.actorId,
          [zlinkStreamActorBinding]: actor
        },
        signal
      );
    }
    async dispatchControl(connection, header, payload, signal) {
      var _a;
      if (this.actors.processControl(header.name, payload, signal)) {
        return;
      }
      if (header.name === ZLINK_SESSION_CLOSING) {
        const closing = decodeStreamWireSessionClosing(payload);
        await ((_a = this.serverClosing) == null ? void 0 : _a.call(this, closing.closeReason));
        return;
      }
      if (header.name === ZLINK_STREAM_HEARTBEAT_PING) {
        await this.frameSender.sendControl(connection, ZLINK_STREAM_HEARTBEAT_PONG);
        return;
      }
      if (header.name === ZLINK_STREAM_HEARTBEAT_PONG) {
        return;
      }
      if (header.name.startsWith("$zlink.")) {
        return;
      }
      if (header.name !== ZLINK_STREAM_HEARTBEAT_PONG) {
        throw connectorError("frameDecodeFailed" /* FrameDecodeFailed */, "Unknown control packet.");
      }
    }
  };
  function decodeRemoteError(decodedPayload) {
    let decoded;
    try {
      decoded = JSON.parse(utf8Decode(decodedPayload));
    } catch (cause) {
      throw connectorError(
        "frameDecodeFailed" /* FrameDecodeFailed */,
        "Remote error payload must be a JSON object.",
        cause
      );
    }
    if (decoded === null || typeof decoded !== "object" || Array.isArray(decoded) || typeof decoded.code !== "string" || typeof decoded.message !== "string") {
      throw connectorError(
        "frameDecodeFailed" /* FrameDecodeFailed */,
        "Remote error payload must contain string code and message fields."
      );
    }
    const remote = decoded;
    return { code: "remoteError" /* RemoteError */, message: remote.message, cause: remote };
  }

  // packages/stream-connector/src/Runtime/ZlinkStreamConnectorLifecycle.ts
  var RECONNECT_JITTER_FLOOR = 0.5;
  function randomizedDelay(baseDelayMs) {
    return Math.round(
      baseDelayMs * (RECONNECT_JITTER_FLOOR + Math.random() * (1 - RECONNECT_JITTER_FLOOR))
    );
  }
  var ZlinkStreamConnectorLifecycle = class {
    constructor(options, pendingRequests, frameSender, receiveDispatcher, receivedMessages, actors, events) {
      this.options = options;
      this.pendingRequests = pendingRequests;
      this.frameSender = frameSender;
      this.receiveDispatcher = receiveDispatcher;
      this.receivedMessages = receivedMessages;
      this.actors = actors;
      this.events = events;
      __publicField(this, "receiveLoopAbort");
      __publicField(this, "receiveLoopSleeping", false);
      __publicField(this, "receiveLoopWake");
      __publicField(this, "receiveLoopSettled", []);
      __publicField(this, "currentConnection");
      __publicField(this, "connectionGeneration", 0);
      __publicField(this, "currentState", "created" /* Created */);
      __publicField(this, "heartbeatTimer");
      __publicField(this, "heartbeatTickRunning", false);
      __publicField(this, "lastInboundAt", 0);
      __publicField(this, "closeTask");
      __publicField(this, "connectTask");
      __publicField(this, "connectAbort");
      __publicField(this, "disconnectTask");
      __publicField(this, "closeRequested", false);
      __publicField(this, "disconnectedPublished", false);
      __publicField(this, "closeReasonValue");
    }
    get isConnected() {
      return this.currentState === "connected" /* Connected */;
    }
    get state() {
      return this.currentState;
    }
    get closeReason() {
      return this.closeReasonValue;
    }
    async connect(signal) {
      return await this.beginConnect(signal, false);
    }
    async reconnect() {
      return await this.beginConnect(void 0, true);
    }
    async beginConnect(signal, automaticReconnect) {
      var _a;
      throwIfAborted(signal);
      await ((_a = this.disconnectTask) == null ? void 0 : _a.catch(() => void 0));
      if (this.closeRequested || this.currentState === "closed" /* Closed */) {
        throw connectorError("disconnected" /* Disconnected */, "Connector is closed.");
      }
      if (this.currentState === "connected" /* Connected */) {
        return;
      }
      if (this.connectTask !== void 0) {
        return await this.connectTask;
      }
      this.connectTask = this.connectOnce(signal, automaticReconnect).finally(() => {
        this.connectTask = void 0;
      });
      return await this.connectTask;
    }
    /**
     * Spec stream-connector 32 §7: close does not wait for a connect attempt or a
     * reconnect delay to run its course. The attempts listen to one controller
     * the lifecycle owns; close aborts it, and the caller's signal is forwarded
     * to it.
     */
    async connectOnce(signal, automaticReconnect) {
      const attempts = new AbortController();
      const forwardAbort = () => attempts.abort();
      signal == null ? void 0 : signal.addEventListener("abort", forwardAbort, { once: true });
      this.connectAbort = attempts;
      this.setState(
        automaticReconnect ? "reconnecting" /* Reconnecting */ : "connecting" /* Connecting */,
        void 0,
        signal
      );
      try {
        const connection = await this.connectWithReconnect(attempts.signal, automaticReconnect);
        if (this.closeRequested) {
          await this.closeTransport(connection, void 0, signal);
          throw connectorError(
            "disconnected" /* Disconnected */,
            "Connector closed while connecting."
          );
        }
        this.currentConnection = connection;
        this.connectionGeneration += 1;
        const generation = this.connectionGeneration;
        this.frameSender.open(connection, (error) => {
          void this.disconnectForTransportFailure(error, connection, generation);
        });
        this.disconnectedPublished = false;
        this.receivedMessages.resetForNewConnection();
        this.lastInboundAt = Date.now();
        this.setState("connected" /* Connected */, void 0, signal);
        this.startHeartbeat();
        this.startReceiveLoop();
      } catch (cause) {
        if (this.closeRequested) {
          const message = cause instanceof Error ? cause.message : "Connector closed while connecting.";
          throw connectorError("disconnected" /* Disconnected */, message, cause);
        }
        if ((signal == null ? void 0 : signal.aborted) === true) {
          this.setState("disconnected" /* Disconnected */, void 0, signal);
          throwIfAborted(signal);
        }
        const error = toStreamError(cause, "connectTimeout" /* ConnectTimeout */, "Connect failed.");
        this.closeReasonValue = "TransportError";
        this.setState("disconnected" /* Disconnected */, error, signal);
        this.disconnectedPublished = false;
        this.publishDisconnected(signal);
        throw new ZlinkStreamException(error);
      } finally {
        signal == null ? void 0 : signal.removeEventListener("abort", forwardAbort);
        this.connectAbort = void 0;
      }
    }
    /**
     * Spec stream-connector 32 §7: a `close` called outside the registered
     * handlers and callbacks returns once the close work has ended. One called
     * from inside them returns right after starting it; the result goes to the
     * outside caller, so a callback never waits for the close of the path that
     * is running it.
     */
    async close(signal) {
      var _a;
      if (this.currentConnection !== void 0 || this.closeReasonValue === void 0) {
        this.closeReasonValue = "ClientClose";
      }
      this.closeRequested = true;
      if (this.closeTask === void 0 && this.currentState === "closed" /* Closed */) {
        return;
      }
      const closeTask = (_a = this.closeTask) != null ? _a : this.closeTask = this.closeOnce(signal).finally(() => {
        this.closeTask = void 0;
      });
      if (this.receivedMessages.dispatching) {
        void closeTask.catch(() => void 0);
        return;
      }
      return await closeTask;
    }
    async serverClosing(reason) {
      const error = {
        code: "disconnected" /* Disconnected */,
        message: `Server closed the session: ${reason}.`
      };
      await this.disconnectForTransportFailure(
        error,
        this.currentConnection,
        this.connectionGeneration,
        reason
      );
    }
    async closeOnce(signal) {
      var _a, _b, _c;
      (_a = this.connectAbort) == null ? void 0 : _a.abort();
      await ((_b = this.connectTask) == null ? void 0 : _b.catch(() => void 0));
      await ((_c = this.disconnectTask) == null ? void 0 : _c.catch(() => void 0));
      await this.tearDownConnection(
        { code: "disconnected" /* Disconnected */, message: "Connector closed." },
        signal
      );
    }
    /**
     * Spec stream-connector 32 §7: `dispatch` runs the callbacks the receive loop
     * queued, it does not drive the transport. Receiving is the receive loop's
     * job in both dispatch modes, which is what lets a `Manual` consumer complete
     * a `waitFor` without pumping, and what keeps this call from blocking on an
     * idle connection. In `Manual` it first lets the loop settle whatever has
     * already arrived, so a packet the transport is holding is delivered by this
     * pump rather than the next one.
     */
    async dispatch(signal) {
      throwIfAborted(signal);
      if (this.options.dispatchMode !== "immediate" /* Immediate */) {
        await this.settleReceiveLoop();
      }
      this.receivedMessages.pump();
    }
    connectionForSend() {
      if (this.currentConnection === void 0 || this.currentState !== "connected" /* Connected */) {
        throw connectorError("disconnected" /* Disconnected */, "Connector is not connected.");
      }
      return this.currentConnection;
    }
    async dispatchAvailable(connection, generation, signal) {
      throwIfAborted(signal);
      const result = await this.receiveDispatcher.readAndDispatch(
        connection,
        signal,
        () => this.isCurrentConnection(connection, generation)
      );
      if (result.inbound && this.isCurrentConnection(connection, generation)) {
        this.lastInboundAt = Date.now();
      }
      return result.available;
    }
    async connectWithReconnect(signal, automaticReconnect) {
      let attempt = 0;
      let delayMs = Math.min(
        this.options.reconnect.initialDelayMs,
        this.options.reconnect.maxDelayMs
      );
      let lastError;
      const maxAttempts = this.options.reconnect.enabled ? this.options.reconnect.maxAttempts : 1;
      const unlimited = maxAttempts === null;
      while (unlimited || attempt < maxAttempts) {
        if (automaticReconnect || attempt > 0) {
          await delay(randomizedDelay(delayMs), signal);
          delayMs = Math.min(
            this.options.reconnect.maxDelayMs,
            Math.ceil(delayMs * this.options.reconnect.backoffFactor)
          );
        }
        attempt += 1;
        try {
          return await this.options.transportFactory.connect(this.options, signal);
        } catch (cause) {
          lastError = toStreamError(cause, "connectTimeout" /* ConnectTimeout */, "Connect failed.");
          if (this.closeRequested || !this.options.reconnect.enabled || !unlimited && attempt >= maxAttempts) {
            break;
          }
          this.setState("reconnecting" /* Reconnecting */, lastError, signal);
        }
      }
      throw new ZlinkStreamException(
        lastError != null ? lastError : { code: "connectTimeout" /* ConnectTimeout */, message: "Connect failed." }
      );
    }
    startHeartbeat() {
      this.stopHeartbeat();
      if (!this.options.heartbeat.enabled) {
        return;
      }
      const timer = setInterval(() => {
        if (this.heartbeatTickRunning) {
          return;
        }
        this.heartbeatTickRunning = true;
        void this.runHeartbeatTick().finally(() => {
          if (this.heartbeatTimer === timer) {
            this.heartbeatTickRunning = false;
          }
        });
      }, this.options.heartbeat.intervalMs);
      this.heartbeatTimer = timer;
    }
    stopHeartbeat() {
      if (this.heartbeatTimer !== void 0) {
        clearInterval(this.heartbeatTimer);
        this.heartbeatTimer = void 0;
      }
      this.heartbeatTickRunning = false;
    }
    // Spec stream-connector 32 §7: the receive loop runs in both dispatch modes.
    // `Manual` only changes what the loop does with a frame — it queues the
    // registered callbacks instead of running them — never whether frames are
    // read off the transport.
    startReceiveLoop() {
      var _a;
      if (((_a = this.currentConnection) == null ? void 0 : _a.read) === void 0) {
        return;
      }
      this.stopReceiveLoop();
      const abort = new AbortController();
      const connection = this.currentConnection;
      const generation = this.connectionGeneration;
      this.receiveLoopAbort = abort;
      void this.runReceiveLoop(connection, generation, abort.signal);
    }
    stopReceiveLoop() {
      var _a;
      (_a = this.receiveLoopAbort) == null ? void 0 : _a.abort();
      this.receiveLoopAbort = void 0;
      this.receiveLoopSleeping = false;
      this.releaseReceiveLoopSettled();
    }
    async runReceiveLoop(connection, generation, signal) {
      try {
        while (this.shouldContinueReceiveLoop(connection, generation, signal)) {
          const dispatched = await this.dispatchAvailable(connection, generation, signal);
          if (!dispatched && this.shouldContinueReceiveLoop(connection, generation, signal)) {
            await this.sleepUntilWork(signal);
          }
        }
      } catch (cause) {
        if (signal.aborted) return;
        if (!(cause instanceof ZlinkStreamConnectionEnd)) throw cause;
        await this.disconnectForTransportFailure(cause.error, connection, generation);
      } finally {
        this.receiveLoopSleeping = false;
        this.releaseReceiveLoopSettled();
      }
    }
    // A transport whose read resolves only when a frame arrives parks the loop
    // inside that read; one that reports "nothing available" instead parks it
    // here. Both are the loop waiting for new data, and `dispatch` treats them
    // the same way.
    async sleepUntilWork(signal) {
      this.receiveLoopSleeping = true;
      this.releaseReceiveLoopSettled();
      try {
        await new Promise((resolve) => {
          const finish = () => {
            clearTimeout(timer);
            signal.removeEventListener("abort", onAbort);
            this.receiveLoopWake = void 0;
            resolve();
          };
          const onAbort = () => finish();
          const timer = setTimeout(finish, 1);
          signal.addEventListener("abort", onAbort, { once: true });
          this.receiveLoopWake = finish;
        });
      } finally {
        this.receiveLoopSleeping = false;
      }
    }
    // Returns once the loop has consumed everything the transport already had.
    // A loop that is mid-batch, or parked inside a read that has not produced a
    // frame, is already caught up, so only a sleeping loop is woken and awaited.
    async settleReceiveLoop() {
      var _a;
      if (this.receiveLoopAbort === void 0 || !this.receiveLoopSleeping) {
        return;
      }
      const settled = new Promise((resolve) => {
        this.receiveLoopSettled.push(resolve);
      });
      (_a = this.receiveLoopWake) == null ? void 0 : _a.call(this);
      await settled;
    }
    releaseReceiveLoopSettled() {
      for (const resolve of this.receiveLoopSettled.splice(0)) {
        resolve();
      }
    }
    shouldContinueReceiveLoop(connection, generation, signal) {
      return !signal.aborted && this.currentState === "connected" /* Connected */ && this.isCurrentConnection(connection, generation);
    }
    async runHeartbeatTick() {
      if (!this.isConnected) {
        return;
      }
      if (Date.now() - this.lastInboundAt > this.options.heartbeat.timeoutMs) {
        const error = { code: "disconnected" /* Disconnected */, message: "Heartbeat timed out." };
        await this.disconnectForTransportFailure(
          error,
          this.currentConnection,
          this.connectionGeneration,
          "HeartbeatTimeout"
        );
        return;
      }
      await this.frameSender.sendControl(this.connectionForSend(), ZLINK_STREAM_HEARTBEAT_PING);
    }
    /**
     * @param reason Given only where the reason is not read from `error`: a
     *   server `session-closing` and the heartbeat timeout. Every other ending
     *   takes it from {@link closeReasonFor}.
     */
    async disconnectForTransportFailure(error, origin, generation, reason) {
      if (this.closeRequested || this.currentState === "closed" /* Closed */) {
        return;
      }
      if (origin !== void 0 && !this.isCurrentConnection(origin, generation)) {
        return;
      }
      this.closeReasonValue = reason != null ? reason : closeReasonFor(error);
      if (this.disconnectTask !== void 0) {
        return await this.disconnectTask;
      }
      let resolve;
      let reject;
      const pending = new Promise((complete, fail) => {
        resolve = complete;
        reject = fail;
      });
      const task = pending.finally(() => {
        if (this.disconnectTask === task) this.disconnectTask = void 0;
      });
      this.disconnectTask = task;
      void this.tearDownConnection(error).then(resolve, reject);
      await task;
      this.announceDisconnect();
    }
    isCurrentConnection(connection, generation) {
      return !this.closeRequested && this.currentConnection === connection && this.connectionGeneration === generation;
    }
    /**
     * Ends the current connection, for close and for transport loss alike. No
     * application callback runs before terminal operations settle. Spec stream-connector 32 §7 and §9:
     * every operation the ending connection fails (the frames it has not
     * written, the one it is writing and the pending requests) fails with
     * `Disconnected`, whatever ended it; the cause stays in the close reason.
     * The transport is closed without waiting for the frames.
     */
    async tearDownConnection(error, signal) {
      this.stopHeartbeat();
      this.stopReceiveLoop();
      const connection = this.currentConnection;
      this.currentConnection = void 0;
      const disconnected = { code: "disconnected" /* Disconnected */, message: error.message };
      if (connection !== void 0) {
        this.frameSender.failUnwritten(
          connection,
          connectorError(disconnected.code, disconnected.message)
        );
      }
      this.pendingRequests.failAll(disconnected);
      this.receivedMessages.connectionEnded();
      this.actors.closeAll(signal);
      await this.closeTransport(connection, error, signal);
    }
    async closeTransport(connection, error, signal) {
      try {
        try {
          await (connection == null ? void 0 : connection.close(signal));
        } finally {
          this.setState(
            this.closeRequested ? "closed" /* Closed */ : "disconnected" /* Disconnected */,
            this.closeRequested ? void 0 : error,
            signal
          );
        }
      } catch (cause) {
        this.events.publishError(
          {
            code: "disconnected" /* Disconnected */,
            message: `Transport close failed: ${cause instanceof Error ? cause.message : String(cause)}`,
            cause
          },
          signal
        );
      } finally {
        this.publishDisconnected(signal);
      }
    }
    /**
     * Runs once the teardown promise has settled, so a handler reached from here
     * may call `connect` without waiting for a task its own caller still holds.
     * The reconnect is queued after both notifications have been started for the
     * same reason: spec stream-connector 32 §6 has reconnect on by default, and a
     * handler that is slow — or whose promise never settles at all — must not
     * cost the connector the attempt.
     */
    announceDisconnect() {
      if (this.shouldReconnect()) {
        queueMicrotask(() => {
          void this.reconnect().catch(() => void 0);
        });
      }
    }
    shouldReconnect() {
      return this.options.reconnect.enabled && !this.closeRequested;
    }
    /**
     * Spec stream-connector 32 §6 and §7: one disconnect notification per
     * lifecycle event, handed to the dispatch queue. The connector does not wait
     * for the handler; `Manual` runs it when the application pumps dispatch.
     * The flag is tested and set synchronously, so concurrent callers for the
     * same event claim it once.
     */
    publishDisconnected(signal) {
      if (this.disconnectedPublished) return;
      this.disconnectedPublished = true;
      this.events.publishDisconnected(signal);
    }
    setState(current, error, signal) {
      const previous = this.currentState;
      this.currentState = current;
      if (previous === current && error === void 0) return;
      this.events.publishStateChanged({ previous, current, error }, signal);
      if (error !== void 0) this.events.publishError(error, signal);
    }
  };

  // packages/stream-connector/src/Runtime/ZlinkStreamConnectorEvents.ts
  var ZlinkStreamConnectorEvents = class {
    /**
     * @param enqueueCallback Queues a callback that calls the number of handlers
     *   `callbacks` reports for the handlers registered at that moment.
     */
    constructor(enqueueCallback) {
      this.enqueueCallback = enqueueCallback;
      __publicField(this, "errorHandlers", /* @__PURE__ */ new Set());
      __publicField(this, "disconnectedHandlers", /* @__PURE__ */ new Set());
      __publicField(this, "stateHandlers", /* @__PURE__ */ new Set());
      __publicField(this, "admissionWaitingHandlers", /* @__PURE__ */ new Set());
      __publicField(this, "admissionQueuedHandlers", /* @__PURE__ */ new Set());
      __publicField(this, "admissionPositionHandlers", /* @__PURE__ */ new Set());
    }
    onAdmissionQueued(handler) {
      return registerHandler(this.admissionQueuedHandlers, handler);
    }
    onAdmissionPosition(handler) {
      return registerHandler(this.admissionPositionHandlers, handler);
    }
    publishAdmissionQueued() {
      if (this.admissionQueuedHandlers.size === 0) return;
      this.publish(this.admissionQueuedHandlers, (handler) => handler());
    }
    publishAdmissionPosition(value) {
      if (this.admissionPositionHandlers.size === 0) return;
      this.publish(
        this.admissionPositionHandlers,
        (handler) => handler(value.position, value.estimatedWaitMs)
      );
    }
    onAdmissionWaiting(handler) {
      return registerHandler(this.admissionWaitingHandlers, handler);
    }
    publishAdmissionWaiting(context, signal) {
      if (this.admissionWaitingHandlers.size === 0) return;
      this.publish(this.admissionWaitingHandlers, (handler) => handler(context, signal), signal);
    }
    onError(handler) {
      return registerHandler(this.errorHandlers, handler);
    }
    onDisconnected(handler) {
      return registerHandler(this.disconnectedHandlers, handler);
    }
    onStateChanged(handler) {
      return registerHandler(this.stateHandlers, handler);
    }
    publishError(error, signal) {
      this.publish(this.errorHandlers, (handler) => handler(error, signal), signal);
    }
    publishDisconnected(signal) {
      this.publish(this.disconnectedHandlers, (handler) => handler(signal), signal);
    }
    publishStateChanged(change, signal) {
      this.publish(this.stateHandlers, (handler) => handler(change, signal), signal);
    }
    /**
     * Spec stream-connector 32 §7: the connector runs a registered callback and
     * does not wait for it to finish. A thrown or rejected failure reaches the
     * error handlers as `UserCallbackFailed`.
     */
    runUserCallback(run, failureMessage, signal) {
      this.invoke(
        run,
        (cause) => this.publishError(
          { code: "userCallbackFailed" /* UserCallbackFailed */, message: failureMessage, cause },
          signal
        )
      );
    }
    publish(handlers, invoke, signal) {
      this.enqueueCallback(
        () => {
          for (const handler of currentRegistrations(handlers)) {
            const report = (cause) => this.reportFailure(
              cause,
              signal,
              handlers === this.errorHandlers ? handler : void 0
            );
            this.invoke(() => invoke(handler.handler), report);
          }
        },
        () => handlers.size
      );
    }
    reportFailure(cause, signal, failedHandler) {
      const error = {
        code: "userCallbackFailed" /* UserCallbackFailed */,
        message: "Connector event handler failed.",
        cause
      };
      if (failedHandler === void 0) {
        this.publishError(error, signal);
        return;
      }
      this.reportToRemaining(error, signal, /* @__PURE__ */ new Set([failedHandler]));
    }
    reportToRemaining(error, signal, attempted) {
      const remaining = Array.from(this.errorHandlers).filter(
        (candidate) => !attempted.has(candidate)
      );
      if (remaining.length === 0) return;
      const nextAttempted = new Set(attempted);
      for (const handler of remaining) nextAttempted.add(handler);
      this.enqueueCallback(
        () => {
          for (const handler of currentRegistrations(this.errorHandlers, remaining)) {
            const report = (cause) => this.reportToRemaining({ ...error, cause }, signal, nextAttempted);
            const callback = handler.handler;
            this.invoke(() => callback(error, signal), report);
          }
        },
        () => {
          let count = 0;
          const registrations = currentRegistrations(this.errorHandlers, remaining);
          while (registrations.next().done !== true) count += 1;
          return count;
        }
      );
    }
    invoke(run, report) {
      try {
        Promise.resolve(run()).catch(report);
      } catch (cause) {
        report(cause);
      }
    }
  };

  // packages/stream-connector/src/Runtime/Transport/BrowserWebSocketConnection.ts
  var BrowserStreamTransportFactory = class {
    async connect(options, signal) {
      throwIfAborted(signal);
      const WebSocketConstructor = globalThis.WebSocket;
      if (WebSocketConstructor === void 0) {
        throw connectorError(
          "configurationError" /* ConfigurationError */,
          "The browser entrypoint requires the platform WebSocket API."
        );
      }
      const socket = new WebSocketConstructor(options.endpoint);
      socket.binaryType = "arraybuffer";
      await waitForOpen(socket, options.connectTimeoutMs, signal);
      return new BrowserWebSocketConnection(socket);
    }
  };
  var BrowserWebSocketConnection = class {
    constructor(socket) {
      this.socket = socket;
      __publicField(this, "messages", []);
      __publicField(this, "messageHead", 0);
      __publicField(this, "closed", false);
      __publicField(this, "error");
      __publicField(this, "readWaiter");
      __publicField(this, "onMessage", (event) => {
        try {
          const message = toUint8Array(event.data);
          this.messages.push(message);
        } catch (cause) {
          this.error = cause instanceof Error ? cause : connectorError(
            "frameDecodeFailed" /* FrameDecodeFailed */,
            "WebSocket message decode failed.",
            cause
          );
          this.closed = true;
          this.socket.close();
        }
        this.wakeReader();
      });
      __publicField(this, "onClose", () => {
        if (!this.closed) {
          this.error = connectorError(
            "disconnected" /* Disconnected */,
            "Remote stream closed the WebSocket connection."
          );
        }
        this.closed = true;
        this.wakeReader();
      });
      __publicField(this, "onError", () => {
        this.error = connectorError(
          "disconnected" /* Disconnected */,
          "Remote stream closed after a WebSocket error."
        );
        this.closed = true;
        this.wakeReader();
      });
      socket.addEventListener("message", this.onMessage);
      socket.addEventListener("close", this.onClose);
      socket.addEventListener("error", this.onError);
    }
    async write(frame, signal) {
      throwIfAborted(signal);
      if (this.closed || this.socket.readyState !== 1) {
        throw connectorError("disconnected" /* Disconnected */, "Remote stream is not connected.");
      }
      this.socket.send(frame);
    }
    async read(signal) {
      throwIfAborted(signal);
      for (; ; ) {
        const message = this.takeMessage();
        if (message !== void 0) {
          return message;
        }
        if (this.error !== void 0) {
          throw this.error;
        }
        if (this.closed) {
          return void 0;
        }
        await this.waitForMessage(signal);
      }
    }
    /**
     * Spec stream-connector 32 §7: closing does not wait for the peer to read or
     * answer. `WebSocket.close` sends the close frame after the data already
     * handed to `send`, so a frame whose write completed is not torn.
     */
    async close(signal) {
      throwIfAborted(signal);
      this.removeListeners();
      if (!this.closed) {
        this.closed = true;
        this.socket.close();
      }
      this.wakeReader();
    }
    waitForMessage(signal) {
      if (this.readWaiter !== void 0) {
        throw connectorError(
          "validationFailed" /* ValidationFailed */,
          "Only one pending stream read is supported."
        );
      }
      return new Promise((resolve, reject) => {
        const onAbort = () => {
          this.readWaiter = void 0;
          reject(connectorError("disconnected" /* Disconnected */, "Operation canceled."));
        };
        signal == null ? void 0 : signal.addEventListener("abort", onAbort, { once: true });
        this.readWaiter = () => {
          signal == null ? void 0 : signal.removeEventListener("abort", onAbort);
          this.readWaiter = void 0;
          resolve();
        };
      });
    }
    wakeReader() {
      var _a;
      (_a = this.readWaiter) == null ? void 0 : _a.call(this);
    }
    removeListeners() {
      this.socket.removeEventListener("message", this.onMessage);
      this.socket.removeEventListener("close", this.onClose);
      this.socket.removeEventListener("error", this.onError);
    }
    hasQueuedMessage() {
      return this.messageHead < this.messages.length;
    }
    takeMessage() {
      if (!this.hasQueuedMessage()) return void 0;
      const message = this.messages[this.messageHead];
      this.messages[this.messageHead] = void 0;
      this.messageHead += 1;
      if (shouldCompactBackingArray(this.messageHead, this.messages.length)) {
        this.messages.splice(0, this.messageHead);
        this.messageHead = 0;
      }
      return message;
    }
  };
  async function waitForOpen(socket, connectTimeoutMs, signal) {
    throwIfAborted(signal);
    await new Promise((resolve, reject) => {
      const deadline = performance.now() + connectTimeoutMs;
      const onTimeout = () => finish(connectorError("connectTimeout" /* ConnectTimeout */, "Connect timed out."));
      const timeout = setTimeout(onTimeout, connectTimeoutMs);
      const onOpen = () => performance.now() < deadline ? finish() : onTimeout();
      const onClose = () => finish(connectorError("disconnected" /* Disconnected */, "Connect closed before opening."));
      const onError = () => finish(connectorError("disconnected" /* Disconnected */, "Connect failed."));
      const onAbort = () => finish(connectorError("disconnected" /* Disconnected */, "Connect canceled."));
      const finish = (error) => {
        clearTimeout(timeout);
        socket.removeEventListener("open", onOpen);
        socket.removeEventListener("close", onClose);
        socket.removeEventListener("error", onError);
        signal == null ? void 0 : signal.removeEventListener("abort", onAbort);
        if (error === void 0) {
          resolve();
        } else {
          socket.addEventListener("open", () => socket.close(), { once: true });
          socket.close();
          reject(error);
        }
      };
      socket.addEventListener("open", onOpen, { once: true });
      socket.addEventListener("close", onClose, { once: true });
      socket.addEventListener("error", onError, { once: true });
      signal == null ? void 0 : signal.addEventListener("abort", onAbort, { once: true });
    });
  }
  function toUint8Array(data) {
    if (data instanceof ArrayBuffer) {
      return new Uint8Array(data);
    }
    if (ArrayBuffer.isView(data)) {
      return new Uint8Array(data.buffer, data.byteOffset, data.byteLength);
    }
    throw connectorError(
      "frameDecodeFailed" /* FrameDecodeFailed */,
      "WebSocket text messages are not supported."
    );
  }

  // packages/stream-connector/src/Runtime/ZlinkStreamConnector.ts
  var admissionEnqueuePayload = { codec: 1 /* Json */, payload: utf8Encode("{}") };
  var DefaultZlinkStreamConnector = class {
    constructor(options) {
      __publicField(this, "receivedMessages");
      __publicField(this, "lifecycle");
      __publicField(this, "events", new ZlinkStreamConnectorEvents(
        (callback, callbacks) => this.receivedMessages.enqueueCallback(callback, callbacks)
      ));
      __publicField(this, "correlationCounter", 0n);
      __publicField(this, "pendingRequests");
      __publicField(this, "frameSender");
      __publicField(this, "receiveDispatcher");
      __publicField(this, "requestSendingHandlers", /* @__PURE__ */ new Set());
      __publicField(this, "replyReceivedHandlers", /* @__PURE__ */ new Set());
      __publicField(this, "boundActors");
      __publicField(this, "options");
      this.options = normalizeOptions(options, new BrowserStreamTransportFactory());
      const protocol = new ZlinkStreamFrameProtocol(this.options);
      this.frameSender = new ZlinkStreamFrameSender(protocol);
      this.pendingRequests = new ZlinkStreamPendingRequests(
        async (seq, writeOptions) => this.frameSender.send(
          this.lifecycle.connectionForSend(),
          2 /* Request */,
          ADMISSION_ENQUEUE,
          admissionEnqueuePayload,
          ZlinkStreamMetadataMap.empty,
          false,
          seq,
          this.nextCorrelationId(),
          void 0,
          writeOptions
        ),
        () => this.events.publishAdmissionQueued(),
        (position) => this.events.publishAdmissionPosition(position)
      );
      this.receivedMessages = new ZlinkStreamReceivedMessages(
        this.events,
        this.options.dispatchMode === "immediate" /* Immediate */
      );
      this.boundActors = new ZlinkStreamActors(this, this.receivedMessages, this.events);
      this.receiveDispatcher = new ZlinkStreamReceiveDispatcher(
        protocol,
        this.pendingRequests,
        this.receivedMessages,
        this.frameSender,
        this.events,
        this.boundActors,
        (reason) => this.lifecycle.serverClosing(reason)
      );
      this.lifecycle = new ZlinkStreamConnectorLifecycle(
        this.options,
        this.pendingRequests,
        this.frameSender,
        this.receiveDispatcher,
        this.receivedMessages,
        this.boundActors,
        this.events
      );
    }
    get isConnected() {
      return this.lifecycle.isConnected;
    }
    get closeReason() {
      return this.lifecycle.closeReason;
    }
    get state() {
      return this.lifecycle.state;
    }
    get pendingDispatchCount() {
      return this.receivedMessages.pendingCallbacks;
    }
    get actors() {
      return this.boundActors.snapshot;
    }
    actor(actorId) {
      return this.boundActors.find(actorId);
    }
    onActorBound(handler) {
      return this.boundActors.onBound(handler);
    }
    onActorUnbound(handler) {
      return this.boundActors.onUnbound(handler);
    }
    /**
     * Spec stream-connector 32 §10: how many packets carrying `name` arrived on
     * the current connection. Arrivals are what is counted, so a message a
     * handler dispatched or a wait surface consumed still counts, and `Manual`
     * and `Immediate` report the same number. Establishing a connection resets
     * the count to 0, a reconnect included.
     */
    receivedCount(name) {
      validateName(name);
      return this.receivedMessages.receivedCount(name);
    }
    onErrorReceived(handler) {
      return this.events.onError(handler);
    }
    onDisconnected(handler) {
      return this.events.onDisconnected(handler);
    }
    onConnectionStateChanged(handler) {
      return this.events.onStateChanged(handler);
    }
    onRequestSending(handler) {
      return registerHandler(this.requestSendingHandlers, handler);
    }
    onAdmissionWaiting(handler) {
      return this.events.onAdmissionWaiting(handler);
    }
    onAdmissionQueued(handler) {
      return this.events.onAdmissionQueued(handler);
    }
    onAdmissionPosition(handler) {
      return this.events.onAdmissionPosition(handler);
    }
    onReplyReceived(handler) {
      return registerHandler(this.replyReceivedHandlers, handler);
    }
    async connect(signal) {
      await this.lifecycle.connect(signal);
    }
    async close(signal) {
      await this.lifecycle.close(signal);
    }
    async dispatch(signal) {
      await this.lifecycle.dispatch(signal);
    }
    send(payload, messageType) {
      const encoded = this.encodePayload(payload, messageType);
      return new ZlinkStreamSendBuilder(this, this.resolveNameOrDefault(encoded), encoded);
    }
    request(payload, messageType) {
      const encoded = this.encodePayload(payload, messageType);
      return new ZlinkStreamRequestBuilder(
        this,
        this.resolveNameOrDefault(encoded),
        encoded,
        (callback) => this.receivedMessages.enqueueCallback(callback)
      );
    }
    on(nameOrType, handler, messageType) {
      const target = this.observedTarget(nameOrType);
      const encodedHandler = (message, signal) => handler(
        {
          name: message.name,
          metadata: message.metadata,
          payload: this.decodePayload(message.payload, messageType != null ? messageType : target.messageType),
          actorId: message.actorId
        },
        signal
      );
      return this.receivedMessages.on(target.name, encodedHandler);
    }
    sendForActor(actor, payload, messageType) {
      const encoded = this.encodePayload(payload, messageType);
      return new ZlinkStreamSendBuilder(
        this,
        this.resolveNameOrDefault(encoded),
        encoded,
        actor.slot,
        () => actor.ensureBound()
      );
    }
    requestForActor(actor, payload, messageType) {
      const encoded = this.encodePayload(payload, messageType);
      return new ZlinkStreamRequestBuilder(
        this,
        this.resolveNameOrDefault(encoded),
        encoded,
        (callback) => this.receivedMessages.enqueueCallback(callback),
        actor.slot,
        () => actor.ensureBound()
      );
    }
    onActorMessage(actor, nameOrType, handler, messageType) {
      const target = this.observedTarget(nameOrType);
      const encodedHandler = (message, signal) => handler(
        {
          name: message.name,
          metadata: message.metadata,
          payload: this.decodePayload(message.payload, messageType != null ? messageType : target.messageType),
          actorId: message.actorId
        },
        signal
      );
      return this.receivedMessages.on(target.name, encodedHandler, actor);
    }
    waitFor(nameOrType) {
      const target = this.observedTarget(nameOrType);
      return new ZlinkStreamWaitBuilder(this, target.name, target.messageType);
    }
    expectNone(nameOrType) {
      const target = this.observedTarget(nameOrType);
      return new ZlinkStreamExpectNoneBuilder(this, target.name, target.messageType);
    }
    waitForSequence(nameOrType) {
      const target = this.observedTarget(nameOrType);
      return new ZlinkStreamSequenceBuilder(this, target.name, target.messageType);
    }
    /**
     * Spec stream-connector 32 §10.1: each observed surface offers both ways of
     * naming a packet. A string is the name the caller states; a constructor
     * goes through the options' `nameResolver` — the same resolver `send` and
     * `request` use — and stays attached so decode receives that type.
     */
    observedTarget(nameOrType) {
      const messageType = typeof nameOrType === "function" ? nameOrType : void 0;
      const name = typeof nameOrType === "function" ? this.options.nameResolver.resolve(nameOrType) : nameOrType;
      if (typeof name !== "string") {
        throw connectorError(
          "validationFailed" /* ValidationFailed */,
          "Packet name must be a string or a payload constructor."
        );
      }
      validateName(name);
      return { name, messageType };
    }
    /**
     * Consumes the first message under `name` that `predicate` accepts, or
     * resolves `undefined` when `timeoutMs` elapses first.
     *
     * A timeout is not a failure here. Each wait surface decides what its own
     * timeout means — `waitFor` fails on it while `expectNone` succeeds — and
     * reports that decision as `ValidationFailed` (spec stream-connector 32
     * §10.1.1; .NET `ZlinkStreamReceivedMessages.WaitForAsync` parity). Losing
     * the connection the wait observes is the one ending decided here, because
     * the wait has no place left to observe: that is `Disconnected` for every
     * surface (§10.1.1).
     */
    waitForMessage(name, timeoutMs, predicate, signal, messageType) {
      validateName(name);
      if (!Number.isFinite(timeoutMs) || timeoutMs < 0) {
        throw connectorError(
          "validationFailed" /* ValidationFailed */,
          "Timeout must be a non-negative finite number."
        );
      }
      throwIfAborted(signal);
      return new Promise((resolve, reject) => {
        let done = false;
        let timer;
        let disposable;
        const onAbort = () => finish(connectorError("disconnected" /* Disconnected */, "Operation canceled."));
        const finish = (error, message) => {
          if (done) {
            return;
          }
          done = true;
          signal == null ? void 0 : signal.removeEventListener("abort", onAbort);
          if (timer !== void 0) {
            clearTimeout(timer);
          }
          disposable == null ? void 0 : disposable.dispose();
          if (error !== void 0) {
            reject(error);
          } else {
            resolve(message);
          }
        };
        const deadline = performance.now() + timeoutMs;
        timer = setTimeout(() => finish(), timeoutMs);
        signal == null ? void 0 : signal.addEventListener("abort", onAbort, { once: true });
        disposable = this.receivedMessages.observe(
          name,
          (message) => {
            if (done) {
              return false;
            }
            try {
              const decoded = {
                name: message.name,
                metadata: message.metadata,
                payload: this.decodePayload(message.payload, messageType, true),
                actorId: message.actorId
              };
              if (!predicate(decoded)) {
                return false;
              }
              finish(void 0, decoded);
            } catch (cause) {
              finish(cause);
            }
            return true;
          },
          () => finish(
            connectorError(
              "disconnected" /* Disconnected */,
              `The connection this wait for '${name}' observed has ended.`
            )
          ),
          () => {
            if (performance.now() >= deadline) finish();
            return done;
          }
        );
      });
    }
    encodePayload(payload, messageType) {
      var _a;
      if (isEncodedPayload(payload)) {
        return payload;
      }
      const codec = (_a = this.options.codec) != null ? _a : zlinkStreamJsonCodec;
      try {
        return codec.encode(payload, messageType);
      } catch (cause) {
        if (cause instanceof ZlinkStreamException && cause.error.code === "validationFailed" /* ValidationFailed */) {
          throw cause;
        }
        throw connectorError(
          "validationFailed" /* ValidationFailed */,
          cause instanceof Error ? cause.message : String(cause),
          cause
        );
      }
    }
    decodePayload(payload, messageType, decodeUnconfiguredJson = false) {
      if (this.options.codec !== void 0) {
        return this.options.codec.decode(payload, messageType);
      }
      if (decodeUnconfiguredJson ? payload.codec === 1 /* Json */ : messageType !== void 0) {
        return zlinkStreamJsonCodec.decode(payload, messageType);
      }
      return payload;
    }
    async sendEncoded(kind, name, payload, metadata, compress, requestSeq, signal, correlationId, actorSlot) {
      await this.frameSender.send(
        this.lifecycle.connectionForSend(),
        kind,
        name,
        payload,
        metadata,
        compress,
        requestSeq,
        correlationId,
        actorSlot,
        { signal }
      );
    }
    /**
     * One-way unreliable send (stream-connector spec §5.1): the frame is built once as `Unreliable`
     * (kind 6) and accepted into the connection's latest-per-channel queue. An Actor slot uses only
     * the generation the server announced; without one the send is `ValidationFailed` (§5.6).
     */
    sendUnreliableEncoded(name, payload, metadata, compress, channel, signal, actorSlot) {
      var _a;
      throwIfAborted(signal);
      if (compress) {
        throw connectorError(
          "validationFailed" /* ValidationFailed */,
          "An unreliable message must not be compressed."
        );
      }
      const connection = this.lifecycle.connectionForSend();
      let bindingGeneration = 0;
      if (actorSlot !== void 0) {
        const generation = (_a = this.boundActors.findSlot(actorSlot)) == null ? void 0 : _a.bindingGeneration;
        if (generation === void 0) {
          throw connectorError(
            "validationFailed" /* ValidationFailed */,
            "The Actor is no longer bound or its binding generation has not arrived."
          );
        }
        bindingGeneration = generation;
      }
      this.frameSender.sendUnreliable(
        connection,
        name,
        payload,
        metadata,
        actorSlot,
        channel,
        bindingGeneration
      );
    }
    /**
     * Per-connector monotonic correlation id (hex). The client generates it on each request
     * and the server echoes it back on the reply.
     */
    nextCorrelationId() {
      this.correlationCounter += 1n;
      return this.correlationCounter.toString(16);
    }
    async requestEncoded(name, payload, metadata, compress, timeoutMs, signal, actorSlot) {
      const startedAt = performance.now();
      const actorId = actorSlot === void 0 ? void 0 : this.boundActors.resolve(actorSlot).actorId;
      let requestMetadata = metadata;
      const sendingContext = {
        requestPacketName: name,
        actorId,
        setMetadata(key, value) {
          requestMetadata = requestMetadata.with(key, value);
        }
      };
      try {
        throwIfAborted(signal);
        for (const { handler } of currentRegistrations(this.requestSendingHandlers)) {
          try {
            handler(sendingContext);
          } catch (cause) {
            this.events.publishError(
              {
                code: "userCallbackFailed" /* UserCallbackFailed */,
                message: "Request sending hook failed.",
                cause
              },
              signal
            );
          }
        }
        const connection = this.lifecycle.connectionForSend();
        const correlationId = this.nextCorrelationId();
        const reply = await this.pendingRequests.submit({
          packetName: name,
          timeoutMs,
          maxAdmissionWaitMs: this.options.maxAdmissionWaitMs,
          signal,
          send: this.frameSender.createRequestSender(
            connection,
            name,
            payload,
            requestMetadata,
            compress,
            correlationId,
            actorSlot
          ),
          onAdmissionWaiting: (retryAfterMs) => this.events.publishAdmissionWaiting(
            actorId === void 0 ? { requestPacketName: name, retryAfterMs } : { requestPacketName: name, actorId, retryAfterMs },
            signal
          )
        });
        this.publishReplyReceived(
          {
            requestPacketName: name,
            actorId,
            succeeded: true,
            reply: { ...reply, actorId },
            elapsed: performance.now() - startedAt
          },
          signal
        );
        return reply.payload;
      } catch (error) {
        if ((signal == null ? void 0 : signal.aborted) === true) throw error;
        this.publishReplyReceived(
          {
            requestPacketName: name,
            actorId,
            succeeded: false,
            error: unwrapStreamError(error),
            elapsed: performance.now() - startedAt
          },
          signal
        );
        throw error;
      }
    }
    publishReplyReceived(context, signal) {
      if (this.replyReceivedHandlers.size === 0) return;
      this.receivedMessages.enqueueCallback(
        () => {
          for (const { handler } of currentRegistrations(this.replyReceivedHandlers)) {
            this.events.runUserCallback(
              () => handler(context, signal),
              "Reply received hook failed.",
              signal
            );
          }
        },
        () => this.replyReceivedHandlers.size
      );
    }
    resolveNameOrDefault(payload) {
      if (payload.messageType === void 0) {
        return void 0;
      }
      return this.options.nameResolver.resolve(payload.messageType);
    }
  };
  __publicField(DefaultZlinkStreamConnector, "heartbeatPingName", ZLINK_STREAM_HEARTBEAT_PING);
  __publicField(DefaultZlinkStreamConnector, "heartbeatPongName", ZLINK_STREAM_HEARTBEAT_PONG);
  function isEncodedPayload(value) {
    if (value === null || typeof value !== "object") {
      return false;
    }
    const candidate = value;
    return typeof candidate.codec === "number" && candidate.payload instanceof Uint8Array;
  }

  // packages/stream-connector/src/index.ts
  var zlinkStreamConnectorFactory = {
    create(options) {
      return new DefaultZlinkStreamConnector(options);
    }
  };
  return __toCommonJS(index_exports);
})();

// The emscripten module body and the jslib functions share one closure, so the
// `var` above is already visible to ZlinkStreamConnector.jslib. The globalThis
// assignment is the fallback for emscripten link modes that place pre-js in a
// different scope, and it is what the Node jslib harness reads.
if (typeof globalThis !== 'undefined') { globalThis.ZlinkStreamConnectorBundle = ZlinkStreamConnectorBundle; }
