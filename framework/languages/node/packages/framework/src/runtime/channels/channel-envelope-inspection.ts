import { decodeRecord, decodeRecordBuffer, RecordKind } from '../foundation/record-envelope';
import { ZlinkStreamContentType } from '@zlink-systems/stream-wire';
import type { Message } from '../../contracts/Common/Message';
import type { ZLinkFlowOrigin } from '../../contracts';
import {
  decodeChannelHeader,
  decodeChannelHeaderRecord,
  isValidChannelCorrelationId,
  ZLinkChannelMessageKind,
  type ZLinkChannelEnvelopeHeader
} from './channel-envelope';

export function tryDecodeChannelHeader(
  parts: readonly Message[],
  flowEnabled = true,
  record = false
): ZLinkChannelEnvelopeHeader | undefined {
  if (!record && (parts.length < 2 || parts[0].data().length === 0)) {
    return undefined;
  }
  try {
    return decodeChannelHeader(parts, flowEnabled, record);
  } catch {
    return undefined;
  }
}

/**
 * Identifiers salvaged from a malformed channel envelope. Spec 27 §7: a
 * dispatch-failure record keeps the correlation and flow values it could read
 * from the invalid frame; it never fabricates fresh identifiers. Each field is
 * present only when it is individually well-formed.
 */
export interface ZLinkMalformedChannelHeaderInfo {
  readonly channelName?: string;
  readonly messageName?: string;
  readonly correlationId?: string;
  readonly flowId?: string;
  readonly flowOrigin?: ZLinkFlowOrigin;
}

export function inspectMalformedChannelHeader(
  parts: readonly Message[],
  flowEnabled: boolean,
  record = false,
  rawPayload?: Buffer
): ZLinkMalformedChannelHeaderInfo {
  if (!record && rawPayload === undefined && parts.length === 0) return {};
  let header: Record<string, unknown>;
  try {
    header = decodeChannelHeaderRecord(
      rawPayload !== undefined
        ? decodeRecordBuffer(rawPayload, RecordKind.Channel).head
        : record
          ? decodeRecord(parts, RecordKind.Channel).head
          : parts[0].data()
    );
  } catch {
    return {};
  }
  const flowId =
    typeof header.flowId === 'string' && CHANNEL_FLOW_ID_PATTERN.test(header.flowId)
      ? header.flowId
      : undefined;
  const flowOrigin = salvageFlowOrigin(header.flowOrigin);
  const flowPairValid = flowEnabled && flowId !== undefined && flowOrigin !== undefined;
  return {
    channelName: salvageString(header.channelName),
    messageName: salvageString(header.messageName),
    correlationId: salvageCorrelationId(header.correlationId),
    flowId: flowPairValid ? flowId : undefined,
    flowOrigin: flowPairValid ? flowOrigin : undefined
  };
}

/**
 * Request-shaped header used to encode the protocol error reply for a
 * malformed request envelope. Carries only identifiers actually read from the
 * invalid frame (spec 27 §7).
 */
export function malformedProtocolErrorRequestHeader(
  channelName: string,
  info: ZLinkMalformedChannelHeaderInfo
): ZLinkChannelEnvelopeHeader {
  return {
    kind: ZLinkChannelMessageKind.Request,
    channelName,
    messageName: info.messageName ?? '',
    contentType: ZlinkStreamContentType.Json,
    correlationId: info.correlationId ?? null,
    deadline: null,
    topic: null,
    metadata: {},
    flowId: info.flowId,
    flowOrigin: info.flowOrigin
  };
}

const CHANNEL_FLOW_ID_PATTERN =
  /^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;

function salvageString(value: unknown): string | undefined {
  return typeof value === 'string' && value.length > 0 ? value : undefined;
}

function salvageCorrelationId(value: unknown): string | undefined {
  return typeof value === 'string' && isValidChannelCorrelationId(value) ? value : undefined;
}

function salvageFlowOrigin(value: unknown): ZLinkFlowOrigin | undefined {
  switch (value) {
    case 1:
      return 'Inbound';
    case 2:
      return 'Timer';
    case 3:
      return 'Application';
    case 4:
      return 'Lifecycle';
    default:
      return undefined;
  }
}
