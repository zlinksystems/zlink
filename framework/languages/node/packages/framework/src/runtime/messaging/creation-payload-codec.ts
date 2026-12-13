import {
  ZLinkFrameworkInternalErrorKind,
  createInternalFrameworkException
} from '../framework-errors-internal';
import { ZLinkBufferMessage as RuntimeMessage } from '../backend/runtime-message';
import type { ZLinkMessage, ZLinkMessageSerializer } from '../../contracts';
import {
  decodeApplicationPayloadView,
  encodeOwnedApplicationPayload
} from '../foundation/service-wire-m6a-codec';
import {
  encodeFrameworkPayloadMessage,
  frameworkPayloadContentType,
  wrapFrameworkPayloadMessage,
  type ZLinkSerializerRegistryLike
} from './payload-codec';

const CREATION_PACKET_NAME = 'ZLinkFrameworkCreationRequest';

export function encodeFrameworkCreationPayload(
  payload: unknown,
  registry?: ZLinkSerializerRegistryLike | ReadonlyMap<string, ZLinkMessageSerializer>
): Buffer {
  const message = encodeFrameworkPayloadMessage(payload ?? null, registry);
  try {
    return encodeOwnedApplicationPayload({
      packetName: CREATION_PACKET_NAME,
      contentType: frameworkPayloadContentType(message),
      payload: message.data()
    });
  } finally {
    message.close();
  }
}

export function readFrameworkCreationPayload(
  payload: Uint8Array,
  registry?: ZLinkSerializerRegistryLike | ReadonlyMap<string, ZLinkMessageSerializer>
): ZLinkMessage {
  try {
    const application = decodeApplicationPayloadView(payload);
    if (application.packetName !== CREATION_PACKET_NAME) {
      throw new RangeError('Creation payload has an unexpected packet name.');
    }
    return wrapFrameworkPayloadMessage(
      RuntimeMessage.fromOwned(application.payload as Buffer),
      registry,
      application.contentType
    );
  } catch (error) {
    throw createInternalFrameworkException(
      ZLinkFrameworkInternalErrorKind.PayloadDecodeFailed,
      'Framework creation payload is invalid.',
      error
    );
  }
}
