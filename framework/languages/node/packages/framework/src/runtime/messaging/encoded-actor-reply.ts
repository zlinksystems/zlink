import type { ZLinkStreamCodec } from '../streams/protocol';

/**
 * A remote Actor's successful reply as it arrived. A relay passes the codec and bytes on; only
 * the Actor client, which has the caller's reply class, decodes them.
 */
export class ZLinkEncodedActorReply {
  constructor(
    readonly codec: ZLinkStreamCodec,
    readonly payload: Uint8Array
  ) {}
}
