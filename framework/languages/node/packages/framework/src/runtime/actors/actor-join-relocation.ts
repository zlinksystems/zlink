import type { ZLinkActor, ZLinkActorJoinOperationId } from '../../contracts';
import type { ZLinkBackendActorRef } from '../backend';
import type { ZLinkSpotRouteTarget } from '../spots/spot-routing-internal';
import type { ZLinkActorRuntimeState } from './actor-runtime-state';

/** Goal port implemented by the Host relocation aggregate for cross-node Actor Join. */
export interface ZLinkActorJoinRelocation {
  requireRelocatableActor?(meshName: string, actorType: string): void;
  relocateActorJoin(
    input: {
      readonly meshName: string;
      readonly actor: ZLinkActor;
      readonly state: ZLinkActorRuntimeState;
      readonly target: ZLinkSpotRouteTarget;
      /** Private RelocationId; never the public Join OperationId. */
      readonly relocationId: string;
      readonly operationId: ZLinkActorJoinOperationId;
      readonly completionRequested: boolean;
      readonly releaseClaim?: () => void;
      readonly canonicalRecovery?: {
        readonly handoffId: string;
        readonly requestContentType: string;
        readonly request: Buffer;
        readonly replyContentType?: string;
        readonly reply: Buffer;
        readonly actorNodeGeneration: bigint;
        readonly expectedOwnerLeaseGeneration: bigint;
        readonly targetNodeGeneration: bigint;
        readonly targetSpotGeneration: bigint;
        readonly targetAuthorityOwnerGeneration: bigint;
        readonly targetSpotAuthorityOwnerGeneration: bigint;
      };
      /** Target's advertised relocation state chunk cap from the accepted admission reply. */
      readonly advertisedReceiveChunkLimitBytes?: number;
    } & (
      | { readonly signal: AbortSignal; readonly deadlineAtMs?: number }
      | { readonly signal?: undefined; readonly deadlineAtMs?: undefined }
    )
  ): Promise<{
    /** Source-only terminal after relay readiness transferred public completion. */
    readonly sourceCleanup?: () => Promise<void>;
    readonly actorRef: ZLinkBackendActorRef;
    readonly membershipEpoch: bigint;
    readonly spotGeneration: bigint;
  }>;
  /**
   * Returns the relocation id currently running `OnJoinedActor` for `actorId`, if any.
   */
  activeJoinedActorRelocationId?(actorId: string): string | undefined;
  /**
   * A same-node Join commits only after the Actor's previous relocation target flow ends,
   * under the same rule as a cross-node Join (Relocation Flow §9).
   */
  awaitPreviousActorRelocation?(
    actorId: string,
    signal?: AbortSignal,
    exemptRelocationId?: string
  ): Promise<void>;
}
