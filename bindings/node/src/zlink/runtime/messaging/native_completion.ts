// SPDX-License-Identifier: MPL-2.0

export interface NativeCompletion {
  readonly kind: number;
  readonly completionId: bigint;
  readonly userContext: bigint;
  readonly peerRoutingId: Buffer | null;
  readonly sendResult: number;
  readonly terminalErrno: number;
  readonly requestResult: number;
  readonly parts?: Buffer[];
}

export function createNativeCompletion(
  kind: number,
  completionId: bigint,
  userContext: bigint,
  peerRoutingId: Buffer | null,
  sendResult: number,
  terminalErrno: number,
  requestResult: number,
  parts?: Buffer[]
): NativeCompletion {
  // A JS object literal avoids setting each named property through Node-API.
  const completion: Omit<NativeCompletion, 'parts'> & { parts?: Buffer[] } = {
    kind, completionId, userContext, peerRoutingId, sendResult, terminalErrno, requestResult
  };
  if (parts !== undefined) completion.parts = parts;
  return completion;
}
