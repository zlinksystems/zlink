// SPDX-License-Identifier: MPL-2.0

import type { BufferLike } from '../../contracts/core/buffer_like';
import {
  Message,
  consumeSubmittedMessage,
} from '../../contracts/messaging/message';
import type {
  ReplyOperation,
  ReplySubmitOperation,
  SendOperation,
  SendSubmission,
  SendSubmitOperation,
} from '../../contracts/messaging/operations';
import { PartOperationBase, type OperationPayloadValue } from './send_operation_base';

export interface ReceivedSendOperations<Target> {
  send(target: Target, payload: OperationPayloadValue<Message>): void;
  sendManaged(target: Target, payload: OperationPayloadValue<Message>): SendSubmission;
}

class RuntimeReceivedSendOperation<Target>
  extends PartOperationBase<Message | BufferLike, Message>
  implements SendOperation, SendSubmitOperation {

  constructor(
    private readonly _target: Target,
    private readonly _operations: ReceivedSendOperations<Target>
  ) {
    super((message) => message instanceof Message ? message : Message.from(message));
  }

  submit(): SendSubmission {
    return this._operations.sendManaged(this._target, this.consumePayload());
  }

  submit_sync(): void {
    this._operations.send(this._target, this.consumePayload());
  }
}

class RuntimeReceivedReplyOperation
  extends PartOperationBase<Message | BufferLike, Message | BufferLike>
  implements ReplyOperation, ReplySubmitOperation {
  private readonly _invoke: (parts: readonly (Message | BufferLike)[]) => void;

  constructor(invoke: (parts: readonly (Message | BufferLike)[]) => void) {
    super((message) => message);
    this._invoke = invoke;
  }

  submit(): void {
    const parts = this.consumeParts();
    this._invoke(parts);
    for (const part of parts) {
      if (part instanceof Message) consumeSubmittedMessage(part);
    }
  }
}

export function createReceivedSendOperation<Target>(
  target: Target,
  operations: ReceivedSendOperations<Target>
): SendOperation {
  return new RuntimeReceivedSendOperation(target, operations);
}

export function createReceivedReplyOperation(
  invoke: (parts: readonly (Message | BufferLike)[]) => void
): ReplyOperation {
  return new RuntimeReceivedReplyOperation(invoke);
}
