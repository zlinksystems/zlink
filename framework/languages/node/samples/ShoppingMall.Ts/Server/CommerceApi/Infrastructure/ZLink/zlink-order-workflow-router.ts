import { Inject, Injectable } from '@nestjs/common';
import { setTimeout as delay } from 'node:timers/promises';
import { ZLinkFrameworkErrorKind, ZLinkFrameworkException } from '@zlink-systems/framework';
import type { ZLinkSpotOutbound } from '@zlink-systems/framework';
import { ZLINK_SPOT_OUTBOUND } from '@zlink-systems/nestjs';
import { SampleNames } from '../../../../Shared/Configuration/sample-names';
import { OrderWorkflowRouterPort } from '../../Application/order-workflow-router-port';
import {
  ContinueOrderWorkflowReq,
  RebuildOrderProjectionReq,
  StartOrderWorkflowReq
} from '../../../../Shared/Contracts/messages';
import {
  PrepareInventoryEffectReq,
  PrepareInventoryReservedReq,
  PrepareRelocationCheckpointReq,
  VerifyExpectedVersionFenceReq
} from '../../../Shared/Internal/shoppingmall-workflow-messages';
import type { VerifyExpectedVersionFenceRes } from '../../../Shared/Internal/shoppingmall-workflow-messages';
import type {
  ContinueOrderWorkflowRes,
  RebuildOrderProjectionRes,
  StartOrderWorkflowRes
} from '../../../../Shared/Contracts/messages';

@Injectable()
class ZLinkOrderWorkflowRouter implements OrderWorkflowRouterPort {
  constructor(@Inject(ZLINK_SPOT_OUTBOUND) private readonly spots: ZLinkSpotOutbound) {}

  start(request: StartOrderWorkflowReq): Promise<StartOrderWorkflowRes> {
    return this.request(request);
  }

  prepareInventory(request: StartOrderWorkflowReq): Promise<StartOrderWorkflowRes> {
    return this.request(
      new PrepareInventoryReservedReq(
        request.orderId,
        request.cartId,
        request.shippingAddressId,
        request.paymentMethodId,
        request.idempotencyKey,
        request.sourceCommandId,
        request.lines,
        request.amount,
        request.currency
      )
    );
  }

  prepareInventoryEffect(request: StartOrderWorkflowReq): Promise<StartOrderWorkflowRes> {
    return this.request(
      new PrepareInventoryEffectReq(
        request.orderId,
        request.cartId,
        request.shippingAddressId,
        request.paymentMethodId,
        request.idempotencyKey,
        request.sourceCommandId,
        request.lines,
        request.amount,
        request.currency
      )
    );
  }

  prepareRelocationCheckpoint(
    request: StartOrderWorkflowReq
  ): Promise<StartOrderWorkflowRes & { objectGeneration: string }> {
    return this.request(
      new PrepareRelocationCheckpointReq(
        request.orderId,
        request.cartId,
        request.shippingAddressId,
        request.paymentMethodId,
        request.idempotencyKey,
        request.sourceCommandId,
        request.lines,
        request.amount,
        request.currency
      )
    );
  }

  continue(orderId: string): Promise<ContinueOrderWorkflowRes> {
    return this.request(new ContinueOrderWorkflowReq(orderId, `continue-${orderId}`));
  }

  rebuild(orderId: string): Promise<RebuildOrderProjectionRes> {
    return this.request(new RebuildOrderProjectionReq(orderId, `rebuild-${orderId}`));
  }

  async verifyExpectedVersionFence(orderId: string): Promise<VerifyExpectedVersionFenceRes> {
    for (let attempt = 0; attempt < 16; attempt++) {
      const result = await this.request<VerifyExpectedVersionFenceRes>(
        new VerifyExpectedVersionFenceReq(orderId)
      );
      if (result.rejected) return result;
    }
    throw new Error(
      `Expected-version fence was not exercised by a second workflow instance for '${orderId}'.`
    );
  }

  // --8<-- [start:doc-sm-api-request]
  private async request<TResponse>(payload: object): Promise<TResponse> {
    const orderId = requireOrderId(payload);
    const submit = () =>
      this.spots
        .requestToSpot(orderId, payload)
        .instanceSpot(SampleNames.orderWorkflowSpotType)
        .inMesh(SampleNames.orderWorkflowSpotMesh)
        .timeout(SampleNames.requestTimeout)
        .submit<TResponse>();

    try {
      return await submit();
    } catch (error) {
      if (
        !(error instanceof ZLinkFrameworkException) ||
        (error.kind !== ZLinkFrameworkErrorKind.Unavailable &&
          error.kind !== ZLinkFrameworkErrorKind.ShuttingDown) ||
        !(
          payload instanceof StartOrderWorkflowReq ||
          payload instanceof ContinueOrderWorkflowReq ||
          payload instanceof RebuildOrderProjectionReq
        )
      ) {
        throw error;
      }
      // Wait for node discovery to refresh before submitting the same command.
      await delay(SampleNames.workflowRetryDelay);
      console.log(
        `shoppingmall-request-retry order=${orderId} request=${payload.constructor.name} kind=${ZLinkFrameworkErrorKind[error.kind]}`
      );
      return submit();
    }
  }
  // --8<-- [end:doc-sm-api-request]
}

function requireOrderId(payload: object): string {
  const orderId = (payload as { readonly orderId?: unknown }).orderId;
  if (typeof orderId !== 'string' || orderId.length === 0) {
    throw new Error('Order workflow request requires a non-empty orderId.');
  }
  return orderId;
}

export { ZLinkOrderWorkflowRouter };
