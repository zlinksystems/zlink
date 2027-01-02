import type { ZLinkRequestHandler } from '@zlink-systems/framework';
import { zlinkRequestHandler } from '@zlink-systems/nestjs';
import { Names, PacketNames } from './constants';

export class PingRequest {
  constructor(readonly message: string) {}
}
export class PingResponse {
  constructor(readonly message: string) {}
}

@zlinkRequestHandler(Names.api, PacketNames.ping)
export class PingHandler implements ZLinkRequestHandler<PingRequest, PingResponse> {
  async handle(request: PingRequest): Promise<PingResponse> {
    return new PingResponse(request.message);
  }
}
