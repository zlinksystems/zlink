/* SPDX-License-Identifier: Apache-2.0 */

import { type Dispatcher } from 'undici';
import type { HttpClientOptions } from './options';
import { CookieJar } from './cookie-jar';
import { RequestPerformer, type HttpRequestSpec, type RawResult } from './request-performer';
import { createDispatcher } from './transport-factory';
import { RetryPolicy } from './retry-policy';

/**
 * Wires the undici dispatcher, request performer, and retry policy. Dispatcher construction lives in
 * `transport-factory` and the retry/timeout loop in {@link RetryPolicy}. Submission is the caller's
 * native `Promise`; the event loop is never blocked. Mirrors the C++ `http_client_runtime.cpp`.
 */
export class HttpClientRuntime {
  private readonly cookieJar = new CookieJar();
  private readonly dispatcher: Dispatcher | undefined;
  private readonly performer: RequestPerformer;
  private readonly retryPolicy: RetryPolicy;

  constructor(private readonly options: HttpClientOptions) {
    this.dispatcher = createDispatcher(options);
    this.performer = new RequestPerformer(options, this.cookieJar, this.dispatcher);
    this.retryPolicy = new RetryPolicy(options);
  }

  async executeAsync(spec: HttpRequestSpec): Promise<RawResult> {
    return this.retryPolicy.execute(spec, async (request, controller, timeoutMs) => {
      if (timeoutMs === this.options.timeoutMs) {
        return this.performer.perform(request, controller.signal);
      }

      const dispatcher = createDispatcher({ ...this.options, timeoutMs });
      if (dispatcher === undefined) {
        return this.performer.perform(request, controller.signal);
      }

      const destroyOnAbort = () => {
        void dispatcher.destroy();
      };
      controller.signal.addEventListener('abort', destroyOnAbort, { once: true });
      try {
        return await this.performer.perform(request, controller.signal, dispatcher);
      } finally {
        controller.signal.removeEventListener('abort', destroyOnAbort);
        await dispatcher.close();
      }
    });
  }

  async close(): Promise<void> {
    if (this.dispatcher !== undefined) {
      await this.dispatcher.close();
    }
  }
}
