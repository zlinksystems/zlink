/* SPDX-License-Identifier: Apache-2.0 */

import { type Dispatcher } from 'undici';
import type { HttpClientOptions } from './options';
import { CookieJar } from './cookie-jar';
import { RequestPerformer, type HttpRequestSpec, type RawResult } from './request-performer';
import { createDispatcher } from './transport-factory';
import { RetryPolicy } from './retry-policy';
import { ConnectionTracker } from './connection-tracker';
import { ZLinkFrameworkException, ZLinkFrameworkErrorKind } from '@zlink-systems/framework';

/**
 * Wires the undici dispatcher, request performer, and retry policy. Dispatcher construction lives in
 * `transport-factory` and the retry/timeout loop in {@link RetryPolicy}. Submission is the caller's
 * native `Promise`; the event loop is never blocked. Mirrors the C++ `http_client_runtime.cpp`.
 */
export class HttpClientRuntime {
  private readonly cookieJar = new CookieJar();
  private readonly dispatcher: Dispatcher;
  private readonly performer: RequestPerformer;
  private readonly retryPolicy: RetryPolicy;
  private readonly connectionTracker: ConnectionTracker;
  private closed = false;

  constructor(options: HttpClientOptions) {
    this.connectionTracker = new ConnectionTracker(options.timeoutMs);
    this.dispatcher = createDispatcher(options, this.connectionTracker);
    this.performer = new RequestPerformer(options, this.cookieJar, this.dispatcher);
    this.retryPolicy = new RetryPolicy(options);
  }

  async executeAsync(spec: HttpRequestSpec): Promise<RawResult> {
    if (this.closed) {
      throw new ZLinkFrameworkException(
        ZLinkFrameworkErrorKind.Unavailable,
        'HTTP client is closed'
      );
    }
    return this.retryPolicy.execute(spec, async (request, controller, timeoutMs) => {
      return this.connectionTracker.run(controller.signal, timeoutMs, () =>
        this.performer.perform(request, controller.signal)
      );
    });
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    this.connectionTracker.destroy(new Error('HTTP client is closed'));
    await this.dispatcher.destroy(new Error('HTTP client is closed'));
  }
}
