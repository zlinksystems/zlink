/* SPDX-License-Identifier: Apache-2.0 */

import { readFileSync } from 'node:fs';
import { rootCertificates } from 'node:tls';
import { Agent, Client, ProxyAgent, type Dispatcher } from 'undici';
import type { HttpClientOptions } from './options';

/**
 * Builds the undici dispatcher for the wrapper: a `ProxyAgent` when a proxy is configured (proxy
 * authentication carried as a token), otherwise an `Agent` carrying any TLS customisation (trust
 * certificate + mTLS client certificate) and the connector timeout. Separated from the runtime so
 * dispatcher construction is independent of request orchestration.
 */
export function createDispatcher(options: HttpClientOptions): Dispatcher | undefined {
  const connect: Record<string, unknown> = {};
  if (options.trustCertificateFile !== undefined) {
    // Add the custom certificate to the default roots rather than replacing them, so public-CA
    // HTTPS targets keep working when a test/internal trust certificate is configured.
    connect['ca'] = [...rootCertificates, readFileSync(options.trustCertificateFile, 'utf8')];
  }
  if (options.clientCertificate !== undefined) {
    connect['cert'] = readFileSync(options.clientCertificate.certificatePath);
    connect['key'] = readFileSync(options.clientCertificate.keyPath);
  }

  // The attempt budget must also bound connection establishment, which the
  // request abort signal does not reach while a socket is still connecting:
  // undici destroys a socket that has not connected within the connector
  // timeout, so carry the client timeout into every connector it builds.
  connect['timeout'] = options.timeoutMs;
  if (options.proxy !== undefined) {
    return new ProxyAgent({
      uri: options.proxy,
      ...(options.proxyAuthorization !== undefined ? { token: options.proxyAuthorization } : {}),
      proxyTls: { timeout: options.timeoutMs },
      requestTls: connect,
      // The CONNECT exchange itself runs on this tunnel client; bound its
      // response wait by the same budget instead of the dispatcher default.
      clientFactory: (origin, factoryOptions) =>
        new Client(origin, { ...factoryOptions, headersTimeout: options.timeoutMs })
    });
  }
  return new Agent({ connect });
}
