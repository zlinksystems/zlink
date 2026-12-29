/* SPDX-License-Identifier: Apache-2.0 */

import { readFileSync } from 'node:fs';
import { rootCertificates } from 'node:tls';
import { Agent, buildConnector, Client, Pool, ProxyAgent, type Dispatcher } from 'undici';
import type { HttpClientOptions } from './options';
import { ConnectionTracker } from './connection-tracker';

/**
 * Builds the undici dispatcher for the wrapper: a `ProxyAgent` when a proxy is configured (proxy
 * authentication carried as a token), otherwise an `Agent` carrying any TLS customisation (trust
 * certificate + mTLS client certificate) and the connector timeout. Separated from the runtime so
 * dispatcher construction is independent of request orchestration.
 */
export function createDispatcher(
  options: HttpClientOptions,
  tracker: ConnectionTracker
): Dispatcher {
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

  connect['timeout'] = 0;
  const wrapConnector = (connector: ReturnType<typeof buildConnector>) => tracker.wrap(connector);
  if (options.proxy !== undefined) {
    return new ProxyAgent({
      uri: options.proxy,
      ...(options.proxyAuthorization !== undefined ? { token: options.proxyAuthorization } : {}),
      proxyTls: { timeout: 0 },
      requestTls: connect,
      clientFactory: (origin, factoryOptions) => {
        const proxyConnect = (factoryOptions as { connect: ReturnType<typeof buildConnector> })
          .connect;
        return new Client(origin, {
          ...factoryOptions,
          connect: wrapConnector(proxyConnect),
          headersTimeout: 0
        });
      },
      factory: (origin, poolOptions) => {
        const requestConnect = (poolOptions as { connect: ReturnType<typeof buildConnector> })
          .connect;
        return new Pool(origin, { ...poolOptions, connect: wrapConnector(requestConnect) });
      }
    });
  }
  return new Agent({
    connect: wrapConnector(buildConnector(connect as Parameters<typeof buildConnector>[0]))
  });
}
