import { ZlinkStreamErrorCode, ZlinkStreamTransport } from '../../Contracts';
import { connectorError } from '../ZlinkStreamSupport';
import { isUrlHost } from './ZlinkStreamUrlHost';

const PORT_MAX = 65535;

export function inferTransport(endpoint: string): ZlinkStreamTransport {
  const scheme = validUrlScheme(endpoint);
  if (scheme === undefined) {
    throw connectorError(
      ZlinkStreamErrorCode.ConfigurationError,
      'Endpoint is invalid.',
      new TypeError('Invalid URL')
    );
  }
  switch (scheme) {
    case 'ws':
      return ZlinkStreamTransport.WebSocket;
    case 'wss':
      return ZlinkStreamTransport.WebSocketSecure;
    default:
      throw connectorError(
        ZlinkStreamErrorCode.ConfigurationError,
        'The TypeScript Stream Connector supports only ws:// and wss:// endpoints.'
      );
  }
}

/**
 * Returns the lowercase scheme of an absolute URL, or undefined when the WHATWG URL parser rejects
 * it. The platform `URL` is not used because React Native ships a partial one that does not
 * validate. Only the scheme, host and port can make a URL invalid.
 */
function validUrlScheme(endpoint: string): string | undefined {
  const parts = /^([a-z][a-z0-9+.-]*):([\s\S]*)$/i.exec(withoutIgnoredCharacters(endpoint));
  if (parts === null) return undefined;
  const scheme = parts[1].toLowerCase();
  const rest = parts[2];
  let valid: boolean;
  switch (scheme) {
    case 'ws':
    case 'wss':
    case 'http':
    case 'https':
    case 'ftp':
      valid = isAuthority(/^[/\\]*([^/\\?#]*)/.exec(rest)![1], false);
      break;
    case 'file': {
      const host = /^[/\\]{2}([^/\\?#]+)/.exec(rest)?.[1];
      valid = host === undefined || /^[a-z][:|]$/i.test(host) || isUrlHost(host, false);
      break;
    }
    default: {
      const authority = /^\/\/([^/?#]*)/.exec(rest)?.[1];
      valid = authority === undefined || authority === '' || isAuthority(authority, true);
    }
  }
  return valid ? scheme : undefined;
}

/** The URL parser drops C0 controls and spaces at both ends, and every tab and line break. */
function withoutIgnoredCharacters(endpoint: string): string {
  let start = 0;
  let end = endpoint.length;
  while (start < end && endpoint.charCodeAt(start) <= 0x20) start += 1;
  while (end > start && endpoint.charCodeAt(end - 1) <= 0x20) end -= 1;
  return endpoint.slice(start, end).replace(/[\t\n\r]/g, '');
}

function isAuthority(authority: string, opaqueHost: boolean): boolean {
  const hostAndPort = authority.slice(authority.lastIndexOf('@') + 1);
  // A colon inside brackets belongs to an IPv6 address.
  const parts = /^((?:\[[^\]]*(?:\]|$)|[^:[])*)(?::([\s\S]*))?$/.exec(hostAndPort);
  if (parts === null || parts[1] === '') return false;
  const port = parts[2] as string | undefined;
  if (port !== undefined && !(/^[0-9]*$/.test(port) && Number(port) <= PORT_MAX)) return false;
  return isUrlHost(parts[1], opaqueHost);
}
