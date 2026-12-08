import { join, resolve } from 'node:path';
import { ZLinkConfigurationException } from '../../contracts/Configuration/ConfigurationException';

export interface OpenedConnectToken {
  readonly clientId: bigint;
  readonly spotAddress: string;
  readonly issuedAt: bigint;
  readonly expiresAt: bigint;
  readonly applicationData: Uint8Array;
}

interface ConnectTokenAddon {
  open(
    protocolId: bigint,
    token: Buffer,
    key: Buffer
  ):
    | {
        clientId: bigint;
        spotAddress: string;
        expiresAt: bigint;
        userData: Buffer;
      }
    | undefined;
}

const addonFile = 'zlink_connect_token.node';

function bundledPlatform(): string | undefined {
  if (process.arch !== 'x64') return undefined;
  if (process.platform === 'linux') return 'linux-x64';
  if (process.platform === 'win32') return 'win-x64';
  return undefined;
}

// Load order: ZLINK_UDP_NATIVE_DIR, then the addon and Core UDP issuer shipped inside this
// package (native/lib on Linux, native/bin on Windows). Only a STREAM node that enables connect
// token verification gets here, so a missing file never affects other uses.
function loadAddon(): ConnectTokenAddon {
  const directories: string[] = [];
  const environmentDirectory = process.env.ZLINK_UDP_NATIVE_DIR;
  if (environmentDirectory !== undefined && environmentDirectory !== '') {
    directories.push(environmentDirectory);
  }
  directories.push(
    join(__dirname, '../../../native', process.platform === 'win32' ? 'bin' : 'lib')
  );
  const attempts: string[] = [];
  for (const directory of directories) {
    const path = resolve(directory, addonFile);
    try {
      return require(path) as ConnectTokenAddon;
    } catch (error) {
      const code = (error as NodeJS.ErrnoException).code;
      if (code !== 'MODULE_NOT_FOUND' && code !== 'ERR_DLOPEN_FAILED') throw error;
      attempts.push(
        `${path} (${code === 'MODULE_NOT_FOUND' ? 'not found' : (error as Error).message})`
      );
    }
  }
  const issuer = process.platform === 'win32' ? 'zlink_udp_issuer.dll' : 'libzlink_udp_issuer.so';
  throw new ZLinkConfigurationException(
    `STREAM connect token verification needs ${addonFile} and ${issuer} for ` +
      `${process.platform}-${process.arch} (bundled platforms: linux-x64, win-x64` +
      `${bundledPlatform() === undefined ? '; this platform has no bundled copy' : ''}), ` +
      `but they could not be loaded: ${attempts.join('; ')}. Set ZLINK_UDP_NATIVE_DIR to a ` +
      `directory containing both files, or turn connect token verification off.`
  );
}

const applicationOffset = 10;
const maximumUnixSeconds = 253402300799n;

export class ConnectTokenOpener {
  readonly #addon: ConnectTokenAddon;
  readonly #key: Buffer;
  readonly #previousKey: Buffer | undefined;

  constructor(
    private readonly protocolId: bigint,
    key: Uint8Array,
    previousKey: Uint8Array | undefined
  ) {
    this.#addon = loadAddon();
    this.#key = Buffer.from(key);
    this.#previousKey = previousKey === undefined ? undefined : Buffer.from(previousKey);
  }

  open(token: Buffer): OpenedConnectToken | undefined {
    const opened =
      this.#addon.open(this.protocolId, token, this.#key) ??
      (this.#previousKey === undefined
        ? undefined
        : this.#addon.open(this.protocolId, token, this.#previousKey));
    if (opened === undefined) return undefined;

    const { clientId, spotAddress, expiresAt, userData } = opened;
    try {
      const issuedAt = userData.readBigUInt64LE(0);
      const end = applicationOffset + userData.readUInt16LE(8);
      if (
        end > userData.length ||
        userData.subarray(end).some((byte) => byte !== 0) ||
        issuedAt > maximumUnixSeconds ||
        expiresAt > maximumUnixSeconds
      ) {
        return undefined;
      }
      return {
        clientId,
        spotAddress,
        issuedAt,
        expiresAt,
        applicationData: Uint8Array.from(userData.subarray(applicationOffset, end))
      };
    } finally {
      userData.fill(0);
    }
  }
}
