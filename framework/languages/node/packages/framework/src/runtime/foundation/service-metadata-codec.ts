import type { zlink } from '../protocol/generated/service-wire-v1';
import { ZLinkConfigurationException } from '../../contracts/Configuration/ConfigurationException';
import {
  ZLinkMessageMetadataEmpty,
  zlinkMessageMetadata,
  type ZLinkMessageMetadata
} from '../../contracts/Common/ZLinkMessageMetadata';
import {
  BOUNDS,
  validators,
  type ValidationError
} from '../protocol/generated/service_wire_validator.generated';

type MetadataItems = NonNullable<zlink.framework.service.v1.IMetadataFrame['items']>;
export type ServiceMetadataWire = { readonly items: MetadataItems };
const validateMetadataFrame: (value: {
  readonly items: Readonly<MetadataItems>;
}) => ValidationError | null = validators.MetadataFrame;

export function createServiceMetadata(
  entries: ReadonlyMap<string, string>
): ServiceMetadataWire | undefined {
  if (entries.size === 0) return undefined;
  const items = Array.from(entries, ([key, value]) => ({ key, value }));
  if (applicationMetadataInvalid(items)) {
    throw new ZLinkConfigurationException(
      `Invalid application metadata (maximum ${BOUNDS.metadataBytes} bytes).`
    );
  }
  return { items };
}

export function projectServiceMetadata(
  frame: ServiceMetadataWire | null | undefined
): ZLinkMessageMetadata {
  return frame == null
    ? ZLinkMessageMetadataEmpty
    : zlinkMessageMetadata(new Map(frame.items.map(({ key, value }) => [key!, value!])));
}

export function applicationMetadataInvalid(items: Readonly<MetadataItems>): boolean {
  return items.length !== 0 && validateMetadataFrame({ items }) !== null;
}
