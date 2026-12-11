import {
  decodeMaintenanceRelocationControl,
  encodeMaintenanceRelocationControl,
  projectMaintenanceRelocationControl,
  type ServiceMaintenanceRelocationControl
} from '../foundation/service-stateful-wire-codec';
import { decodeServiceWireRecord } from '../foundation/service-wire-protobuf';

export type ZLinkServiceRelocationControlRequest = ServiceMaintenanceRelocationControl;
export type ZLinkServiceRelocationControlResponse = ServiceMaintenanceRelocationControl;

export const encodeServiceRelocationControlRequest = encodeMaintenanceRelocationControl;
export const encodeServiceRelocationControlResponse = encodeMaintenanceRelocationControl;
export const decodeServiceRelocationControlResponse = decodeMaintenanceRelocationControl;

export function decodeServiceRelocationControlRequest(
  frame: Uint8Array | readonly Uint8Array[]
): ZLinkServiceRelocationControlRequest | undefined {
  const { value, payload } = decodeServiceWireRecord(frame instanceof Uint8Array ? [frame] : frame);
  return projectMaintenanceRelocationControl(value, payload);
}
