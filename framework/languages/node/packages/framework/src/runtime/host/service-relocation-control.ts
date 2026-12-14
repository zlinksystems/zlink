import {
  decodeMaintenanceRelocationControl,
  encodeMaintenanceRelocationControl,
  type ServiceMaintenanceRelocationControl,
  type ServiceMaintenanceRelocationData
} from '../foundation/service-stateful-wire-codec';

export type ZLinkServiceRelocationControlRequest = Exclude<
  ServiceMaintenanceRelocationControl,
  ServiceMaintenanceRelocationData
>;
export type ZLinkServiceRelocationControlResponse = ServiceMaintenanceRelocationControl;

export const encodeServiceRelocationControlRequest = encodeMaintenanceRelocationControl;
export const encodeServiceRelocationControlResponse = encodeMaintenanceRelocationControl;
export const decodeServiceRelocationControlResponse = decodeMaintenanceRelocationControl;
