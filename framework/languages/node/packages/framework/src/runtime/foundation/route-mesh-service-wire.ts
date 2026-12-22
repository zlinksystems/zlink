import { zlink } from '../protocol/generated/service-wire-v1';
import {
  BOUNDS,
  COMMANDS,
  CONSTANTS
} from '../protocol/generated/service_wire_validator.generated';
import { serviceWireCase, ServiceWireCommand } from './service-wire-constants';
import { ServiceWireProtocolError } from './service-wire-m6a-codec';
import {
  decodeServiceWireFields,
  decodeServiceWireRecord,
  encodeServiceRecord,
  type ServiceWireValue
} from './service-wire-protobuf';
import type {
  ServiceNodeDescriptor,
  ServiceNodeState,
  ServiceObjectRole,
  ServiceStatefulCapability
} from './service-topology-registry';

const {
  InstanceOperationKind,
  RuntimeState,
  ObjectRole,
  StatefulObjectKind,
  RelocationPolicyKind
} = zlink.framework.service.v1;
const helloCommand = serviceWireCase(COMMANDS.hello);
const admitCommand = serviceWireCase(COMMANDS.admit);
const updateCommand = serviceWireCase(COMMANDS.update);
const instanceOperationCommand = serviceWireCase(COMMANDS.instance_spot);

type StatefulCapabilityVector = zlink.framework.service.v1.IStatefulCapabilityVector;

const stateByWire = {
  [RuntimeState.RUNTIME_STATE_PREPARING]: 'preparing',
  [RuntimeState.RUNTIME_STATE_SERVING]: 'serving',
  [RuntimeState.RUNTIME_STATE_DRAINING]: 'draining',
  [RuntimeState.RUNTIME_STATE_STOPPED]: 'stopped',
  [RuntimeState.RUNTIME_STATE_ERROR]: 'error'
} as const;
const roleByWire = {
  [ObjectRole.OBJECT_ROLE_NONE]: 'none',
  [ObjectRole.OBJECT_ROLE_CLIENT]: 'client',
  [ObjectRole.OBJECT_ROLE_SERVER]: 'server'
} as const;
const kindByWire = {
  [StatefulObjectKind.STATEFUL_OBJECT_KIND_ACTOR]: 'actor',
  [StatefulObjectKind.STATEFUL_OBJECT_KIND_USER_SPOT]: 'user_spot',
  [StatefulObjectKind.STATEFUL_OBJECT_KIND_INSTANCE_SPOT]: 'instance_spot'
} as const;
const policyByWire = {
  [RelocationPolicyKind.RELOCATION_POLICY_KIND_DISABLED]: 'disabled',
  [RelocationPolicyKind.RELOCATION_POLICY_KIND_RECREATE]: 'recreate',
  [RelocationPolicyKind.RELOCATION_POLICY_KIND_SNAPSHOT]: 'snapshot'
} as const;

function byWireName<T extends string>(
  values: Readonly<Record<number, T>>
): Readonly<Record<T, number>> {
  return Object.fromEntries(
    Object.entries(values).map(([code, name]) => [name, Number(code)])
  ) as Readonly<Record<T, number>>;
}

const stateToWire = byWireName(stateByWire);
const roleToWire = byWireName(roleByWire);
export const statefulKindToWire = byWireName(kindByWire);
const policyToWire = byWireName(policyByWire);

type CommandName = keyof typeof ServiceWireCommand;
const commandDefinitions = new Map(
  Object.values(COMMANDS).map((definition) => [serviceWireCase(definition), definition])
);
type AdmissionCommand = typeof helloCommand | typeof admitCommand | typeof updateCommand;
type Admission = zlink.framework.service.v1.ServiceAdmission.$Properties;

export interface RouteMeshIngressRecord {
  readonly command: number;
  readonly wire: ServiceWireValue;
  readonly application: boolean;
  readonly payload: Uint8Array | undefined;
}

export class RouteMeshCategoryError extends ServiceWireProtocolError {
  constructor(readonly record: ServiceWireValue) {
    super('Service command does not match the binding receive category.');
  }
}

export function serviceRecordCommand(wire: ServiceWireValue): number | undefined {
  return ServiceWireCommand[wire.command as CommandName];
}

export function serviceRecordCorrelation(wire: ServiceWireValue): bigint | undefined {
  const name = wire.command as CommandName;
  const body = wire[name] as ServiceWireValue | undefined;
  const candidate =
    name === instanceOperationCommand
      ? (body?.replyRoute as ServiceWireValue | undefined)?.replyRouteId
      : body?.correlation;
  return typeof candidate === 'bigint' && candidate > 0n && candidate <= BOUNDS.signed64Max
    ? candidate
    : undefined;
}

export function decodeRouteMeshIngress(
  parts: readonly Uint8Array[],
  request: boolean
): RouteMeshIngressRecord {
  return projectRouteMeshIngress(decodeServiceWireFields(parts), request);
}

export function decodeRouteMeshRecord(
  parts: readonly Uint8Array[],
  request: boolean
): { record: RouteMeshIngressRecord; fields: readonly Buffer[] } {
  const decoded = decodeServiceWireRecord(parts);
  return {
    record: projectRouteMeshIngress(decoded, request),
    fields: decoded.payload === undefined ? [decoded.head] : [decoded.head, decoded.payload]
  };
}

function projectRouteMeshIngress(
  { value: wire, payload }: ReturnType<typeof decodeServiceWireFields>,
  request: boolean
): RouteMeshIngressRecord {
  const name = wire.command as CommandName;
  const definition = commandDefinitions.get(name)!;
  const transfer =
    definition.transfer === 'operationKind'
      ? (wire[name] as ServiceWireValue).operationKind ===
        InstanceOperationKind.INSTANCE_OPERATION_KIND_REQUEST
        ? 'request'
        : 'send'
      : definition.transfer;
  if (transfer !== (request ? 'request' : 'send')) {
    throw new RouteMeshCategoryError(wire);
  }
  return { command: definition.id, wire, payload, application: definition.layer === 'application' };
}

export function encodeRouteMeshAdmission(
  command: number,
  descriptor: ServiceNodeDescriptor
): Buffer {
  const name =
    command === ServiceWireCommand.hello
      ? helloCommand
      : command === ServiceWireCommand.admit
        ? admitCommand
        : updateCommand;
  const extension = {
    runtimeState: stateToWire[descriptor.state === 'retiring' ? 'draining' : descriptor.state],
    applicationVersion: descriptor.applicationVersion,
    spotTypes: { items: descriptor.spotTypes ?? [] },
    statefulCapabilities: {
      items: (descriptor.statefulCapabilities ?? []).map((entry) => ({
        objectKind: statefulKindToWire[entry.objectKind],
        type: entry.stableType,
        relocationPolicy: policyToWire[entry.policy]
      }))
    } satisfies StatefulCapabilityVector,
    maintenanceWave: descriptor.maintenanceWave,
    protocolCapabilities: { items: descriptor.protocolCapabilities },
    objectRole: roleToWire[descriptor.objectRole],
    placementWeight: descriptor.placementWeight,
    activeCapacityLimit: descriptor.activeCapacityLimit,
    pendingCapacityLimit: descriptor.pendingCapacityLimit,
    activeCapacityUsed: descriptor.activeCapacityUsed,
    pendingCapacityUsed: descriptor.pendingCapacityUsed
  };
  const admission = {
    case_1: {
      routeMesh: {
        meshName: descriptor.meshName,
        lifecycleGeneration: descriptor.lifecycleGeneration,
        descriptorRevision: descriptor.descriptorRevision,
        advertisedEndpoint: descriptor.advertisedEndpoint,
        channels: {
          items: descriptor.channels.map(({ name, weight }) => ({ channelName: name, weight }))
        },
        securityIdentity: descriptor.securityIdentity,
        extension
      }
    }
  } satisfies { case_1: { [Field in keyof NonNullable<Admission['case_1']>]: unknown } };
  return encodeServiceRecord(
    name,
    name === helloCommand ? { wireMajor: CONSTANTS.wireMajor, admission } : { admission }
  );
}

export function routeMeshDescriptor(
  wire: ServiceWireValue,
  sourceRid: string
): ServiceNodeDescriptor {
  const name = wire.command as AdmissionCommand;
  const value = (
    wire[name] as {
      admission: Admission;
    }
  ).admission.case_1?.routeMesh;
  if (value == null) throw new ServiceWireProtocolError('Expected a RouteMesh admission.');
  const extension = value.extension!;
  return {
    meshName: value.meshName!,
    nodeRoutingId: sourceRid,
    lifecycleGeneration: value.lifecycleGeneration as unknown as bigint,
    descriptorRevision: value.descriptorRevision as unknown as bigint,
    advertisedEndpoint: value.advertisedEndpoint!,
    channels: (value.channels!.items ?? []).map(({ channelName, weight }) => ({
      name: channelName!,
      weight: weight!
    })),
    securityIdentity: value.securityIdentity!,
    state: stateByWire[extension.runtimeState as keyof typeof stateByWire] as ServiceNodeState,
    applicationVersion: extension.applicationVersion as unknown as bigint,
    ...(extension.maintenanceWave == null ? {} : { maintenanceWave: extension.maintenanceWave }),
    protocolCapabilities: extension.protocolCapabilities!.items!,
    spotTypes: extension.spotTypes!.items ?? [],
    statefulCapabilities: (extension.statefulCapabilities!.items ?? []).map((entry) => ({
      objectKind: kindByWire[
        entry.objectKind as keyof typeof kindByWire
      ] as ServiceStatefulCapability['objectKind'],
      stableType: entry.type!,
      policy: policyByWire[
        entry.relocationPolicy as keyof typeof policyByWire
      ] as ServiceStatefulCapability['policy']
    })),
    objectRole: roleByWire[extension.objectRole as keyof typeof roleByWire] as ServiceObjectRole,
    placementWeight: extension.placementWeight!,
    activeCapacityLimit: extension.activeCapacityLimit ?? 0,
    pendingCapacityLimit: extension.pendingCapacityLimit!,
    activeCapacityUsed: extension.activeCapacityUsed!,
    pendingCapacityUsed: extension.pendingCapacityUsed!
  };
}
