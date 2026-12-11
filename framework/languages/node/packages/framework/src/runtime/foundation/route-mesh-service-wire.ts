import { zlink } from '../protocol/generated/service-wire-v1';
import { BOUNDS, COMMANDS, CONSTANTS, RUNTIME_RULES } from '../protocol/generated/service_wire_validator.generated';
import { ServiceWireCommand } from './service-wire-constants.generated';
import { ServiceWireProtocolError } from './service-wire-m6a-codec';
import {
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

const { InstanceOperationKind } = zlink.framework.service.v1;
const [, routeMeshCase] = RUNTIME_RULES['route-mesh-message-size-integrity'];
const [, instanceOperationCommand] = RUNTIME_RULES['instance-operation-timeout-ownership'];

type StatefulCapabilityMessage = (typeof RUNTIME_RULES)['stateful-capability-integrity'][0];
type StatefulCapabilityVector = Parameters<
  (typeof zlink.framework.service.v1)[StatefulCapabilityMessage]['encode']
>[0];

const stateByWire = [undefined, 'preparing', 'serving', 'draining', 'stopped', 'error'] as const;
const roleByWire = [undefined, 'none', 'client', 'server'] as const;
const kindByWire = [undefined, undefined, 'actor', 'user_spot', 'instance_spot'] as const;
const policyByWire = [undefined, 'disabled', 'recreate', 'snapshot'] as const;

type CommandName = keyof typeof ServiceWireCommand;
const applicationCommands = new Set<number>(
  Object.values(COMMANDS).filter((command) => command.layer === 'application')
    .map((command) => command.id)
);
type AdmissionCommand = 'hello' | 'admit' | 'update';
type Admission = zlink.framework.service.v1.IRouteMeshAdmission;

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
  const candidate = name === instanceOperationCommand
    ? (body?.replyRoute as ServiceWireValue | undefined)?.replyRouteId
    : body?.correlation;
  return typeof candidate === 'bigint' && candidate > 0n && candidate <= BOUNDS.signed64Max ? candidate : undefined;
}

export function decodeRouteMeshIngress(
  parts: readonly Uint8Array[],
  request: boolean
): RouteMeshIngressRecord {
  const { value: wire, payload } = decodeServiceWireRecord(parts);
  const name = wire.command as CommandName;
  const command = ServiceWireCommand[name];
  const body = wire[name] as ServiceWireValue;
  const requiresRequest =
    name === 'nodeRequest' ||
    name === 'channelRequest' ||
    name === 'spotRequest' ||
    name === 'actorRequest' ||
    name === 'actorLookup' ||
    name === 'actorJoin' ||
    name === 'boundSessionBind' ||
    name === 'boundSessionClose' ||
    name === 'userSpotCreate' ||
    name === 'userSpotClose' ||
    name === 'actorCreate' ||
    name === 'relocationPrepare' ||
    (name === instanceOperationCommand &&
      body.operationKind === InstanceOperationKind.INSTANCE_OPERATION_KIND_REQUEST);
  if (request !== requiresRequest || command === ServiceWireCommand.reply) {
    throw new RouteMeshCategoryError(wire);
  }
  return { command, wire, payload, application: applicationCommands.has(command) };
}

export function encodeRouteMeshAdmission(
  command: number,
  descriptor: ServiceNodeDescriptor
): Buffer {
  const name = command === ServiceWireCommand.hello ? 'hello'
    : command === ServiceWireCommand.admit ? 'admit'
    : 'update';
  const extension = {
    runtimeState: stateByWire.indexOf(descriptor.state === 'retiring' ? 'draining' : descriptor.state),
    applicationVersion: descriptor.applicationVersion,
    spotTypes: { items: descriptor.spotTypes ?? [] },
    statefulCapabilities: {
      items: (descriptor.statefulCapabilities ?? []).map((entry) => ({
        objectKind: kindByWire.indexOf(entry.objectKind),
        type: entry.stableType,
        relocationPolicy: policyByWire.indexOf(entry.policy)
      }))
    } satisfies StatefulCapabilityVector,
    maintenanceWave: descriptor.maintenanceWave,
    protocolCapabilities: { items: descriptor.protocolCapabilities },
    objectRole: roleByWire.indexOf(descriptor.objectRole),
    placementWeight: descriptor.placementWeight,
    activeCapacityLimit: descriptor.activeCapacityLimit,
    pendingCapacityLimit: descriptor.pendingCapacityLimit,
    activeCapacityUsed: descriptor.activeCapacityUsed,
    pendingCapacityUsed: descriptor.pendingCapacityUsed
  };
  const admission = {
    case_1: {
      [routeMeshCase]: {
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
  };
  return encodeServiceRecord(
    name,
    name === 'hello' ? { wireMajor: CONSTANTS.wireMajor, admission } : { admission }
  );
}

export function routeMeshDescriptor(
  wire: ServiceWireValue,
  sourceRid: string
): ServiceNodeDescriptor {
  const name = wire.command as AdmissionCommand;
  const value = (wire[name] as {
    admission: { case_1?: { routeMesh: Admission } };
  }).admission.case_1?.[routeMeshCase];
  if (value === undefined) throw new ServiceWireProtocolError('Expected a RouteMesh admission.');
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
    state: stateByWire[extension.runtimeState!] as ServiceNodeState,
    applicationVersion: extension.applicationVersion as unknown as bigint,
    ...(extension.maintenanceWave == null ? {} : { maintenanceWave: extension.maintenanceWave }),
    protocolCapabilities: extension.protocolCapabilities!.items!,
    spotTypes: extension.spotTypes!.items ?? [],
    statefulCapabilities: (extension.statefulCapabilities!.items ?? []).map((entry) => ({
      objectKind: kindByWire[entry.objectKind!] as ServiceStatefulCapability['objectKind'],
      stableType: entry.type!,
      policy: policyByWire[entry.relocationPolicy!] as ServiceStatefulCapability['policy']
    })),
    objectRole: roleByWire[extension.objectRole!] as ServiceObjectRole,
    placementWeight: extension.placementWeight!,
    activeCapacityLimit: extension.activeCapacityLimit ?? 0,
    pendingCapacityLimit: extension.pendingCapacityLimit!,
    activeCapacityUsed: extension.activeCapacityUsed!,
    pendingCapacityUsed: extension.pendingCapacityUsed!
  };
}
