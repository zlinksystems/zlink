import {
  ZLinkFrameworkInternalErrorKind,
  createInternalFrameworkException
} from '../framework-errors-internal';

export function hasObjectClientCapability(role: 'none' | 'client' | 'server' | undefined): boolean {
  return role === 'client' || role === 'server';
}

/**
 * Single owner for selecting the object-role RouteMesh for User Spot, Actor, and missing Instance
 * Spot creation (06-spot-address-messaging §3.1, 04-actor-model §6.3, 07-framework-error-model §2).
 */
export function selectObjectMesh(
  requestedMeshName: string | undefined,
  objectMeshes: readonly string[]
): string {
  if (requestedMeshName !== undefined) {
    if (!objectMeshes.includes(requestedMeshName)) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.MeshNotFound,
        `Object RouteMesh '${requestedMeshName}' was not found.`
      );
    }
    return requestedMeshName;
  }
  if (objectMeshes.length === 0) {
    throw createInternalFrameworkException(
      ZLinkFrameworkInternalErrorKind.ObjectClientNotConfigured,
      'No object-role RouteMesh is configured.'
    );
  }
  if (objectMeshes.length > 1) {
    throw createInternalFrameworkException(
      ZLinkFrameworkInternalErrorKind.MeshSelectionRequired,
      'Multiple object-role RouteMeshes are configured; call inMesh(...).'
    );
  }
  return objectMeshes[0]!;
}
