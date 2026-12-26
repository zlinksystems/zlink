package systems.zlink.framework.runtime.mesh;

import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;

import java.util.Collection;
import java.util.List;
import java.util.Set;

/**
 * Single owner for selecting the object-role RouteMesh for User Spot, Actor, and missing Instance
 * Spot creation (06-spot-address-messaging §3.1, 04-actor-model §6.3, 07-framework-error-model §2).
 */
public final class ZLinkObjectMeshSelection {
    private ZLinkObjectMeshSelection() {}

    public static String resolve(
            String requested,
            Collection<MeshNodeRegistration> meshNodes,
            Set<String> availableMeshes) {
        List<String> objectMeshes =
                meshNodes.stream()
                        .filter(MeshNodeRegistration::objectRoleEnabled)
                        .map(MeshNodeRegistration::meshName)
                        .distinct()
                        .toList();
        if (requested != null) {
            if (!objectMeshes.contains(requested) || !availableMeshes.contains(requested)) {
                throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.NOT_FOUND,
                        "Object Mesh was not found: " + requested);
            }
            return requested;
        }
        if (objectMeshes.isEmpty()) {
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.NOT_CONFIGURED, "Object client Mesh is not configured");
        }
        if (objectMeshes.size() > 1) {
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.INVALID_OPERATION,
                    "Mesh selection is required when multiple object Meshes are configured");
        }
        String selected = objectMeshes.getFirst();
        if (!availableMeshes.contains(selected)) {
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.NOT_FOUND, "Object Mesh was not found: " + selected);
        }
        return selected;
    }
}
