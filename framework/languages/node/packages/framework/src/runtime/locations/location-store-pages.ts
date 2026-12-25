import type { ZLinkMeshNodeDescriptor } from '../../contracts/Locations/Models';
import type { ZLinkMeshNodeLocationStore } from './internal-store-contracts';

export async function listAllMeshNodeDescriptors(
  store: ZLinkMeshNodeLocationStore,
  meshName: string,
  signal?: AbortSignal,
  pageSize?: number
): Promise<readonly ZLinkMeshNodeDescriptor[]> {
  const rows: ZLinkMeshNodeDescriptor[] = [];
  let continuationToken: string | undefined;
  do {
    signal?.throwIfAborted();
    const result = await store.listMeshNodes(meshName, { pageSize, continuationToken }, signal);
    signal?.throwIfAborted();
    rows.push(...result.items);
    continuationToken = result.continuationToken;
  } while (continuationToken !== undefined);
  return rows;
}

/** Reads every MeshNode descriptor in the namespace (prefix `mesh-node\0`). */
export async function listAllNamespaceMeshNodeDescriptors(
  store: Pick<ZLinkMeshNodeLocationStore, 'listMeshNodes'> & {
    listAllMeshNodes?(
      page?: { readonly pageSize?: number; readonly continuationToken?: string },
      signal?: AbortSignal
    ): Promise<{
      readonly items: readonly ZLinkMeshNodeDescriptor[];
      readonly continuationToken?: string;
    }>;
  },
  signal?: AbortSignal,
  pageSize?: number
): Promise<readonly ZLinkMeshNodeDescriptor[] | undefined> {
  if (store.listAllMeshNodes === undefined) return undefined;
  const rows: ZLinkMeshNodeDescriptor[] = [];
  let continuationToken: string | undefined;
  do {
    signal?.throwIfAborted();
    const result = await store.listAllMeshNodes({ pageSize, continuationToken }, signal);
    signal?.throwIfAborted();
    rows.push(...result.items);
    continuationToken = result.continuationToken;
  } while (continuationToken !== undefined);
  return rows;
}
