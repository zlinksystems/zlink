import type { RoutingId } from '../../contracts/Common';
import type { ZLinkMeshNodeDescriptor } from '../../contracts/Locations/Rows';
import type { ZLinkLocationOwnerToken } from './internal-location-contracts';
import { encodeRoutingIdStorageHex } from '../routing-id';

interface PlacementNode {
  readonly nodeRid: RoutingId;
  readonly nodeGeneration: bigint;
}

interface PlacementRecord extends PlacementNode {
  readonly descriptorRevision: bigint;
  readonly owner: ZLinkLocationOwnerToken;
}

/** The targets that one create operation no longer selects (MeshNode §5.2). */
export class ZLinkPlacementExclusions {
  private readonly nodes = new Set<string>();
  private readonly records = new Set<string>();
  private refreshUsed = false;

  /** MeshNode §5.2: at most one discovery refresh per creation attempt. */
  consumeRefresh(): boolean {
    if (this.refreshUsed) return false;
    this.refreshUsed = true;
    return true;
  }

  /** Excludes every record of the target's node lifecycle. */
  excludeNode(target: PlacementNode): void {
    this.nodes.add(nodeKey(target.nodeRid, target.nodeGeneration));
  }

  /**
   * Excludes only the record that the Store found ineligible. An owner lease can change
   * without a new descriptor revision, so both identify the record.
   */
  excludeRecord(target: PlacementRecord): void {
    this.records.add(
      recordKey(
        nodeKey(target.nodeRid, target.nodeGeneration),
        target.descriptorRevision,
        target.owner
      )
    );
  }

  contains(candidate: ZLinkMeshNodeDescriptor): boolean {
    if (this.nodes.size === 0 && this.records.size === 0) return false;
    const node = nodeKey(candidate.rid, candidate.lifecycleGeneration);
    return (
      this.nodes.has(node) ||
      this.records.has(recordKey(node, candidate.descriptorRevision, candidate))
    );
  }

  clear(): void {
    this.nodes.clear();
    this.records.clear();
  }
}

function nodeKey(rid: RoutingId, generation: bigint): string {
  return `${encodeRoutingIdStorageHex(rid)}:${generation}`;
}

function recordKey(node: string, revision: bigint, owner: ZLinkLocationOwnerToken): string {
  return `${node}:${revision}:${owner.leaseGeneration}:${owner.ownerId}`;
}
