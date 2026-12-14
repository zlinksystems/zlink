package systems.zlink.framework.spots;

import systems.zlink.framework.channels.ZLinkSendCall;

import java.util.Map;

public interface ZLinkSpotSendCall extends ZLinkSendCall {
    /** Selects Instance Spot routing on this call and returns the same call. */
    ZLinkSpotSendCall instanceSpot();

    /** Selects Instance Spot routing on this call and returns the same call. */
    ZLinkSpotSendCall instanceSpot(String stableType);

    /** Selects the mesh on this call and returns the same call. */
    ZLinkSpotSendCall inMesh(String meshName);

    /** Adds or replaces a metadata entry on this call and returns the same call. */
    @Override
    ZLinkSpotSendCall metadata(String key, String value);

    /** Merges metadata into this call and returns the same call. */
    @Override
    ZLinkSpotSendCall metadata(Map<String, String> metadata);
}
