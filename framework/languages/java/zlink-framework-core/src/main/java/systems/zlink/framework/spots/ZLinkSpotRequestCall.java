package systems.zlink.framework.spots;

import systems.zlink.framework.channels.ZLinkRequestCall;

import java.time.Duration;
import java.util.Map;

public interface ZLinkSpotRequestCall extends ZLinkRequestCall {
    /** Selects Instance Spot routing on this call and returns the same call. */
    ZLinkSpotRequestCall instanceSpot();

    /** Selects Instance Spot routing on this call and returns the same call. */
    ZLinkSpotRequestCall instanceSpot(String stableType);

    /** Selects the mesh on this call and returns the same call. */
    ZLinkSpotRequestCall inMesh(String meshName);

    /** Adds or replaces a metadata entry on this call and returns the same call. */
    @Override
    ZLinkSpotRequestCall metadata(String key, String value);

    /** Merges metadata into this call and returns the same call. */
    @Override
    ZLinkSpotRequestCall metadata(Map<String, String> metadata);

    /** Sets the timeout on this call and returns the same call. */
    @Override
    ZLinkSpotRequestCall timeout(Duration timeout);
}
