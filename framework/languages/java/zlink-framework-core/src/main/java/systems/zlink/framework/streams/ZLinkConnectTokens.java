package systems.zlink.framework.streams;

import java.util.Optional;

public interface ZLinkConnectTokens {
    Optional<ZLinkConnectTokenClaims> tryVerify(byte[] token, long clientId);
}
