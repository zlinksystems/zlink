# SPDX-License-Identifier: MPL-2.0
FROM scratch
COPY --chmod=0755 zlink-location /zlink-location
COPY LICENSE THIRD-PARTY-NOTICES.txt /licenses/
USER 65532:65532
EXPOSE 2379
ENTRYPOINT ["/zlink-location"]
