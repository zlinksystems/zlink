# SPDX-License-Identifier: MPL-2.0
FROM scratch
COPY --chown=65532:65532 --chmod=0700 data/ /data/
COPY --chmod=0755 zlink-location /zlink-location
COPY LICENSE THIRD-PARTY-NOTICES.txt /licenses/
USER 65532:65532
EXPOSE 2379
ENTRYPOINT ["/zlink-location"]
