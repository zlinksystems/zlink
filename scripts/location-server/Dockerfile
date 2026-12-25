# SPDX-License-Identifier: MPL-2.0
FROM scratch
COPY --chown=65532:65532 --chmod=0700 data/ /data/
COPY --chmod=0755 zlink-location /zlink-location
# No --chmod: recent BuildKit versions give that mode to the new parent folders too. image.sh sets it.
COPY location.json /etc/zlink-location/location.json
COPY LICENSE THIRD-PARTY-NOTICES.txt /licenses/
USER 65532:65532
EXPOSE 2379
# To change a setting, mount another file here: the server and the health check read the same one.
HEALTHCHECK --interval=5s --timeout=6s --start-period=60s --start-interval=1s \
  CMD ["/zlink-location", "check", "--config", "/etc/zlink-location/location.json"]
ENTRYPOINT ["/zlink-location"]
CMD ["--config", "/etc/zlink-location/location.json"]
