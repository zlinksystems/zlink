# SPDX-License-Identifier: MPL-2.0
FROM ubuntu:24.04
RUN apt-get update \
    && apt-get install -y --no-install-recommends iproute2 ethtool openssl python3 libstdc++6 libnuma1 \
    && rm -rf /var/lib/apt/lists/*
