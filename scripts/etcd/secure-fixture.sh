#!/usr/bin/env bash
# Sourced by live-tests.sh. Keep all credentials local to this invocation.
start_secure_etcd() {
  local dir=$1 image=$2
  mkdir -m 700 "$dir"
  (
    cd "$dir"
    for ca in ca wrong; do
      openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj "/CN=$ca" \
        -keyout "$ca.key" -out "$ca.pem" 2>/dev/null
    done
    # No client CN. A certificate authenticates the TLS peer only, not an etcd user.
    for peer in server client; do
      openssl req -newkey rsa:2048 -nodes -subj "/O=fixture" \
        -keyout "$peer.key" -out "$peer.csr" 2>/dev/null
      echo "extendedKeyUsage=${peer}Auth" > ext
      if [[ $peer == server ]]; then echo 'subjectAltName=DNS:localhost' >> ext; fi
      openssl x509 -req -in "$peer.csr" -CA ca.pem -CAkey ca.key -CAcreateserial \
        -days 1 -extfile ext -out "$peer.pem" 2>/dev/null
    done
    rm ca.key wrong.key
  )
  secure_container=$(docker create -p 127.0.0.1::2379 -v "$dir:/tls:ro" "$image" etcd \
    --data-dir=/tmp/etcd-data --listen-client-urls=https://0.0.0.0:2379 \
    --advertise-client-urls=https://localhost:2379 --client-cert-auth \
    --trusted-ca-file=/tls/ca.pem --cert-file=/tls/server.pem --key-file=/tls/server.key)
  docker start "$secure_container" >/dev/null
  local ctl=(docker exec -i "$secure_container" etcdctl --endpoints=https://localhost:2379
    --cacert=/tls/ca.pem --cert=/tls/client.pem --key=/tls/client.key)
  for _ in $(seq 1 60); do
    "${ctl[@]}" --dial-timeout=1s --command-timeout=1s endpoint health >/dev/null 2>&1 && break
    sleep 0.5
  done
  "${ctl[@]}" endpoint health
  ZLINK_ETCD_CLIENT_PASSWORD=$(openssl rand -hex 24)
  export ZLINK_ETCD_CLIENT_PASSWORD ZLINK_ETCD_CLIENT_USER=root
  printf '%s\n' "$ZLINK_ETCD_CLIENT_PASSWORD" | "${ctl[@]}" user add root --interactive=false
  "${ctl[@]}" user grant-role root root
  "${ctl[@]}" auth enable
  local port
  port=$(docker port "$secure_container" 2379/tcp | head -1 | cut -d: -f2)
  export ZLINK_ETCD_CLIENT_ENDPOINT="https://localhost:$port"
  export ZLINK_ETCD_CLIENT_CA="$dir/ca.pem" ZLINK_ETCD_CLIENT_CERT="$dir/client.pem"
  export ZLINK_ETCD_CLIENT_KEY="$dir/client.key" ZLINK_ETCD_WRONG_CA="$dir/wrong.pem"
  export ZLINK_ETCD_SECURITY_CONFIG="$dir/connection.json"
  node <<'JS'
const fs = require('node:fs');
const env = process.env;
const pem = name => fs.readFileSync(env['ZLINK_ETCD_CLIENT_' + name], 'utf8');
fs.writeFileSync(env.ZLINK_ETCD_SECURITY_CONFIG, JSON.stringify({
  endpoints: [env.ZLINK_ETCD_CLIENT_ENDPOINT], namespace: 'node-live',
  credentials: { user: env.ZLINK_ETCD_CLIENT_USER, password: env.ZLINK_ETCD_CLIENT_PASSWORD },
  tls: { trustedCaPem: pem('CA'), clientIdentity: { certificatePem: pem('CERT'), keyPem: pem('KEY') } }
}), { mode: 0o600 });
JS
}
