#!/usr/bin/env bash
# node.sh <part> after `npm run build`, in framework/languages/node.
set +e -uo pipefail
part="$1"; bad=0; J=../../../scripts/ci/jspb
cell() { # want label concurrency files...
  local want="$1" label="$2" n="$3" rc=0 got=pass log="$RUNNER_TEMP/$2.log" t0=$SECONDS; shift 3
  timeout -k 5 1500 node --test --test-force-exit --test-concurrency="$n" --test-timeout=600000 --test-reporter=tap "$@" > "$log" 2>&1 || rc=$?
  [ "$rc" = 0 ] || got=fail
  echo "@@CELL $label want=$want got=$got rc=$rc $((SECONDS-t0))s | $(grep -E '^# (tests|pass|fail|cancelled|skipped) ' "$log" | tr '\n' ' ')"
  [ "$want" = "$got" ] || { bad=1; echo "@@UNEXPECTED $label"; }
  [ "$rc" = 0 ] || { grep -nE '^ *not ok' "$log" | cut -c1-220 | head -60; grep -E -A28 '^ *not ok' "$log" | grep -vE 'duration_ms|node:internal' | cut -c1-320 | head -260; }
}
mine="test/contract/protobuf-in-json.test.js test/contract/builtin-protobuf-codec.test.js test/contract/actor-spot-failure-flow.test.js"
pick() { grep -lE '[Jj]son|[Cc]odec|[Pp]rotobuf|[Ss]erializer|[Cc]onnector' test/contract/*.test.js packages/*/test/*.test.* | grep -vE '/(sample-|tictactoe-|node-sample-client-bundle)' | sort; }
alone() { sed -n '/aloneTestFiles = new Map/,/^\]/p' scripts/run_node_runtime_gate.js | grep -oE "'[a-z]+/[^']+\.(js|cjs)'" | tr -d "'" | sort; }
case "$part" in
related*)
  n="${part#related}"; pick > /tmp/all; alone > /tmp/alone
  comm -23 /tmp/all /tmp/alone | awk -v n="$((n-1))" 'NR%2==n' > /tmp/run; comm -12 /tmp/all /tmp/alone | awk -v n="$((n-1))" 'NR%2==n' > /tmp/last
  echo "@@FILES $(wc -l < /tmp/run) + alone $(wc -l < /tmp/last)"
  [ "$n" = 1 ] && { npm run typecheck > /tmp/tc 2>&1; echo "@@TYPECHECK rc=$?"; grep error /tmp/tc | head; npx eslint 'packages/*/src/**/*.ts' > /tmp/li 2>&1; echo "@@LINT rc=$?"; tail -20 /tmp/li
    git diff -- ../unity | gzip -9 | base64 | sed 's/^/@@BUNDLE /'; }
  cell pass "related$n" 3 $(cat /tmp/run); cell pass "related$n-alone" 1 $(cat /tmp/last) ;;
checks)
  cell pass mine 3 $mine
  cp $J/framework-json-v1-before.ts.txt packages/stream-wire/src/internal/framework-json-v1-before.ts
  tsc() { node node_modules/typescript/bin/tsc -b tsconfig.build.json || { echo "@@BUILD FAILED"; return 1; }; }
  tsc && node $J/bench.js; node $J/codecs.js
  rm packages/stream-wire/src/internal/framework-json-v1-before.ts
  W=packages/stream-wire/src/internal/framework-json-v1.ts; P=packages/framework/src/runtime/messaging/payload-codec.ts; C=packages/stream-connector/src/Contracts/ZlinkStreamJsonCodec.ts; R=packages/stream-connector/src/Runtime/ZlinkStreamConnector.ts
  S=packages/framework/src/runtime/spots/spot-route-packet-dispatch.ts; M=packages/framework/src/runtime/spots/spot-node-runtime-manager.ts; E=packages/framework/src/runtime/channels/spot-direct-envelope.ts
  mkdir /tmp/keep; cp --parents $W $P $C $R $S $M $E /tmp/keep
  revert() { # label file perl-expression
    cp -r /tmp/keep/. .; perl -0pi -e "$3" "$2"; cmp -s "$2" "/tmp/keep/$2" && { echo "@@UNEXPECTED $1 changed nothing"; bad=1; }
    tsc && cell fail "revert-$1" 3 $mine; }
  revert judge $W 's/\n\s*rejectProtobufMessageType\(policy\.protobufTypes\.ofValue\(source\)\);//'
  revert replacer $W 's/rejectProtobufMessageType\(policy\.protobufTypes\.ofValue\(holder\[key\]\)\);//'
  revert decode-framework $P 's/\n\s*rejectProtobufMessageType\(frameworkProtobufMessageTypes\.ofDeclaredType\(type\)\);/\n    void rejectProtobufMessageType;/'
  revert decode-connector $C 's/rejectProtobufMessageType\(protobufMessageTypes\.ofDeclaredType\(messageType\)\);/void rejectProtobufMessageType; void protobufMessageTypes;/'
  revert validation $R 's/if \(codec !== zlinkStreamJsonCodec\) throw cause;/if (codec !== undefined) throw cause;/'
  revert spot-reply $S 's/encodeChannelReplyParts\(envelope\.header, response, this\.channelCodecs\(\)\)/encodeChannelReplyParts(envelope.header, response)/'
  revert multicast $M 's/\{ serializers: this\.options\.registration\.messageSerializers \},\n          this\.options\.dispatchErrors/undefined,\n          this.options.dispatchErrors/g'
  revert source-spot-codec $E 's/if \(!isJsonPayload\(payload, codecsForFrameworkPacket\(packetName, codecs\)\)\)/void isJsonPayload; void codecsForFrameworkPacket;\n  if (kind < 0)/'
  revert source-spot-json $E 's/body\.getString\(.utf8.\)/JSON.stringify(payload)/; s/encodeFrameworkPayloadMessage\(payload, undefined, packetName\)/encodeFrameworkPayloadMessage({}, undefined, packetName)/'
  cp -r /tmp/keep/. .; (cd ../../.. && git apply -R scripts/ci/jspb/node-src.patch) && rm -f packages/stream-wire/src/internal/protobuf-message-type.ts && tsc && cell fail before 3 $mine ;;
esac
echo "@@DONE bad=$bad"; exit "$bad"
