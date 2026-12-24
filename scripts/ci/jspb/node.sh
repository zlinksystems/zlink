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
files() { # label workers files...
  local label="$1" n="$2" dir="$RUNNER_TEMP/$1" t0=$SECONDS got=pass; shift 2; mkdir -p "$dir"
  printf '%s\n' "$@" | xargs -P "$n" -I{} bash -c 'o="$1/$(tr / _ <<< "$2")"; timeout -k 5 600 node --test-reporter=tap --test-reporter-destination=stdout "$2" > "$o" 2>&1; echo $? > "$o.rc"' _ "$dir" {}
  local failed; failed="$(grep -Lx 0 "$dir"/*.rc)"; [ -z "$failed" ] || { got=fail; bad=1; }
  echo "@@CELL $label want=pass got=$got $((SECONDS-t0))s files=$# | $(for k in tests pass fail cancelled skipped; do echo "$k $(grep -hE "^# $k [0-9]+$" "$dir"/* | awk '{s+=$3} END{print s+0}')"; done | tr '\n' ' ')"
  for f in $failed; do echo "@@FAILED ${f##*/} rc=$(cat "$f")"; grep -E -A26 '^ *not ok' "${f%.rc}" | grep -vE 'duration_ms|node:internal' | cut -c1-320 | head -60; done
}
mine="test/contract/spot-route-error-origin.test.js test/contract/channel-client.test.js test/contract/protobuf-in-json.test.js test/contract/builtin-protobuf-codec.test.js test/contract/actor-spot-failure-flow.test.js test/contract/request-physical-receiver.test.js"
pick() { grep -lE '[Jj]son|[Cc]odec|[Pp]rotobuf|[Ss]erializer|[Cc]onnector' test/contract/*.test.js packages/*/test/*.test.* | grep -vE '/(sample-|tictactoe-|node-sample-client-bundle)' | sort; }
alone() { sed -n '/aloneTestFiles = new Map/,/^\]/p' scripts/run_node_runtime_gate.js | grep -oE "'[a-z]+/[^']+\.(js|cjs)'" | tr -d "'" | sort; }
case "$part" in
related*)
  n="${part#related}"; pick > /tmp/all; alone > /tmp/alone
  comm -23 /tmp/all /tmp/alone | awk -v n="$((n-1))" 'NR%2==n' > /tmp/run; comm -12 /tmp/all /tmp/alone | awk -v n="$((n-1))" 'NR%2==n' > /tmp/last
  echo "@@FILES $(wc -l < /tmp/run) + alone $(wc -l < /tmp/last)"
  [ "$n" = 1 ] && { npm run typecheck > /tmp/tc 2>&1; echo "@@TYPECHECK rc=$?"; grep error /tmp/tc | head; npx eslint 'packages/*/src/**/*.ts' > /tmp/li 2>&1; echo "@@LINT rc=$?"; tail -20 /tmp/li
    git diff -- ../unity | gzip -9 | base64 | sed 's/^/@@BUNDLE /'; }
  files "related$n" 3 $(cat /tmp/run); files "related$n-alone" 1 $(cat /tmp/last) ;;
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
  revert judge $W 's/\n\s*rejectProtobufEncode\(policy\.protobufTypes\.ofValue\(source\)\);//'
  revert replacer $W 's/rejectProtobufEncode\(policy\.protobufTypes\.ofValue\(holder\[key\]\)\);/void policy;/'
  revert decode-framework $P 's/\n\s*rejectProtobufDecode\(frameworkProtobufMessageTypes\.ofDeclaredType\(type\)\);/\n    void rejectProtobufDecode;\n    void frameworkProtobufMessageTypes;/'
  revert decode-connector $C 's/rejectProtobufDecode\(protobufMessageTypes\.ofDeclaredType\(messageType\)\);/void rejectProtobufDecode; void protobufMessageTypes;/'
  revert validation $R 's/if \(codec !== zlinkStreamJsonCodec\) throw cause;/if (codec !== undefined) throw cause;/'
  revert spot-reply $S 's/encodeChannelReplyParts\(envelope\.header, response, this\.channelCodecs\(\)\)/encodeChannelReplyParts(envelope.header, response)/'
  revert multicast $M 's/\{ serializers: this\.options\.registration\.messageSerializers \},\n          this\.options\.dispatchErrors/undefined,\n          this.options.dispatchErrors/g'
  revert source-spot-codec $E 's/if \(!isJsonPayload\(payload, codecsForFrameworkPacket\(packetName, codecs\)\)\)/void isJsonPayload; void codecsForFrameworkPacket;\n  if (kind < 0)/'
  revert source-spot-json $E 's/body\.getString\(.utf8.\)/JSON.stringify(payload)/; s/encodeFrameworkPayloadMessage\(payload, undefined, packetName\)/encodeFrameworkPayloadMessage({}, undefined, packetName)/'
  cp -r /tmp/keep/. .; (cd ../../.. && git apply -R scripts/ci/jspb/node-src.patch) && rm -f packages/stream-wire/src/internal/protobuf-message-type.ts && tsc && cell fail before 3 $mine ;;
session)
  (cd ../../.. && git apply scripts/ci/jspb/session-reply.patch) && node node_modules/typescript/bin/tsc -b tsconfig.build.json || exit 1
  cell pass session-patched 3 $mine $(ls test/contract/stream-*.test.js test/contract/*session*.test.js | grep -v browser)
  (cd ../../.. && git apply -R --include='*/src/*' scripts/ci/jspb/session-reply.patch) && node node_modules/typescript/bin/tsc -b tsconfig.build.json
  cell fail session-revert 1 test/contract/protobuf-in-json.test.js
  (cd ../../.. && git status --short -- framework/languages/unity | sed 's/^/@@WEBGL /'; echo "@@WEBGL end") ;;
esac
echo "@@DONE bad=$bad"; exit "$bad"
