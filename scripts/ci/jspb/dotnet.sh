#!/usr/bin/env bash
# dotnet.sh <part>; C and F name the configuration and the framework.
set +e -uo pipefail
part="$1"; bad=0; D=framework/languages/dotnet; J=scripts/ci/jspb
restore() { dotnet restore "$1" -v q || exit 1; }
build() { dotnet build "$1" -c "$C" -f "$F" --no-restore -v q -clp:ErrorsOnly || { echo "@@BUILD FAILED $1"; return 1; }; }
summary() { grep -E '(Passed|Failed)!' "$1" | tr -s ' '; }
cell() { # want label project filter
  local want="$1" label="$2" project="$3" filter="$4" rc=0 got=pass log="$RUNNER_TEMP/$2.log" t0=$SECONDS
  timeout -k 30 25m dotnet test "$project" -c "$C" -f "$F" --no-build ${filter:+--filter "$filter"} --blame-hang --blame-hang-timeout 5m -- RunConfiguration.TreatNoTestsAsError=true > "$log" 2>&1 || rc=$?
  [ "$rc" = 0 ] || got=fail
  echo "@@CELL $label want=$want got=$got rc=$rc $((SECONDS-t0))s | $(summary "$log")"
  [ "$want" = "$got" ] || { bad=1; echo "@@UNEXPECTED $label"; }
  [ "$rc" = 0 ] || { grep -E '^  Failed ' "$log" | sort | uniq -c | head -60
    grep -E -A14 'Error Message:' "$log" | grep -vE '^ *at (System|Xunit)\.|^--- End' | sed "s#$GITHUB_WORKSPACE/##" | cut -c1-420 | head -260; }
}
unit="$FRAMEWORK_UNIT_TESTS"; con="$STREAM_CONNECTOR_TESTS"
mine='FullyQualifiedName~ProtobufInJson|FullyQualifiedName~protobuf_message_inside_json|FullyQualifiedName~MessageFlowFailureTests'
conmine='FullyQualifiedName~RefuseAProtobufMessageInJson'
case "$part" in
related*)
  n="${part#related}"
  if [ "$n" = 1 ]; then for p in "$con" "$FRAMEWORK_CONTRACT_TESTS" "$HTTP_CLIENT_TESTS"; do restore "$p"; build "$p" || exit 1; cell pass "$(basename "$p" .csproj)" "$p" ''; done; fi
  if [ "$n" != 1 ]; then
    restore "$unit"; build "$unit" || exit 1
    filter="$(cd $D/tests/Zlink.Framework.UnitTests && grep -rlE 'Json|Codec|Protobuf|Serializer|Connector' --include=*.cs . | xargs grep -hoE '^(public|internal)[a-z ]* class [A-Za-z0-9_]+(Tests|Test)\b' | awk '{print $NF}' | sort -u | awk -v n="$((n-2))" 'NR%3==n' | sed 's/^/FullyQualifiedName~./;s/$/./' | paste -sd'|')"
    echo "@@CLASSES $(tr '|' '\n' <<< "$filter" | wc -l)"
    cell pass "unit-related-$n" "$unit" "($filter)&native!=true"
  fi ;;
api)
  restore "$unit"; build "$unit" || exit 1
  cell pass public-api "$unit" 'FullyQualifiedName~PublicContractSnapshotTests' ;;
checks)
  restore "$unit"; restore "$con"; restore "$HTTP_CLIENT_TESTS"
  cp $J/OptionsBefore.cs.txt $D/src/Zlink.Framework/Runtime/Messaging/ZLinkJsonSerializerOptionsBefore.cs
  cp $J/Probe.cs.txt $D/tests/Zlink.Framework.UnitTests/Runtime/JspbProbe.cs
  sed -i 's#^\( *\)<Compile Include="Runtime/ProtobufInJsonTests.cs"/>#&<Compile Include="Runtime/JspbProbe.cs"/>#' $D/tests/Zlink.Framework.UnitTests/Zlink.Framework.UnitTests.csproj
  cp $J/HttpProbe.cs.txt $D/tests/Zlink.HttpClient.UnitTests/JspbHttpProbe.cs
  build "$unit" || exit 1; build "$con" || exit 1; build "$HTTP_CLIENT_TESTS"
  cell pass mine "$unit" "$mine"; cell pass connector-mine "$con" "$conmine"
  export JSPB_OUT="$RUNNER_TEMP/probe.txt" DOTNET_TieredCompilation=0
  cell pass cost "$unit" 'FullyQualifiedName~JspbProbe'; cat "$JSPB_OUT"; rm -f "$JSPB_OUT"
  cell pass http "$HTTP_CLIENT_TESTS" 'FullyQualifiedName~JspbHttpProbe'; cat "$JSPB_OUT"
  unset DOTNET_TieredCompilation
  O=$D/src/Shared/ZLinkJsonSerializerOptions.cs; X=$D/src/Systems.Zlink.Stream.Connector/Contracts/ZlinkStreamTypedConnectorExtensions.cs
  rm -f $D/tests/Zlink.HttpClient.UnitTests/JspbHttpProbe.cs
  cp "$O" /tmp/O; cp "$X" /tmp/X
  revert() { # label file perl-expression
    cp /tmp/O "$O"; cp /tmp/X "$X"; perl -0pi -e "$3" "$2"; git diff --quiet --no-index /tmp/"$4" "$2" && { echo "@@UNEXPECTED $1 changed nothing"; bad=1; }
    build "$unit" && build "$con" && { cell $5 "$1-unit" "$unit" "$mine"; cell $6 "$1-connector" "$con" "$conmine"; }; }
  revert judge "$O" 's/\n\s*\|\| IsProtobufMessage\(type\);/;/' O fail fail
  revert abstract "$O" 's/if \(typeInfo\.Type\.IsAbstract\)/if (false)/' O fail pass
  revert object-field "$O" 's/if \(customConverter is null && property\.PropertyType == typeof\(object\)\)/if (false)/' O fail pass
  revert validation "$X" 's/failure is JsonException or NotSupportedException/false/' X pass fail
  cp /tmp/O "$O"; cp /tmp/X "$X"; git apply -R $J/dotnet-src.patch && build "$unit" && build "$con" && { cell fail before-unit "$unit" "$mine"; cell fail before-connector "$con" "$conmine"; } ;;
esac
echo "@@DONE bad=$bad"; exit "$bad"
