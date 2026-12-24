#!/usr/bin/env bash
set -uo pipefail
U=framework/languages/dotnet/tests/Zlink.Framework.UnitTests/Zlink.Framework.UnitTests.csproj
FILE='FullyQualifiedName~SpotIdleCloseBoundaryTests|FullyQualifiedName~SpotCloseConformanceTests'
build() { # cfg fw
  ZLinkFrameworkTargetFrameworks='net8.0;net10.0' dotnet restore $U -m:4 -v q > $RUNNER_TEMP/restore.log 2>&1 || { tail -5 $RUNNER_TEMP/restore.log; return 1; }
  ZLinkFrameworkTargetFrameworks=$2 dotnet build $U -c $1 -f $2 --no-restore -m:4 -v q -clp:ErrorsOnly
}
t() { # name cfg fw filter hang
  local log=$RUNNER_TEMP/$1.log rc=0
  dotnet test $U -c $2 -f $3 --no-build --filter "$4" --logger "console;verbosity=normal" --blame-hang --blame-hang-timeout ${5:-8m} --blame-hang-dump-type none -- RunConfiguration.TreatNoTestsAsError=true > $log 2>&1 || rc=$?
  echo "@@CELL $1 rc=$rc $(grep -E '^ *(Total tests|Passed|Failed|Skipped|Total time):' $log | tr -s ' ' | tr '\n' ' ')"
  [ $rc = 0 ] || { grep -E '^ *Failed ' $log | sort -u | cut -c1-260 | head -60; grep -E -A12 'Error Message:' $log | grep -vE '^ *at (System|Xunit)\.' | cut -c1-420 | head -${6:-160}; tail -5 $log | cut -c1-300; }
  return $rc
}
NOLOAD='FullyQualifiedName~SpotIdleCloseBoundaryTests|FullyQualifiedName~SpotCloseConformanceTests|FullyQualifiedName~closes_under_the_pump'
RELATED='(FullyQualifiedName~Spot|FullyQualifiedName~Instance|FullyQualifiedName~Close|FullyQualifiedName~Idle|FullyQualifiedName~Relocation|FullyQualifiedName~Shutdown|FullyQualifiedName~Drain|FullyQualifiedName~Pump|FullyQualifiedName~StatefulServiceRuntime|FullyQualifiedName~MeshReceive|FullyQualifiedName~MeshApplicationWorker)&native!=true'
NEW='FullyQualifiedName~SpotCloseConformanceTests.Expired_activation|FullyQualifiedName~SpotCloseConformanceTests.Failed_activation|FullyQualifiedName~Release_that_ends|FullyQualifiedName~under_the_pump|FullyQualifiedName~Messages_before_the_release|FullyQualifiedName~handed_over|FullyQualifiedName~Incarnation_that_ended|FullyQualifiedName~Requests_around_concurrent'

S=framework/languages/dotnet/src/Zlink.Framework/Runtime
rev() {
  python3 - "$1" "$S" <<'P'
import json,sys,io,base64
f,a,c=json.loads(base64.b64decode(""))[sys.argv[1]]; p=sys.argv[2]+'/'+f
s=io.open(p,encoding='utf-8',newline='').read().replace('\r\n','\n'); assert s.count(a)==1; io.open(p,'w',encoding='utf-8',newline='').write(s.replace(a,c))
P
}
name=$1; cfg=$2; fw=$3; all=0
case $name in
  first*)
    if [ $cfg = Release ]; then bash scripts/format/format.sh --check dotnet > $RUNNER_TEMP/f.log 2>&1; echo "@@CELL format rc=$?"; tail -8 $RUNNER_TEMP/f.log
    else python3 scripts/ci/check-dotnet-test-private-access.py; echo "@@CELL private rc=$?"; fi
    build $cfg $fw || exit 1; t $name $cfg $fw "$NOLOAD" 8m 200 || all=1 ;;
  rv-*) rev ${name#rv-} || exit 1; git diff --stat -- $S; build $cfg $fw || exit 1; t $name $cfg $fw "$NOLOAD" 8m 60 || all=1 ;;
  before)
    echo '' | base64 -d > $RUNNER_TEMP/src.patch; git apply -R $RUNNER_TEMP/src.patch || exit 1
    python3 - $S/Spots/ZLinkSpotNodeCatalog.cs <<'P'
import sys,io
p=sys.argv[1]; s=io.open(p,encoding='utf-8',newline='').read()
a='    internal Action? CloseTransactionJoined { get; set; }'; assert s.count(a)==1
s=s.replace(a,a+'\n    internal Action? CloseFollowed { get; set; }\n    internal object? FindUnreleasedClose(string spotId) => IsClosing(spotId) ? this : null;')
io.open(p,'w',encoding='utf-8',newline='').write(s)
P
    build $cfg $fw || exit 1
    t before $cfg $fw 'FullyQualifiedName~SpotCloseConformanceTests.Messages_|FullyQualifiedName~SpotCloseConformanceTests.Message_|FullyQualifiedName~SpotCloseConformanceTests.Send_after|FullyQualifiedName~SpotCloseConformanceTests.A_busy' 8m 100 || all=1 ;;
  repeat*) build $cfg $fw || exit 1; for i in $(seq 1 $4); do t $name-$i $cfg $fw "$NOLOAD" 8m 60 || all=1; done ;;
  mac-new*) build $cfg $fw || exit 1; for i in $(seq 1 $4); do t $name-$i $cfg $fw "$NEW" 8m 60 || all=1; done ;;
  related*)
    if [ $cfg = Release ]; then
      l=framework/languages/dotnet/tests/Zlink.Framework.UnitTests/Runtime/SpotCloseConformanceTests.IdleEviction.Load.cs; mv $l $RUNNER_TEMP/Load.keep
      bash scripts/format/format.sh --check dotnet > $RUNNER_TEMP/f.log 2>&1; echo "@@CELL format rc=$?"; tail -60 $RUNNER_TEMP/f.log; mv $RUNNER_TEMP/Load.keep $l
    fi
    build $cfg $fw || exit 1; t $name $cfg $fw "$RELATED" 8m 200 || all=1 ;;
  load*)
    build $cfg $fw || exit 1
    case $name in *idle*) k=Load_of;; *) k=Explicit_load;; esac
    DIDL_ROUNDS=$4 t $name-$k $cfg $fw "FullyQualifiedName~SpotCloseConformanceTests.$k" 3m 120 || all=1
      grep -E '^ *@@LOAD' $RUNNER_TEMP/$name-$k.log | sort | uniq -c | cut -c1-260; grep -E '@@(ERR|FLOW)' $RUNNER_TEMP/$name-$k.log | sort -u | cut -c1-2600 | head -120 ;;
esac
exit $all
