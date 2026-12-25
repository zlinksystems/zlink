# Two rules that only m6b and m6c check
. $D/lib.sh
S=packages/framework/src/runtime/host/stateful-authority-route-runtime.ts; cp $S $O/src
try() { cmp -s $S $O/src && echo "NOT CHANGED"; echo "REVERT $1"; for g in m6b m6c; do npm run verify:$g-runtime > $O/$g 2>&1; echo "$g rc=$? $(count $O/$g)"; grep -E "error TS" $O/$g | head -5; failures $O/$g; done; cp $O/src $S; }
sed -i 's/if (this\.isEndedInstanceReservation(snapshot)) {/if (this.isEndedInstanceReservation(snapshot) \&\& this.options.pageSize < 0) {/' $S; try "22 끝난 node의 예약을 시작할 때 풂"
sed -i 's/^      if (!($/      if (this.options.pageSize > 0 || !(/' $S; try "23 읽을 수 없는 Actor 기록은 알리고 시작을 잇는다"
