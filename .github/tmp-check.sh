echo @@BEGIN
M=zlink-framework-core/src/main/java/systems/zlink/framework/runtime/binding/ZLinkJavaRawMeshNode.java
G="./gradlew --no-daemon --max-workers=4 -Pzlink.includeSamples=false :zlink-framework-core:test"
run() { n=$1; shift; rm -rf zlink-framework-core/build/test-results/test; $G "$@" > out.txt 2>&1; echo "== $n rc=$?"; grep -m5 "error:" out.txt; grep -E ' FAILED' out.txt | head -8; grep -E 'tests completed' out.txt
python3 - <<'P'
import glob,re
t=f=0
for x in glob.glob('zlink-framework-core/build/test-results/test/*.xml'):
    h=open(x).read(3000); t+=int(re.search(r'tests="(\d+)"',h)[1]); f+=int(re.search(r'failures="(\d+)"',h)[1])
print('tests',t,'failures',f)
P
}
bash ../../../scripts/format/format.sh java > fmt.txt 2>&1; echo "format rc=$?"; git diff -- . | head -80
cp $M m.bak
run repeat1 --rerun --tests '*RawMeshNodeReconnectionTest' --tests '*PeerLifecycleNotificationTest' --tests '*RawMeshNodeHelloRetryTest' --tests '*RawMeshNodeMetricsTest'; grep -h -A8 '<failure' zlink-framework-core/build/test-results/test/*.xml | cut -c1-200 | head -30
mut() { n=$1; shift; python3 - "$M" "$n" <<'P'
import sys
p,n=sys.argv[1:]; s=open(p).read()
a,b={'early-hello':('                    exchange.admitIgnored = false;\n                    return try','                    exchange.helloSubmitted = true;\n                    return try'),
 'no-repeat':('if (!exchange.admitIgnored) return','if (true) return'),
 'no-count':('if (connectionAttemptsReadAt >= removal) return null;',''),
 'no-filter':('if (connectionAttemptsReadAt >= removal) return null;','if (true) return null;')}[n]
assert s.count(a)==1,n; open(p,'w').write(s.replace(a,b))
P
run "mutant $n" "$@"; cp m.bak $M; }
for i in 1 2 3; do run again$i --rerun --tests '*RawMeshNodeReconnectionTest'; done
mut early-hello --tests '*RawMeshNodeReconnectionTest'
mut no-repeat --tests '*RawMeshNodeReconnectionTest'
mut no-count --tests '*PeerLifecycleNotificationTest'
mut no-filter --tests '*RawMeshNodeReconnectionTest'
run fixed --rerun --tests '*RawMeshNodeReconnectionTest' --tests '*PeerLifecycleNotificationTest'
echo @@END
