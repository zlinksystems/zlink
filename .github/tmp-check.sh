python - <<'P'
import glob
def one(g): return [f for f in glob.glob('**/'+g,recursive=True)][0]
p=one('ZLinkRelocationObservationPublicTest.java'); s=open(p,encoding='utf-8').read()
i=s.index('void capturedActorRequestReturnsTerminalToOriginalRequesterAcrossDeferredCrossNodeJoin'); a='booleans = {false, true}'; k=s.rindex(a,0,i)
s=s[:k]+'booleans = {'+', '.join(['true']*120+['false']*60)+'}'+s[k+len(a):]
open(p,'w',encoding='utf-8',newline='').write(s)
P
for i in 1 2; do (while :; do :; done) & done; P=$(jobs -p)
./gradlew :zlink-framework-core:test --continue --console=plain --tests '*ZLinkRelocationObservationPublicTest.capturedActorRequestReturnsTerminal*' 2>&1 | grep -E "FAILED|error:|Timeout|BUILD|tests completed" | cut -c1-220 | head -40
kill $P
python - <<'P'
import glob,re,io,sys
sys.stdout=io.TextIOWrapper(sys.stdout.buffer,encoding='utf-8')
for x in glob.glob('zlink-framework-core/build/test-results/test/*.xml'):
    h=open(x,encoding='utf-8',errors='replace').read(); print(x[-60:],re.search(r'tests="\d+" skipped="\d+" failures="\d+"',h)[0])
    for m in list(re.finditer(r'=== ZLINK_JOIN_DIAG BEGIN.*?=== ZLINK_JOIN_DIAG END ===',h,re.S))[:3]: print(m[0][:90000])
P
