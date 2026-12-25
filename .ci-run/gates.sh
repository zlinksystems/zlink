. $D/lib.sh; build
for g in m6b-runtime m6c-runtime m6a-runtime m5-foundation context-contract; do
  npm run verify:$g > $O/$g 2>&1; echo "== $g rc=$?"; count $O/$g; grep -E "error TS" $O/$g | head -40; awk '/^ *not ok /{p=40} p>0{print; p--}' $O/$g | head -400
done
