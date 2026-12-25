#!/bin/bash
top=$(git rev-parse --show-toplevel); cd "$top"
git fetch -q --depth 2 origin "$(git rev-parse HEAD)"; git worktree add -q --detach ../base HEAD~1 && cp -r framework/runtime/wire ../base/framework/runtime/
cd ../base/framework/languages/java && echo "base $(git log -1 --format=%h) $(ls location-server-image.txt 2>&1 | tail -n 1)"
# ShoppingMall starts orders while one node relocates. How often does the relocation fail?
O=/tmp/jls-rep; mkdir -p $O
for i in 1 2 3 4 5 6; do for l in java kotlin; do
  t=$SECONDS; timeout -k 20 400 bash samples/$l/ShoppingMall/run_sample.sh > $O/$l-$i.log 2>&1; rc=$?
  echo "RESULT before $l $i rc=$rc sec=$((SECONDS-t)) changed=$(grep -c 'workload changed during host preflight' $O/$l-$i.log)"
  [ $rc = 0 ] || { grep -nE 'Exception:|relocation failed|Timed out|error:|^e: ' $O/$l-$i.log | sort -u -k2 | head -n 6 | cut -c1-260; tail -n 4 $O/$l-$i.log | cut -c1-260; }
done; done
docker ps -a --format 'LEFT {{.Names}}'
