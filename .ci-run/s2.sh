git fetch -q --depth 1 origin main:refs/remotes/origin/main
for s in check rev22 rep20; do echo "##### $s $(date +%T)"; (bash $D/$s.sh); done
