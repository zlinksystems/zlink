# The checks of the present source on one machine, each with its own build
git fetch -q --depth 1 origin main:refs/remotes/origin/main
for s in check new gates rev9; do echo "##### $s $(date +%T)"; (bash $D/$s.sh); done
