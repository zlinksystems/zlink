O=$(mktemp -d); T=$O/tree
NEW="$(grep '^packages/' $D/files.txt) $(cat $D/newtests.txt)"
P="node node_modules/prettier/bin/prettier.cjs"
$P --check $NEW; echo "format(product and new tests) rc=$?"
for f in $NEW; do $P $f > $O/out && diff -u $f $O/out | sed "s#^#FMT #"; done; true
