set +e
bad=0; run() { echo "== $*"; "$@" > /tmp/d.log 2>&1; r=$?; tail -12 /tmp/d.log; echo "RESULT $2 rc=$r"; [ $r = 0 ] || bad=1; }
S=doc/site/scripts
run python3 $S/generate_language_guides.py --check
python3 $S/generate_language_guides.py > /dev/null; git diff --stat; git diff | head -150
run python3 $S/check_doc_tabs.py framework
run python3 $S/check_guide_issue_refs.py
run python3 $S/check_guide_identifiers.py
run python3 $S/check_prose_neutrality.py
run python3 $S/check_doc_links.py
run bash scripts/ci/check-no-internal-doc-links.sh
(cd doc/site && bash ../../scripts/ci/docs-build.sh) > /tmp/m.log 2>&1; r=$?; tail -5 /tmp/m.log; echo "RESULT docs-build rc=$r"; [ $r = 0 ] || bad=1
exit $bad
