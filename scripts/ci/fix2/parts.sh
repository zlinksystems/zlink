order=$(n StreamListenOrderTests)
member=$(n ActorLeaveStoreFailureTests CommittedJoinCallbackTests)
stop=$(n SessionDisconnectDuringStopTests Disconnect_ended_by_the_host_stop Disconnect_cleanup_callback_survives)
loops() { [ "$RUNNER_OS" = Linux ] && echo 50 || echo 20; }
# mutate <patch> <filter>: the fixed source with one rule removed
mutate() { git apply "scripts/ci/fix2/$1.patch" || { echo "@@MUTATE FAILED $1"; return; }; build "$1"; cell "$1" fail "$2"; git apply -R "scripts/ci/fix2/$1.patch"; }
case "$PART" in
  order-start) git apply scripts/ci/fix2/m-start-fails.patch; build startfails; cell start-fails fail "$order" ;;
  order-loop) build now; loop order "$(loops)" "$order" ;;
  order-revert) revert dn-monitor; cell order-revert fail "$order" ;;
  related-stream) build now; related stream "$(n Stream Session Listener Connector)" ;;
  close-compare) W=6; C1="$(n Context_Close_join_cannot_run_while_the_owner_yields_before_commit)"; build now; loop close-now 120 "$C1"; revert dn-membership-src; revert dn-stop; loop close-main 120 "$C1" ;;
  member-now) build now; loop changed "$(loops)" "$(n EntryReturn_SourceLeaveDoesNotBlockJoined LocalEntrySpotJoin_DestroyFromJoinedCallback PerActor_source_closing_waits_for_message_follow_and_last_member)"; cell member pass "$member"; related member "$(n Actor Spot Join Leave Membership)" ;;
  member-loop) build now; loop member "$(loops)" "$member" ;;
  member-mut)
    revert dn-membership-src; cell member-revert fail "($member)&FullyQualifiedName!~Stop_of"; restore dn-membership-src
    for m in memory-first no-settle callback-fails-move left-first no-move-runs-callbacks deadline-ends-callback deadline-ends-commit room-stop-fails-join host-stop-fails-return stop-hides-failure stop-is-recorded callback-outside-turn; do mutate "m-$m" "$member"; done ;;
  stop-dist) git apply scripts/ci/fix2/m-dist.patch; build dist; W=6; loop dist 300 "$(n SessionDisconnectDuringStopTests)"; cat "$T"/dist-*.txt | sort | uniq -c | sed "s/^/@@DIST /" ;;
  stop-now) build now; cell stop pass "$stop"; related stop "$(n Shutdown Drain Session Disconnect Dispatch)" ;;
  stop-loop) build now; loop stop "$(($(loops)*2))" "$stop" ;;
  stop-mut) revert dn-stop; cell stop-revert fail "$stop"; restore dn-stop; mutate m-stop-any-failure "$stop"; mutate m-stop-without-shutdown "$stop" ;;
  alone-*) X=${PART#alone-}; B=838a5df136a43c5411cdcca7050d6e674d16152e; git fetch -q --depth 1 origin $B
    git diff --name-only --no-renames --diff-filter=A $B HEAD -- framework | xargs rm -f; git checkout -q $B -- framework
    git apply "scripts/ci/fix2/alone/$X.patch" || { echo "@@ALONE APPLY FAILED $X"; exit 1; }
    echo "@@ALONE $X files=$(git diff $B --name-only -- framework | wc -l) new=$(git ls-files -o --exclude-standard framework | wc -l)"; build "alone $X"
    case $X in dn-monitor) t="$order" ;; dn-membership) t="$member" ;; dn-stop) t="$stop" ;; esac; cell "$PART" pass "$t" ;;
esac
