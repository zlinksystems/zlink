order=$(n StreamListenOrderTests)
case "$PART" in
  order-loop) build now; loop order "$([ "$RUNNER_OS" = Linux ] && echo 50 || echo 20)" "$order" ;;
  order-revert) revert dn-monitor; cell order-revert fail "$order" ;;
  related-stream) build now; related stream "$(n Stream Session Listener Connector)" ;;
esac
