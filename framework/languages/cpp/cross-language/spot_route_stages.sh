# SPDX-License-Identifier: Elastic-2.0
# Spot-route cross-language stages, sourced by run_cross_language_smoke.sh.

stage_cpp_spot_route_client_dotnet_host() {
  local port bind_port endpoint events
  read -r port bind_port <<<"$(free_port 2)"
  endpoint="tcp://127.0.0.1:${port}"
  events="${RUN_DIR}/cpp-spotroute-client-dotnet.events"
  start_dotnet dotnet-spotroute-host route-server \
    --channel-name cross.spotroute \
    --server-endpoint "${endpoint}" \
    --event-file "${RUN_DIR}/dotnet-spotroute-host.events"
  wait_for_ready "${RUN_DIR}/dotnet-spotroute-host.ready" 180
  start_cpp cpp-spotroute-client spot-route-client \
    --channel-name cross.spotroute \
    --server-endpoint "${endpoint}" \
    --bind-endpoint "tcp://127.0.0.1:${bind_port}" \
    --peer-rid dotnet-route \
    --event-file "${events}" \
    --value cpp-to-dotnet-spot
  wait_for_line "${events}" "spot-route-reply|cpp-to-dotnet-spot|dotnet" 90
  # The C++ decoder reports origin=unspecified for both failures here (not
  # "application" as the .NET/Node/Java CLIENT-side decoders report against
  # C++'s own marker-less reply in the reverse directions): record_failure's
  # fallback string fires because this C++-client decode path does not
  # attach a framework_exception_t to the result, regardless of peer
  # language -- verified identically same-language in
  # stage_cpp_spot_route_client_cpp_host, so this is a C++-client decode
  # property/divergence, not a .NET-specific marker gap. Asserted as
  # observed, not a claim about what it should be.
  wait_for_line "${events}" "spot-route-missing|kind=not_found|origin=unspecified" 30
  wait_for_line "${events}" "spot-route-app-error|kind=rejected|origin=unspecified" 30
  stop_all
  RESULTS+=("spot-route: C++ client -> .NET host (reply + framework not_found + application rejected)")
}

# --- spot-route wire: .NET client -> C++ route host ---------------------------
# Runs the full common scenario for real now that the reply tail dialect is
# converged: (a) reply round trip, (b) framework not_found (C++'s route-mesh
# handler-missing reply carries no zlink.origin marker, so the .NET decoder
# classifies it "application" — same as the Java/Node decoders facing the same
# C++ reply), (c) application rejected without the marker.
stage_dotnet_spot_route_client_cpp_host() {
  local port endpoint events
  port="$(free_port)"
  endpoint="tcp://127.0.0.1:${port}"
  events="${RUN_DIR}/dotnet-spotroute-client.events"
  start_cpp cpp-spotroute-host spot-route-server \
    --channel-name cross.spotroute \
    --server-endpoint "${endpoint}" \
    --event-file "${RUN_DIR}/cpp-spotroute-host.events" \
    --ready-file "${RUN_DIR}/cpp-spotroute-host.ready"
  wait_for_ready "${RUN_DIR}/cpp-spotroute-host.ready" 60
  start_dotnet dotnet-spotroute-client spot-route-client \
    --channel-name cross.spotroute \
    --server-endpoint "${endpoint}" \
    --peer-rid cpp-spot-route \
    --event-file "${events}" \
    --publish-value dotnet-to-cpp-spot
  wait_for_line "${RUN_DIR}/cpp-spotroute-host.events" "spot-route-server|dotnet-to-cpp-spot|" 180
  wait_for_line "${events}" "spot-route-reply|dotnet-to-cpp-spot|cpp" 60
  wait_for_line "${events}" "spot-route-missing|kind=not_found|origin=application" 30
  wait_for_line "${events}" "spot-route-app-error|kind=rejected|origin=application" 30
  stop_all
  RESULTS+=("spot-route: .NET client -> C++ host (reply + framework not_found + application rejected)")
}

# --- spot-route wire: C++ client -> Node route host ---------------------------
# The C++-side classify_node_direct_target bug (see the block comment above
# stage_cpp_spot_route_client_dotnet_host) is fixed and independently
# verified same-language (stage_cpp_spot_route_client_cpp_host) and against
# .NET and Java hosts (stage_cpp_spot_route_client_dotnet_host,
# stage_cpp_spot_route_client_java_host). This direction previously pinned a
# DIFFERENT and unrelated failure: node_peer_host.js's spot-route-server mode
# (`addRouteMesh(...).listen(...)` then `await new Promise(() => {})`) called
# writeReady() and then the Node process exited on its own with code 0,
# confirmed by running that mode standalone, which returned immediately
# despite the never-resolving await, unlike channel-server mode
# (`addClientServerChannel(...).enableServer(...)`), which correctly blocks
# for the process lifetime. RouteMesh's Node listen path was not holding an
# active libuv handle the way ClientServer's is -- the framework's native
# completions are not libuv handles, so nothing kept the event loop alive
# (same root cause as the keep-alive comment already in spotRouteClient()).
# Fixed harness-side in node_peer_host.js by adding the same
# `setInterval(() => {}, 1000)` keep-alive to spotRouteServer() that
# spotRouteClient() already used; this direction now runs the full common
# scenario for real: (a) reply round trip, (b) framework not_found, (c)
# application rejected. Node's route-mesh reply carries no zlink.origin
# marker for either failure kind; the C++ client's own decoder (unlike
# node_peer_host.js's errorOriginWireName, which reports a missing marker
# as "none") reports a missing marker as "unspecified" -- same as the
# same-language C++ client -> C++ host direction below, which faces an
# equally marker-less reply from a C++ server.
stage_cpp_spot_route_client_node_host() {
  local port bind_port endpoint events
  read -r port bind_port <<<"$(free_port 2)"
  endpoint="tcp://127.0.0.1:${port}"
  events="${RUN_DIR}/cpp-spotroute-client-node.events"
  start_node node-spotroute-host spot-route-server \
    --channel-name cross.spotroute \
    --server-endpoint "${endpoint}" \
    --node-rid node-spot-route \
    --event-file "${RUN_DIR}/node-spotroute-host.events"
  wait_for_ready "${RUN_DIR}/node-spotroute-host.ready" 90
  start_cpp cpp-spotroute-client-node spot-route-client \
    --channel-name cross.spotroute \
    --server-endpoint "${endpoint}" \
    --bind-endpoint "tcp://127.0.0.1:${bind_port}" \
    --peer-rid node-spot-route \
    --event-file "${events}" \
    --value cpp-to-node-spot
  wait_for_line "${RUN_DIR}/node-spotroute-host.events" "spot-route-server|cpp-to-node-spot" 90
  wait_for_line "${events}" "spot-route-reply|cpp-to-node-spot|node" 60
  wait_for_line "${events}" "spot-route-missing|kind=not_found|origin=unspecified" 30
  wait_for_line "${events}" "spot-route-app-error|kind=rejected|origin=unspecified" 30
  stop_all
  RESULTS+=("spot-route: C++ client -> Node host (reply + framework not_found + application rejected)")
}

# --- spot-route wire: Node client -> C++ route host ---------------------------
# Runs the full common scenario for real now that the reply tail dialect is
# converged: (a) reply round trip, (b) framework not_found, (c) application
# rejected. C++'s route-mesh reply carries no zlink.origin marker for either
# failure kind. Residual-convergence fix: the Node route surface's error
# completion path (channel-envelope.ts decodeChannelError) now classifies
# every error decoded from an actual remote reply as either "framework"
# (marker present) or "application" (marker absent) -- it never leaves
# `error.origin` unset for a reply that crossed the wire, matching .NET's
# ZLinkErrorOriginWire.RemoteReplyOrigin (see
# stage_dotnet_spot_route_client_cpp_host, which reports origin=application
# against this same marker-less C++ reply). Both failures here are therefore
# origin=application, not the previously observed origin=none.
stage_node_spot_route_client_cpp_host() {
  local port bind_port endpoint events
  read -r port bind_port <<<"$(free_port 2)"
  endpoint="tcp://127.0.0.1:${port}"
  events="${RUN_DIR}/node-spotroute-client.events"
  start_cpp cpp-spotroute-host-node spot-route-server \
    --channel-name cross.spotroute \
    --server-endpoint "${endpoint}" \
    --event-file "${RUN_DIR}/cpp-spotroute-host-node.events" \
    --ready-file "${RUN_DIR}/cpp-spotroute-host-node.ready"
  wait_for_ready "${RUN_DIR}/cpp-spotroute-host-node.ready" 60
  start_node node-spotroute-client spot-route-client \
    --channel-name cross.spotroute \
    --server-endpoint "${endpoint}" \
    --bind-endpoint "tcp://127.0.0.1:${bind_port}" \
    --peer-rid cpp-spot-route \
    --event-file "${events}" \
    --value node-to-cpp-spot
  wait_for_line "${RUN_DIR}/cpp-spotroute-host-node.events" "spot-route-server|node-to-cpp-spot|" 90
  wait_for_line "${events}" "spot-route-reply|node-to-cpp-spot|cpp" 60
  wait_for_line "${events}" "spot-route-missing|kind=not_found|origin=application" 30
  wait_for_line "${events}" "spot-route-app-error|kind=rejected|origin=application" 30
  stop_all
  RESULTS+=("spot-route: Node client -> C++ host (reply + framework not_found + application rejected)")
}

# --- spot-route wire: Java client -> C++ route host ---------------------------
# All four languages now share the schema's inline 21-byte service-wire reply
# header (no u16 tail length) and Java's client-side
# node-target classification (ZLinkJavaRawSpotNode.classifyNodeSendTarget)
# tracks real peer admission state, so this direction runs the full common
# scenario for real: (a) reply round trip, (b) framework not_found (C++'s
# route-mesh handler-missing reply carries no zlink.origin marker, so the
# Java decoder classifies it "application" — same as the dotnet/Node decoders
# facing the same C++ reply), (c) application rejected without the marker.
stage_java_spot_route_client_cpp_host() {
  local port bind_port endpoint events
  read -r port bind_port <<<"$(free_port 2)"
  endpoint="tcp://127.0.0.1:${port}"
  events="${RUN_DIR}/java-spotroute-client.events"
  start_cpp cpp-spotroute-host-java spot-route-server \
    --channel-name cross.spotroute \
    --server-endpoint "${endpoint}" \
    --event-file "${RUN_DIR}/cpp-spotroute-host-java.events" \
    --ready-file "${RUN_DIR}/cpp-spotroute-host-java.ready" \
    --node-rid cpp-spot-route-java
  wait_for_ready "${RUN_DIR}/cpp-spotroute-host-java.ready" 60
  start_java java-spotroute-client spot-route-client \
    --channel-name cross.spotroute \
    --server-endpoint "${endpoint}" \
    --peer-rid cpp-spot-route-java \
    --node-rid java-spot-route-client \
    --event-file "${events}" \
    --value java-to-cpp-spot
  wait_for_line "${events}" "spot-route-reply|java-to-cpp-spot|cpp" 60
  wait_for_line "${events}" "spot-route-missing|kind=not_found|origin=application" 30
  wait_for_line "${events}" "spot-route-app-error|kind=rejected|origin=application" 30
  stop_all
  RESULTS+=("spot-route: Java client -> C++ host (reply + framework not_found + application rejected)")
}

# --- spot-route wire: C++ client -> Java route host ----------------------------
# The C++-side classify_node_direct_target bug (see the block comment above
# stage_cpp_spot_route_client_dotnet_host) is fixed and independently
# verified same-language (stage_cpp_spot_route_client_cpp_host) and against
# .NET (stage_cpp_spot_route_client_dotnet_host). This direction previously
# pinned a DIFFERENT and unrelated failure: with ZLINK_CPP_MESH_TRACE=1, the
# C++ client's raw ZMTP monitor showed HANDSHAKE_SUCCEEDED (event=4096)
# immediately followed by DISCONNECTED (event=512) in a tight reconnect loop
# against the Java host. This is the ONLY stage in this harness that
# exercises Java as a RouteMesh *server* (`.listen(...)`, spot-route-server
# mode) -- stage_java_spot_route_client_cpp_host only ever runs Java as
# spot-route-client (connect-only) -- so Java's accept side had zero passing
# coverage anywhere to contrast against.
#
# Root-caused with ZLINK_JAVA_STREAM_TRACE=1 on a standalone repro (Java
# host + C++ client, no harness): every single admission attempt logged
# "admission-stage stage=entered" immediately followed by
# "disconnect-transport-pair" -- ZLinkJavaRawMeshNode.dispatchAdmission's
# unconfigured-inbound fallback (no PeerIntent registered, i.e. a listen-only
# server accepting any client) computed expectedSecurityIdentity as
# inbound.source().toString() (the raw ZMTP transport identity), instead of
# null ("no constraint") like the expectedEndpoint and
# expectedLifecycleGeneration fallbacks two lines above it. That was compared
# against the incoming descriptor's securityIdentity field, which is not a
# routing id but the plaintext-transport placeholder "default" (confirmed by
# tracing descriptor.securityIdentity()="default" from the C++ client, and by
# .NET's ZLinkManagedMeshNode using the equivalent
# ZLinkServiceSecurityIdentity.Plaintext="default" constant for its own
# unconfigured-inbound fallback). The two values only ever coincided for
# Java-to-Java peers (both ends set their ZMTP identity to their own routing
# id, and Java's own descriptor encodes securityIdentity as its routing id
# too), which is why this was invisible to every existing Java-only test.
# Fixed in ZLinkJavaRawMeshNode.dispatchAdmission (framework/languages/java)
# by falling back to null there too.
#
# Fixing admission surfaced a second, independent Java bug at the request
# layer: ZLinkMeshApplicationDispatcher.dispatchRequest's "handler is not
# registered" rejection used the reject(record, message, claim) overload,
# whose reply defaults to ZLinkFrameworkErrorKind.INTERNAL_FAILURE, instead of
# NOT_FOUND -- unlike the one-way case immediately above it in the same file
# (submitLocalNodeSend), which already uses ZLinkOneWayCalls.TARGET_NOT_FOUND,
# and unlike every other cross-language host's route-mesh reply for a missing
# handler. Fixed by adding a reject/replyError overload that takes an
# explicit ZLinkFrameworkErrorKind and passing NOT_FOUND at that call site.
#
# With both fixes this direction now runs the full common scenario for real:
# (a) reply round trip, (b) framework not_found, (c) application rejected.
# Java's route-mesh reply carries no zlink.origin marker for either failure
# kind, so origin reads "unspecified" here -- same as the same-language C++
# client -> C++ host direction below, which faces an equally marker-less
# reply from a C++ server.
stage_cpp_spot_route_client_java_host() {
  local port bind_port endpoint events
  read -r port bind_port <<<"$(free_port 2)"
  endpoint="tcp://127.0.0.1:${port}"
  events="${RUN_DIR}/cpp-spotroute-client-java.events"
  start_java java-spotroute-host spot-route-server \
    --channel-name cross.spotroute \
    --server-endpoint "${endpoint}" \
    --event-file "${RUN_DIR}/java-spotroute-host.events" \
    --node-rid java-spot-route-host
  wait_for_ready "${RUN_DIR}/java-spotroute-host.ready" 90
  start_cpp cpp-spotroute-client-java spot-route-client \
    --channel-name cross.spotroute \
    --server-endpoint "${endpoint}" \
    --bind-endpoint "tcp://127.0.0.1:${bind_port}" \
    --peer-rid java-spot-route-host \
    --event-file "${events}" \
    --value cpp-to-java-spot
  wait_for_line "${RUN_DIR}/java-spotroute-host.events" "spot-route-server|cpp-to-java-spot" 90
  wait_for_line "${events}" "spot-route-reply|cpp-to-java-spot|java" 60
  wait_for_line "${events}" "spot-route-missing|kind=not_found|origin=unspecified" 30
  wait_for_line "${events}" "spot-route-app-error|kind=rejected|origin=unspecified" 30
  stop_all
  RESULTS+=("spot-route: C++ client -> Java host (reply + framework not_found + application rejected)")
}

# --- spot-route wire: C++ client -> C++ route host (same-language regression) -
# The original repro for the classify_node_direct_target bug (see the block
# comment above stage_cpp_spot_route_client_dotnet_host) used two C++
# processes -- it is peer-language-agnostic, so this same-language direction
# pins the fix directly with no cross-language wire dialect in play at all.
# The C++ decoder reports origin=unspecified here (not "application" as in
# the cross-language directions): record_failure's fallback string fires
# because this same-process failure path does not attach a
# framework_exception_t to the result, unlike the cross-language decode
# paths -- asserted as observed, not a claim about what it should be.
stage_cpp_spot_route_client_cpp_host() {
  local port bind_port endpoint events
  read -r port bind_port <<<"$(free_port 2)"
  endpoint="tcp://127.0.0.1:${port}"
  events="${RUN_DIR}/cpp-spotroute-client-cpp.events"
  start_cpp cpp-spotroute-host-cpp spot-route-server \
    --channel-name cross.spotroute \
    --server-endpoint "${endpoint}" \
    --event-file "${RUN_DIR}/cpp-spotroute-host-cpp.events" \
    --ready-file "${RUN_DIR}/cpp-spotroute-host-cpp.ready"
  wait_for_ready "${RUN_DIR}/cpp-spotroute-host-cpp.ready" 60
  start_cpp cpp-spotroute-client-cpp spot-route-client \
    --channel-name cross.spotroute \
    --server-endpoint "${endpoint}" \
    --bind-endpoint "tcp://127.0.0.1:${bind_port}" \
    --peer-rid cpp-spot-route \
    --event-file "${events}" \
    --value cpp-to-cpp-spot
  wait_for_line "${events}" "spot-route-reply|cpp-to-cpp-spot|cpp" 30
  wait_for_line "${events}" "spot-route-missing|kind=not_found|origin=unspecified" 30
  wait_for_line "${events}" "spot-route-app-error|kind=rejected|origin=unspecified" 30
  stop_all
  RESULTS+=("spot-route: C++ client -> C++ host (reply + framework not_found + application rejected)")
}

# --- spot-route wire: Java client -> Node route host --------------------------
# Same common (a)/(b)/(c) scenario as stage_cpp_spot_route_client_node_host,
# with a Java client instead of a C++ one. Node's route-mesh reply carries no
# zlink.origin marker for either failure kind (see the comment above
# stage_cpp_spot_route_client_node_host); Java's client-side decoder
# (Program.recordFailure) reports a framework exception with no
# "zlink.origin"="framework" metadata entry as origin=application (not
# "unspecified" -- that fallback only fires when no ZLinkFrameworkException was
# attached at all, which does not happen for a decoded remote reply). Asserted
# as observed.
stage_java_spot_route_client_node_host() {
  local port bind_port endpoint events
  read -r port bind_port <<<"$(free_port 2)"
  endpoint="tcp://127.0.0.1:${port}"
  events="${RUN_DIR}/java-spotroute-client-node.events"
  start_node node-spotroute-host-java spot-route-server \
    --channel-name cross.spotroute \
    --server-endpoint "${endpoint}" \
    --node-rid node-spot-route-java \
    --event-file "${RUN_DIR}/node-spotroute-host-java.events"
  wait_for_ready "${RUN_DIR}/node-spotroute-host-java.ready" 90
  start_java java-spotroute-client-node spot-route-client \
    --channel-name cross.spotroute \
    --server-endpoint "${endpoint}" \
    --peer-rid node-spot-route-java \
    --node-rid java-spot-route-client-node \
    --event-file "${events}" \
    --value java-to-node-spot
  wait_for_line "${events}" "spot-route-reply|java-to-node-spot|node" 60
  wait_for_line "${events}" "spot-route-missing|kind=not_found|origin=application" 30
  wait_for_line "${events}" "spot-route-app-error|kind=rejected|origin=application" 30
  stop_all
  RESULTS+=("spot-route: Java client -> Node host (reply + framework not_found + application rejected)")
}

# --- spot-route wire: Node client -> Java route host ---------------------------
# Same common (a)/(b)/(c) scenario as stage_cpp_spot_route_client_java_host,
# with a Node client instead of a C++ one. Java's route-mesh reply carries no
# zlink.origin marker for either failure kind (see the comment above
# stage_cpp_spot_route_client_java_host); the Node route surface now
# classifies every decoded remote-reply error as origin=application when
# unmarked (see stage_node_spot_route_client_cpp_host) -- same result as
# that stage facing the equally marker-less C++ host.
stage_node_spot_route_client_java_host() {
  local port bind_port endpoint events
  read -r port bind_port <<<"$(free_port 2)"
  endpoint="tcp://127.0.0.1:${port}"
  events="${RUN_DIR}/node-spotroute-client-java.events"
  start_java java-spotroute-host-node spot-route-server \
    --channel-name cross.spotroute \
    --server-endpoint "${endpoint}" \
    --node-rid java-spot-route-host-node \
    --event-file "${RUN_DIR}/java-spotroute-host-node.events"
  wait_for_ready "${RUN_DIR}/java-spotroute-host-node.ready" 90
  start_node node-spotroute-client-java spot-route-client \
    --channel-name cross.spotroute \
    --server-endpoint "${endpoint}" \
    --bind-endpoint "tcp://127.0.0.1:${bind_port}" \
    --peer-rid java-spot-route-host-node \
    --event-file "${events}" \
    --value node-to-java-spot
  wait_for_line "${RUN_DIR}/java-spotroute-host-node.events" "spot-route-server|node-to-java-spot" 90
  wait_for_line "${events}" "spot-route-reply|node-to-java-spot|java" 60
  wait_for_line "${events}" "spot-route-missing|kind=not_found|origin=application" 30
  wait_for_line "${events}" "spot-route-app-error|kind=rejected|origin=application" 30
  stop_all
  RESULTS+=("spot-route: Node client -> Java host (reply + framework not_found + application rejected)")
}

# --- spot-route wire: Java client -> .NET route host ---------------------------
# Same common (a)/(b)/(c) scenario as stage_cpp_spot_route_client_dotnet_host,
# with a Java client instead of a C++ one, against .NET's "route-server" mode
# (fixed routing id "dotnet-route", ConfigureRouteServer in
# TestHostScenarioConfigurator.cs -- the same mode the C++/.NET stage above
# uses). Unlike a marker-less host, .NET's own missing-handler reply DOES
# attach the zlink.origin=framework metadata entry
# (ZLinkChannelRequestDispatchPipeline.cs sets Origin = ZLinkErrorOrigin.Framework
# when no request handler is registered for the incoming packet), so Java's
# decoder reports origin=framework for (b). The application-thrown rejected
# exception in (c) carries no such metadata, so Java reports origin=application
# there, same as every other marker-less direction. Asserted as observed.
stage_java_spot_route_client_dotnet_host() {
  local port bind_port endpoint events
  read -r port bind_port <<<"$(free_port 2)"
  endpoint="tcp://127.0.0.1:${port}"
  events="${RUN_DIR}/java-spotroute-client-dotnet.events"
  start_dotnet dotnet-spotroute-host-java route-server \
    --channel-name cross.spotroute \
    --server-endpoint "${endpoint}" \
    --event-file "${RUN_DIR}/dotnet-spotroute-host-java.events"
  wait_for_ready "${RUN_DIR}/dotnet-spotroute-host-java.ready" 180
  start_java java-spotroute-client-dotnet spot-route-client \
    --channel-name cross.spotroute \
    --server-endpoint "${endpoint}" \
    --peer-rid dotnet-route \
    --node-rid java-spot-route-client-dotnet \
    --event-file "${events}" \
    --value java-to-dotnet-spot
  wait_for_line "${events}" "spot-route-reply|java-to-dotnet-spot|dotnet" 90
  wait_for_line "${events}" "spot-route-missing|kind=not_found|origin=framework" 30
  wait_for_line "${events}" "spot-route-app-error|kind=rejected|origin=application" 30
  stop_all
  RESULTS+=("spot-route: Java client -> .NET host (reply + framework not_found[marker] + application rejected)")
}

# --- spot-route wire: .NET client -> Java route host ---------------------------
# Same common (a)/(b)/(c) scenario as stage_dotnet_spot_route_client_cpp_host,
# against a Java "spot-route-server" host instead of a C++ one. Java's
# route-mesh reply carries no zlink.origin marker for either failure kind (see
# the comment above stage_cpp_spot_route_client_java_host); .NET's client-side
# decode (ZLinkErrorOriginWire.RemoteReplyOrigin) always classifies a decoded
# remote-reply error as either Framework (marker present) or Application
# (marker absent) -- it never leaves Origin unset for a reply that actually
# crossed the wire -- so both failures read origin=application here, same as
# stage_dotnet_spot_route_client_cpp_host facing the equally marker-less C++
# host. Asserted as observed.
stage_dotnet_spot_route_client_java_host() {
  local port endpoint events
  port="$(free_port)"
  endpoint="tcp://127.0.0.1:${port}"
  events="${RUN_DIR}/dotnet-spotroute-client-java.events"
  start_java java-spotroute-host-dotnet spot-route-server \
    --channel-name cross.spotroute \
    --server-endpoint "${endpoint}" \
    --node-rid java-spot-route-host-dotnet \
    --event-file "${RUN_DIR}/java-spotroute-host-dotnet.events"
  wait_for_ready "${RUN_DIR}/java-spotroute-host-dotnet.ready" 90
  start_dotnet dotnet-spotroute-client-java spot-route-client \
    --channel-name cross.spotroute \
    --server-endpoint "${endpoint}" \
    --peer-rid java-spot-route-host-dotnet \
    --event-file "${events}" \
    --publish-value dotnet-to-java-spot
  wait_for_line "${RUN_DIR}/java-spotroute-host-dotnet.events" "spot-route-server|dotnet-to-java-spot" 90
  wait_for_line "${events}" "spot-route-reply|dotnet-to-java-spot|java" 60
  wait_for_line "${events}" "spot-route-missing|kind=not_found|origin=application" 30
  wait_for_line "${events}" "spot-route-app-error|kind=rejected|origin=application" 30
  stop_all
  RESULTS+=("spot-route: .NET client -> Java host (reply + framework not_found + application rejected)")
}

# Every cell has an isolated two-node mesh. .NET Object-role sources have a
# framework-assigned RID, so those cells exclude the known target RID instead.
assert_source_actor_create() {
  local source_events="$1" source_rid="$2" target_rid="$3"
  local owner_event="${4:-user-spot-source-actor-created|status=created}"
  local owner
  wait_for_line "${source_events}" "${owner_event}|node=" 60
  owner="$(sed -n "s/^${owner_event}|node=\\([^|]*\\).*$/\\1/p" "${source_events}" | head -n 1)"
  if [[ -z "${owner}" || "${owner}" == none || "${owner}" == undefined \
    || "${owner}" == "${target_rid}" \
    || ( -n "${source_rid}" && "${owner}" != "${source_rid}" ) ]]; then
    echo "source Actor create stage: expected source ${source_rid:-(non-target node)}, got '${owner}' (target=${target_rid})" >&2
    grep -F "${owner_event}" "${source_events}" >&2
    exit 1
  fi
  echo "source Actor create: node=${owner}"
}

run_spot_route_stages() {
  stage_cpp_spot_route_client_dotnet_host
  stage_dotnet_spot_route_client_cpp_host
  stage_cpp_spot_route_client_node_host
  stage_node_spot_route_client_cpp_host
  stage_java_spot_route_client_cpp_host
  stage_cpp_spot_route_client_java_host
  stage_cpp_spot_route_client_cpp_host
}
