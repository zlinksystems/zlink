---
title: "Choosing Login Admission Limits for Bursts · Node/TypeScript"
---

<!-- generated:start -->
<!-- This file is generated from `common/guide/server/40-login-admission.en.md`. Do not edit directly.
     Edit the common source instead, then regenerate with `python3 doc/site/scripts/generate_language_guides.py`. -->
<!-- generated:end -->

# Choosing Login Admission Limits for Bursts

<!-- framework-adapter-nav:start -->
[Guide Home](README.en.md) | [Previous: 12. Operations — Runtime Metrics · Graceful Drain · Readiness](12-operations.en.md) | [Next: Options and Defaults](16-options.en.md)
<!-- framework-adapter-nav:end -->

!!! info "What you will learn"

    You will turn the authentication backend's sustainable login rate into a starting concurrency limit, then tune it with burst measurements.

Login admission limits how many authentication requests enter authentication handlers at once. Start with the backend's sustainable throughput and authentication time, then verify the limit under load. The [authentication admission spec](../../../common/spec/server/04-session/03-authentication-admission.en.md) owns behavior and defaults; this guide describes a measurement method.

## 1. What the limits control

Stage 1, `MaxConcurrentAuthentications`, limits authentication requests executing on one node. It applies to Request packets whose name matches `AuthenticationPacketName`. Time spent in the handler waiting for a DB lookup or Actor creation counts as in flight. Requests above the limit are rejected before the handler runs, so they do not start DB lookups or Actor creation.

The stage 2 login queue is optional. It shows clients a mesh-wide FIFO position and `estimatedWaitMs`, and issues admission tickets. Stage 1 still decides whether authentication is accepted. If set, `AdmissionGlobalLimit` also caps concurrent authentication across the mesh. Without it, only per-node budgets apply.

`estimatedWaitMs` is estimated from the ticket issue rate over the last 30 seconds. It does not guarantee authentication throughput or a completion time for a particular waiter. Connector `MaxAdmissionWait` caps how long it waits from the first rejection, and cannot extend the original request deadline. If unset, the original request timeout is the cap.

## 2. Calculate a starting point from backend throughput

Choose the authentication limit from the sustainable rate of the DB and authentication backend, not from CPU count alone. Measure sustainable throughput `R` (logins/second) and the average time `T` (seconds) spent in the real authentication handler path. At the stable throughput point, the average number of requests in service is approximately:

```text
starting authentication concurrency C ≈ R × T
```

For example, if the backend sustainably handles 80 logins per second and the average authentication handler time is 0.25 seconds, `C ≈ 80 × 0.25 = 20`. This is a starting point, not a guarantee. Validate it under burst load with tail latency, the DB connection pool, other workloads, and node count included. When using `AdmissionGlobalLimit`, use it to protect total backend concurrency across the mesh and set `MaxConcurrentAuthentications` on each node as well.

The wait cap does not add authentication capacity. Choose `MaxAdmissionWait` within the product's allowed login wait and the original request deadline. For example, if the allowed wait is 12 seconds and the request timeout is 30 seconds, the cap could be 12 seconds. If the request timeout is 8 seconds, a 12-second cap still ends with the request at 8 seconds.

## 3. Burst measurement procedure

1. Use the production DB and authentication backend, connection pool, node count, and authentication handler path. First record sustainable logins per second and authentication time while the backend has no material error or latency increase.
2. Increase concurrent clients in small steps. Hold a steady login rate at each step and record sustainable backend throughput, response latency, and error rate. Treat the stable region before throughput stops increasing or latency and errors rise sharply as the backend capacity.
3. At that stable region, increase short login bursts step by step. For each step, record the peak of `zlink.host.authentication_admission.in_flight` and the increase in `zlink.host.authentication_admission.rejections`. These instruments report in-flight authentication requests and admission rejections, respectively.
4. With the queue enabled, record client position and `estimatedWaitMs`, actual ticket issue rate, and actual wait time. Compare the estimate with actual wait; it is an informational estimate based on recent ticket issue rate.
5. Adjust `MaxConcurrentAuthentications` and rerun the same load steps. Compare backend latency, errors, and rejection volume. With multiple nodes, inspect per-node in-flight requests and total throughput; set `AdmissionGlobalLimit` from measurements if needed.
6. Choose `MaxAdmissionWait` from observed wait and the original request deadline. Record the selected values, node count, backend setup, sustainable throughput, average authentication time, and each burst step's concurrency, rejections, and latency so the measurement can be repeated.

Before measuring login bursts or deploying, check file descriptor (`nofile`) limits, listen backlog, and the ephemeral ports available from one source IP to a destination `IP:port`. Include queued connections in the concurrent connection target, and check the source port limits on load generators, proxies, and NAT gateways. See [OS connection limits](12-operations.en.md#os-connection-limits) for the settings to inspect.

## 4. Where to configure each language

Authentication settings belong to server STREAM node/session registration. `MaxAdmissionWait` is a client-side Stream Connector option. The common spec defines the options; their language forms are:

| Language | Server STREAM registration | Connector wait cap |
|---|---|---|
| C++ | `set_authentication_packet_name`, `set_max_concurrent_authentications`, optionally `set_admission_global_limit` | `max_admission_wait` |
| .NET | `AuthenticationPacketName`, `MaxConcurrentAuthentications`, optionally `AdmissionGlobalLimit` | `MaxAdmissionWait` |
| Java | `authenticationPacketName`, `maxConcurrentAuthentications`, optionally `admissionGlobalLimit` | `maxAdmissionWait` |
| Kotlin | Java Framework STREAM registration builder: `authenticationPacketName`, `maxConcurrentAuthentications`, optionally `admissionGlobalLimit` | Java Stream Connector `maxAdmissionWait` |
| Node.js | STREAM registration options: `authenticationPacketName`, `maxConcurrentAuthentications`, optionally `admissionGlobalLimit` | `maxAdmissionWaitMs` |

Enabling stage 2 also requires `AdmissionQueueEnabled` and ticket key settings. Follow [authentication admission spec §3.5.0](../../../common/spec/server/04-session/03-authentication-admission.en.md#350-stage-2-settings) for required settings and defaults.

## 5. Common mistakes

- Setting `MaxConcurrentAuthentications` to the backend's logins-per-second rate. The option is concurrent requests, not requests per second.
- Treating the CPU-based default as the DB capacity. The default is `effective CPU cores × 8`; it does not represent measured backend capacity.
- Treating `estimatedWaitMs` as a promised completion time. It is an estimate derived from recent ticket issue rate.
- Expecting a larger `MaxAdmissionWait` to increase throughput. It only limits how long the Connector waits.
- Looking only at per-node limits and missing total mesh load. When nodes share a backend, measure aggregate concurrency and set `AdmissionGlobalLimit` when needed.
- Measuring with a different DB pool size or handler path from production. A different environment changes the basis for the limit.

## References

- [Authentication admission](../../../common/spec/server/04-session/03-authentication-admission.en.md)
- [Runtime metrics](../../../common/spec/server/06-observability/02-runtime-metrics.en.md#3-host-core-hwm-and-application-job-queue)
- [Stream Connector admission wait and automatic retry](../../../common/spec/stream-connector/32-stream-connector.en.md#58-admission-wait-and-automatic-retry)
