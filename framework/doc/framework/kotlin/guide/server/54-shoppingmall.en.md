---
title: "Reading Along: ShoppingMall · Kotlin"
---

<!-- generated:start -->
<!-- This file is generated from `common/guide/server/54-shoppingmall.en.md`. Do not edit directly.
     Edit the common source instead, then regenerate with `python3 doc/site/scripts/generate_language_guides.py`. -->
<!-- generated:end -->

# Reading Along: ShoppingMall

<!-- framework-adapter-nav:start -->
[Guide Home](README.en.md) | [Previous: Reading Along: DeliveryDispatch](53-deliverydispatch.en.md) | [Next: Reading Along: GameQuest](55-gamequest.en.md)
<!-- framework-adapter-nav:end -->

<!-- language-switch:start -->
View in another language — [C++](../../../cpp/guide/server/54-shoppingmall.en.md) · [C#/.NET](../../../dotnet/guide/server/54-shoppingmall.en.md) · [Java](../../../java/guide/server/54-shoppingmall.en.md) · **Kotlin** · [Node/TypeScript](../../../node/guide/server/54-shoppingmall.en.md)
{ .zlink-langswitch }
<!-- language-switch:end -->

!!! info "What you get from this chapter"

    You can open the ShoppingMall sample in an editor and follow the code from an order accepted over
    HTTP, through inventory reservation → payment authorization → confirmation inside the owner Spot,
    and through compensation when a step fails. The code in this chapter comes from the [ShoppingMall sample in the per-language example repositories](https://github.com/zlinksystems/zlink-kotlin-examples/tree/main/samples/ShoppingMall).

[Picking a Sample](14-samples.en.md#7-shoppingmall--building-an-order-processing-system) introduced
what this sample demonstrates. This chapter is what you read after that introduction — the roles and
where their code lives, the message flow of the main scenarios, and, for each flow, the framework
feature it uses and the chapter that explains it, in the order the source is laid out. This chapter
explains the ShoppingMall sample's roles and code locations, its main message flows, and its run
verification in source order. See the [ShoppingMall scenario](../../../common/sample/event/shoppingmall.en.md)
for requirements, message contracts, and verification criteria.

## 1. What This Sample Demonstrates

`CommerceApi` is the api node that handles order and read requests like an ordinary HTTP server.
`OrderWorkflow` is the play node that hosts order Instance Spots.

One order is owned by an Instance Spot whose id is the `OrderId`. The API terminates HTTP, never
changes order state itself, and only sends requests to that id. The code inside the Spot re-reads the
event stream to learn the current step, executes exactly one next step, and records an event — there
is no separate coordination state, scheduler or outbox layer. The application's event store does the outbox's job, and the
application also retries toward inventory, payment and the read model
([comparison table in the scenario](../../../common/sample/event/shoppingmall.en.md)).

<iframe class="zlink-diagram" src="/common/diagrams/14-shoppingmall-en.html" title="ShoppingMall sample topology" loading="lazy" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/14-shoppingmall-en.html" target="_blank">↗ View larger</a></p>

Event sourcing is not a framework feature; it is an application design this sample builds on top of
a Spot. What the framework provides is routing to the current owner by `OrderId`, creation on the
first request, and executing one order's handlers one at a time.

## 2. Roles and Where the Code Lives

| Role | Processes | Owns | Code |
| --- | ---: | --- | --- |
| api node (CommerceApi) | 2 | HTTP input validation, idempotency mapping, workflow requests, read model queries | `Server/CommerceApi` |
| play node (OrderWorkflow) | 2 | The order workflow Instance Spot, replay, next step and event recording, external module adapters | `Server/OrderWorkflow` |
| Client | 1 | Order start, polling, and the duplicate, failure, resume and rebuild assertions | `Client` |

State transitions, event creation and compensation rules live in `Server/OrderWorkflow/Domain` and
reference no framework type. Replay, fold, the next-step decision and expected-version recording
belong to `Server/OrderWorkflow/Application`. Messages are set by the JSON contract in `shared`.

## 3. Server Configuration

OrderWorkflow registers the order workflow Instance Spot factory on the mesh's object server. The
factory chooses the policy that recreates the Spot on the target during relocation instead of moving
state — the state can be restored from the event stream.

`Server/OrderWorkflow/src/main/kotlin/systems/zlink/samples/kotlin/shoppingmall/server/orderworkflow/OrderWorkflowApplication.kt`

```kotlin
--8<-- "framework/languages/java/samples/kotlin/ShoppingMall/Server/OrderWorkflow/src/main/kotlin/systems/zlink/samples/kotlin/shoppingmall/server/orderworkflow/OrderWorkflowApplication.kt:doc-sm-workflow-register"
```

CommerceApi is an object client of the same mesh. There are two APIs and two Workflows, and neither
side knows the other's endpoint.

`Server/CommerceApi/src/main/kotlin/systems/zlink/samples/kotlin/shoppingmall/server/commerceapi/CommerceApiApplication.kt`

```kotlin
--8<-- "framework/languages/java/samples/kotlin/ShoppingMall/Server/CommerceApi/src/main/kotlin/systems/zlink/samples/kotlin/shoppingmall/server/commerceapi/CommerceApiApplication.kt:doc-sm-api-register"
```

The creation policy of an Instance Spot is covered by
[Activation and Lifetime](34-activation-lifetime.en.md#1-the-kinds-of-spot), and the recreate-on-move
policy by [Relocation](37-relocation.en.md#3-when-state-is-captured--the-factory-registration-decides).

## 4. Starting an Order — the First Request Creates the Owner

When the client starts an order over HTTP, the API checks the idempotency key. If the order has
already started it returns the read model; otherwise it reserves the mapping and asks the workflow to
Start.

<iframe class="zlink-diagram" src="/common/diagrams/sample-shoppingmall-start-success-en.html" title="Order start and the success flow" loading="lazy" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/sample-shoppingmall-start-success-en.html" target="_blank">↗ View larger</a></p>

`Server/CommerceApi/src/main/kotlin/systems/zlink/samples/kotlin/shoppingmall/server/commerceapi/StartOrderUseCase.kt`

```kotlin
--8<-- "framework/languages/java/samples/kotlin/ShoppingMall/Server/CommerceApi/src/main/kotlin/systems/zlink/samples/kotlin/shoppingmall/server/commerceapi/StartOrderUseCase.kt:doc-sm-api-start"
```

Every request to the workflow has the same shape — the `OrderId` as the Spot id, together with the
Instance Spot type and the mesh. If no Spot has that id, the first request creates one on one of the
eligible nodes; if one exists, the current owner receives the request. When this request ends in
`Unavailable` or `ShuttingDown`, `CommerceApi` waits 1.5 seconds and requests once more with the same
content, as [§7.1 of the scenario](../../../common/sample/event/shoppingmall.en.md#71-order-start-and-success-processing)
defines.

`Server/CommerceApi/src/main/kotlin/systems/zlink/samples/kotlin/shoppingmall/server/commerceapi/OrderWorkflowRouter.kt`

```kotlin
--8<-- "framework/languages/java/samples/kotlin/ShoppingMall/Server/CommerceApi/src/main/kotlin/systems/zlink/samples/kotlin/shoppingmall/server/commerceapi/OrderWorkflowRouter.kt:doc-sm-api-request"
```

On the Spot side the request handler passes the request to the Spot's start method.

`Server/OrderWorkflow/src/main/kotlin/systems/zlink/samples/kotlin/shoppingmall/server/orderworkflow/handlers/StartOrderWorkflowHandler.kt`

```kotlin
--8<-- "framework/languages/java/samples/kotlin/ShoppingMall/Server/OrderWorkflow/src/main/kotlin/systems/zlink/samples/kotlin/shoppingmall/server/orderworkflow/handlers/StartOrderWorkflowHandler.kt:doc-sm-start-handler"
```

Start records the started event in the event stream and replies with the `Created` state.
Reservation, authorization and confirmation follow after the reply.

`Server/OrderWorkflow/src/main/kotlin/systems/zlink/samples/kotlin/shoppingmall/server/orderworkflow/handlers/StartOrderWorkflowHandler.kt`

```kotlin
--8<-- "framework/languages/java/samples/kotlin/ShoppingMall/Server/OrderWorkflow/src/main/kotlin/systems/zlink/samples/kotlin/shoppingmall/server/orderworkflow/handlers/StartOrderWorkflowHandler.kt:doc-sm-spot-start"
```

Calling an Instance Spot is covered by [Spot](21-spot.en.md#6-the-other-kinds-of-spot), and the rule
that concurrent requests for the same id wait for a single creation by
[Activation and Lifetime](34-activation-lifetime.en.md).

## 5. Advancing the Steps — Replay, Next Step, Record

The HTTP reply ends at `Created`; the remaining steps are driven by a background continuation. The
client polls until it sees `Confirmed` or `Failed`.

`Server/OrderWorkflow/src/main/kotlin/systems/zlink/samples/kotlin/shoppingmall/server/orderworkflow/WorkflowSagaWorker.kt`

```kotlin
--8<-- "framework/languages/java/samples/kotlin/ShoppingMall/Server/OrderWorkflow/src/main/kotlin/systems/zlink/samples/kotlin/shoppingmall/server/orderworkflow/WorkflowSagaWorker.kt:doc-sm-background-continue"
```

One turn of the continuation starts by reading the event stream and restoring the aggregate. No
progress pointer is stored separately — the last event is the current step.

`Server/OrderWorkflow/src/main/kotlin/systems/zlink/samples/kotlin/shoppingmall/server/orderworkflow/OrderWorkflowService.kt`

```kotlin
--8<-- "framework/languages/java/samples/kotlin/ShoppingMall/Server/OrderWorkflow/src/main/kotlin/systems/zlink/samples/kotlin/shoppingmall/server/orderworkflow/OrderWorkflowService.kt:doc-sm-replay"
```

Depending on the current step, exactly one next step runs. If the inventory reservation is refused,
payment is not called; if payment is refused, the reservation already recorded is released and the
order ends as failed.

<iframe class="zlink-diagram" src="/common/diagrams/sample-shoppingmall-failure-compensation-en.html" title="Inventory failure and payment-failure compensation" loading="lazy" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/sample-shoppingmall-failure-compensation-en.html" target="_blank">↗ View larger</a></p>

`Server/OrderWorkflow/src/main/kotlin/systems/zlink/samples/kotlin/shoppingmall/server/orderworkflow/OrderWorkflowService.kt`

```kotlin
--8<-- "framework/languages/java/samples/kotlin/ShoppingMall/Server/OrderWorkflow/src/main/kotlin/systems/zlink/samples/kotlin/shoppingmall/server/orderworkflow/OrderWorkflowService.kt:doc-sm-next-step"
```

Events are recorded with an expected version. If a previous owner is still around and tries to write
to the same stream, the version mismatches and the write fails, so two owners never execute the same
step twice. After recording, the read model is updated.

`Server/OrderWorkflow/src/main/kotlin/systems/zlink/samples/kotlin/shoppingmall/server/orderworkflow/OrderWorkflowService.kt`

```kotlin
--8<-- "framework/languages/java/samples/kotlin/ShoppingMall/Server/OrderWorkflow/src/main/kotlin/systems/zlink/samples/kotlin/shoppingmall/server/orderworkflow/OrderWorkflowService.kt:doc-sm-append"
```

All of these steps run inside the same Spot's turn, so one order has no competing writers. The
serialization boundary is covered by [The Execution Model](32-execution-model.en.md).

## 6. Duplicates, Resume and Projection Rebuild

When the same key starts twice, both requests use the `OrderId` of the one that won the mapping
reservation, and a command already in the stream is not recorded again. An interrupted order is
resumed by a resume command that runs the same continuation again — replay reports the last step, so
completed steps are skipped.

<iframe class="zlink-diagram" src="/common/diagrams/sample-shoppingmall-duplicate-resume-en.html" title="Duplicate start and resume after interruption" loading="lazy" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/sample-shoppingmall-duplicate-resume-en.html" target="_blank">↗ View larger</a></p>

A query reads only the read model and does not advance the order.

`Server/CommerceApi/src/main/kotlin/systems/zlink/samples/kotlin/shoppingmall/server/commerceapi/handlers/GetOrderStateHandler.kt`

```kotlin
--8<-- "framework/languages/java/samples/kotlin/ShoppingMall/Server/CommerceApi/src/main/kotlin/systems/zlink/samples/kotlin/shoppingmall/server/commerceapi/handlers/GetOrderStateHandler.kt:doc-sm-get-state"
```

When the read model is deleted or inconsistent, it is rebuilt from the event stream alone.

`Server/OrderWorkflow/src/main/kotlin/systems/zlink/samples/kotlin/shoppingmall/server/orderworkflow/OrderWorkflowService.kt`

```kotlin
--8<-- "framework/languages/java/samples/kotlin/ShoppingMall/Server/OrderWorkflow/src/main/kotlin/systems/zlink/samples/kotlin/shoppingmall/server/orderworkflow/OrderWorkflowService.kt:doc-sm-rebuild"
```

## 7. Termination and Lifecycle

Once the order reaches `Confirmed` or `Failed`, the Spot may request closure through context `close`.
Context `close` returns the close result when the termination outcome is settled. A request with the
same `OrderId` after the close creates a new Spot generation, which replays the stream and returns
the terminal state.

<iframe class="zlink-diagram" src="/common/diagrams/sample-shoppingmall-lifecycle-en.html" title="Lifecycle and the failure boundary" loading="lazy" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/sample-shoppingmall-lifecycle-en.html" target="_blank">↗ View larger</a></p>

```kotlin
// This implementation's order workflow Spot does not Close on a terminal state.
```

If the Ready owner's process disappears, the request in flight ends as Unavailable, and the framework
does not create the same order on another node by itself. Planned relocation is a separate procedure,
and the resume after it continues through the same replay shown above. Close and generations are
covered by [Activation and Lifetime](34-activation-lifetime.en.md), and planned moves by
[Relocation](37-relocation.en.md).

## 8. Running and Verifying

One runner starts the Location server container, the server processes and the client scenario together.
If a language's sample keeps its business data in Redis, the runner also starts a separate Redis container.

```bash
framework/languages/java/samples/kotlin/ShoppingMall/run_sample.sh
```

The client asserts the success and failure results, the duplicate start, the resume and the
projection rebuild. The checks and the exact log strings are set by the
[ShoppingMall scenario](../../../common/sample/event/shoppingmall.en.md#9-client-self-check).

## 9. Related Documents

- Comparison with the other samples and how to choose: [Picking a Sample](14-samples.en.md)
- Requirements, message contract and completion criteria:
  [ShoppingMall scenario](../../../common/sample/event/shoppingmall.en.md)
- The same owner Spot and event sourcing applied to a domain that tolerates loss:
  [Reading Along: GameQuest](55-gamequest.en.md)

<script>
(function(){function s(f){try{var d=f.contentDocument;var h=d.body?d.body.scrollHeight:0;if(h>40)f.style.height=h+"px";}catch(e){}}document.querySelectorAll("iframe.zlink-diagram").forEach(function(f){f.addEventListener("load",function(){setTimeout(function(){s(f);},250);});});[400,1000,2000].forEach(function(t){setTimeout(function(){document.querySelectorAll("iframe.zlink-diagram").forEach(s);},t);});window.addEventListener("resize",function(){setTimeout(function(){document.querySelectorAll("iframe.zlink-diagram").forEach(s);},150);});})();
</script>
