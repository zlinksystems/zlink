---
title: "Limits and Guarantees by Feature · Node/TypeScript"
---

<!-- generated:start -->
<!-- This file is generated from `common/guide/server/04-capabilities.en.md`. Do not edit directly.
     Edit the common source instead, then regenerate with `python3 doc/site/scripts/generate_language_guides.py`. -->
<!-- generated:end -->

# Limits and Guarantees by Feature

<!-- framework-adapter-nav:start -->
[Guide Home](README.en.md) | [Previous: 3. Core Concepts](03-concepts.en.md) | [Next: Channel Messaging](20-channel-messaging.en.md)
<!-- framework-adapter-nav:end -->

<!-- language-switch:start -->
View in another language — [C++](../../../cpp/guide/server/04-capabilities.en.md) · [C#/.NET](../../../dotnet/guide/server/04-capabilities.en.md) · [Java](../../../java/guide/server/04-capabilities.en.md) · [Kotlin](../../../kotlin/guide/server/04-capabilities.en.md) · **Node/TypeScript**
{ .zlink-langswitch }
<!-- language-switch:end -->

!!! info "What you get from this chapter"

    You will know which feature to start from, the size limits and required stores, and what your application does itself.

## 1. Where to Start

| What you want to do | Start with | Location Store |
| --- | --- | --- |
| Connect a PC, mobile or browser app to a server | [STREAM](23-stream.en.md) and a [stream connector](../stream-connector/01-overview.en.md) | Not required |
| Call another server by name and get a reply | [ClientServer channel](20-channel-messaging.en.md) | Not required when you write addresses yourself |
| Keep state that many share, such as a room, document or order | [Spot](21-spot.en.md) | Required |
| Keep the state of one user or device | [Actor](22-actor.en.md) | Required |
| Tie a connected user to an Actor | [Connecting Session and Actor](24-actor-session.en.md) | Required |
| Send the same news to many servers | Pub/sub in [How Channels Work](30-channel-patterns.en.md) | Not required when you write addresses yourself |

When one account connects from several devices, use **one Actor per device**. One session can bind several Actors, but one Actor
binds to only one session ([how many can be bound](39-session-binding.en.md)).

## 2. Size Limits {#size-limits}

| Data | Limit | How to change it |
| --- | --- | --- |
| STREAM, client → server | 64 KiB by default. Above it the connection closes | `maxMessageSize` on the stream node ([STREAM §3.4](23-stream.en.md#max-message-size)) |
| STREAM, server → client | `maxMessageSize` does not apply | — |
| Unreliable STREAM message | 890 bytes for header and payload together, on every connection | Fixed, even when `maxMessageSize` is `0`. Send large data as a reliable message |
| Reliable message on a UDP connection | 64 KiB | Fixed. Send large data over TCP, TLS or WebSocket |
| ClientServer channel | 16 MiB by default | Split larger data |
| Spot, Actor and RouteMesh messages | No Framework limit | — |
| The stored result of creating a Spot or an Actor | 1 MiB. Above it the creation fails | Fixed. Create first, then request large data separately |

Even where there is no limit, one message is held whole in the memory of both processes. Split files of hundreds of MiB, or use a
file store alongside.

## 3. Required Store

As soon as you use one Spot or Actor, you need a **Location Store, even with a single server.** Run the Location server that ZLink
provides and register its address ([how to register](25-location.en.md#store-setup)). It records which node each Spot and Actor is
on. **It does not store your application's state.**

## 4. What the Framework Guarantees and What the Application Does

| The Framework guarantees | Details |
| --- | --- |
| Only one node owns the Spot or Actor with a given id at a time | [Location](25-location.en.md) |
| Handlers of one Spot run one at a time with the default setting | [Execution Model](32-execution-model.en.md) |
| A `request` ends once, with a reply, a timeout or an error | [Backpressure](33-backpressure.en.md) |
| The Framework does not resend a message on its own after accepting it | [Backpressure](33-backpressure.en.md) |

| The application does | Why and how |
| --- | --- |
| Store state | Spot and Actor state lives in memory and is lost when the process dies. Write values you cannot lose to a DB |
| Confirm delivery | `send` and `publish` do not tell you whether the receiver handled the message. Use `request` when you need to know |
| Retry failed requests | A timeout does not mean the request was not handled. Send a request ID and drop duplicates on the receiving side |
| Keep a DB write and a message in step | The Framework does not commit both as one unit. An outbox, which records the message in the DB and sends it later, is the application's to build ([ShoppingMall sample](54-shoppingmall.en.md)) |
| Fill in messages missed while disconnected | Messages sent while a STREAM connection is down are not kept. Let a reconnected client ask for the records after the last one it received |
| Authenticate users and decide permissions | The Framework gives you a place to handle the result. Accounts and permissions belong to the application |
| Restore state after sleep | After a long pause a host may discard its Spots and Actors ([waking after sleep](12-operations.en.md#resume-after-pause)) |

## 5. Supported Platforms

[Installation](../../../install.en.md) lists server and client platforms. The table in the
[stream connector overview](../stream-connector/01-overview.en.md) shows which connector to use for each engine and app type. App
shells that are not in that table are not tested.
