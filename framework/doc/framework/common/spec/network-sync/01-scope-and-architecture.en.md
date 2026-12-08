---
title: "Scope and architecture"
---

[Network sync table of contents](README.en.md) · [Next: 02. Time synchronization](02-time-synchronization.en.md)

# Scope and architecture

> This document defines what network sync defines and what it does not define, and which components it consists of.

## 1. What network sync defines

Network sync is the set of rules that aligns the screens of multiple clients to the same match time in a server-authoritative real-time match. This package spec defines the following.

- Time measurement and delay estimation between the match Spot and the client ([Time synchronization](02-time-synchronization.en.md))
- The correspondence between server ticks and client time ([Timeline anchor](03-timeline-anchor.en.md))
- The server's tick execution rules ([Tick loop](04-tick-loop.en.md))
- The wire and processing of inputs and snapshots ([Input and snapshot](05-input-and-snapshot.en.md))
- The client's prediction and rewind ([Prediction and rollback](06-prediction-and-rollback.en.md))
- The server's lag compensation ([Lag compensation](07-lag-compensation.en.md))
- The behavior when a connection drops and reattaches ([Reconnect](08-reconnect.en.md))
- The default behavior when the server cannot keep up with ticks and for actions that arrive late ([Overload and late actions](09-overload-and-late-actions.en.md))

## 2. What it does not define

- Deterministic lockstep, in which every side produces the same result from the same input
- A physics engine
- A replacement for the netcode of a game engine
- The whole of cheat prevention

The game defines game rules, the content and size of state, and the validation method. This spec defines only the call timing and arguments of the callbacks the game registers.

## 3. Architecture

Network sync is a plugin, not part of the Framework core. A server plugin and a client connector plugin form a pair.

- The server plugin is attached to the match Spot and handles the tick loop, the input buffer, snapshots, and the lag compensation record. It is a separate package on top of the server Framework's public API and is not an SPI that the Framework plugs in.
- The client connector plugin handles time estimation, interpolation, prediction, and rewind.
- [wire v1](../../../../../../plugins/network-sync/protocol/README.md) owns the wire definition between the two.

The first implementation is a .NET server and a Unity client.

## 4. Transport used

Network sync currently runs on the STREAM of [Stream Connector](../stream-connector/README.en.md). Unreliable transport is outside the scope of this spec.

## 5. Document list

[README](README.en.md) lists the scope of each document.

## 6. Verification requirements

This document is a scope document that defines no rules, so it has no separate verification items. The verification requirements of each document own the verification of its rules.
