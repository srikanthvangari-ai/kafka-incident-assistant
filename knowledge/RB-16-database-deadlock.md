---
id: RB-16
title: Database deadlock
action: replay
---

## Cause

Two transactions blocked each other in the target database and one was cancelled. The message is fine.

## Fix

Replay without changes. If it happens often, ask the database team to look at the locking order.

## Typical error texts

deadlock detected, transaction was chosen as deadlock victim, lock wait timeout
