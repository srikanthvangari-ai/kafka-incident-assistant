---
id: RB-11
title: Rate limit reached at the target
action: replay
---

## Cause

Too many calls were sent in a short time, often after a backlog was released at once.

## Fix

Wait for the limit to reset, then replay in small batches without changes.

## Typical error texts

429 Too Many Requests, quota exceeded, throttled
