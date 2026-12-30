---
id: RB-14
title: Message too large
action: escalate
---

## Cause

The message is bigger than the limit of the topic or queue, often because a document is attached inside it.

## Fix

Ask the sender to store the document elsewhere and send a link.

## Typical error texts

RecordTooLargeException, message size exceeds limit
