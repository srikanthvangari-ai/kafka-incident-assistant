---
id: RB-13
title: Schema missing in the registry
action: escalate
---

## Cause

The producer wrote the message with a schema version that the consumer cannot find in the schema registry.

## Fix

Ask the producer team to register the schema. Check that it is compatible, then replay.

## Typical error texts

unknown schema id, error retrieving Avro schema, subject not found
