---
id: RB-07
title: Customer missing in master data
action: escalate
---

## Cause

The order refers to a customer number that does not exist in the ERP. Usually the customer record was not replicated yet.

## Fix

Ask the master data team to create or replicate the customer, then replay.

## Typical error texts

customer not found, unknown sold-to party, no customer master record
