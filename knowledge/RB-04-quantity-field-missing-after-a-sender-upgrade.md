---
id: RB-04
title: Quantity field missing after a sender upgrade
action: patch_and_replay
field: quantity
---

## Cause

An older sender release still uses the field name qty. The current order format requires quantity.

## Fix

Copy the value of qty into quantity and replay. Ask the sender to upgrade.

## Typical error texts

required field missing, KeyError quantity, required property not found, mandatory element absent
