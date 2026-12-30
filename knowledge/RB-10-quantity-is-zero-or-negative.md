---
id: RB-10
title: Quantity is zero or negative
action: escalate
---

## Cause

Returns are sometimes sent through the order interface as a negative quantity. Returns have their own interface.

## Fix

Ask the sender to resend it as a return. Do not change the sign.

## Typical error texts

quantity must be greater than zero, negative quantity
