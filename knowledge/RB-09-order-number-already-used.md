---
id: RB-09
title: Order number already used
action: discard
---

## Cause

An order with the same number was booked before, with different content. Booking it again would create a second order.

## Fix

Discard the message and tell the sender to use a new order number for a new order.

## Typical error texts

duplicate key, unique constraint violated, order already exists
