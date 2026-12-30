---
id: RB-01
title: Date in the wrong format
action: patch_and_replay
field: delivery_date
---

## Cause

The sender used a local date style such as 15/01/2027 or 15.01.2027. The order interface accepts ISO 8601 only: year, month, day.

## Fix

Rewrite delivery_date as YYYY-MM-DD and replay. If day and month could be swapped, ask the sender first.

## Typical error texts

time data does not match format, DateTimeParseException, invalid date, unparseable date
