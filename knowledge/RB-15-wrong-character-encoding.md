---
id: RB-15
title: Wrong character encoding
action: escalate
---

## Cause

The sender wrote the text in Windows-1252 or ISO 8859-1, and the interface expects UTF-8.

## Fix

Ask the sender to send UTF-8. Do not guess special letters in names.

## Typical error texts

codec can't decode byte, malformed input, invalid UTF-8
