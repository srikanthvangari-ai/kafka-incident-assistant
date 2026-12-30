---
id: RB-02
title: Currency code not recognised
action: patch_and_replay
field: currency
---

## Cause

The currency field holds a name or symbol, such as EURO or a euro sign, in place of the three-letter ISO 4217 code.

## Fix

Set currency to the ISO code, for example EUR, CHF or USD, and replay. Never change the price.

## Typical error texts

not an ISO 4217 code, unknown currency, invalid currency
