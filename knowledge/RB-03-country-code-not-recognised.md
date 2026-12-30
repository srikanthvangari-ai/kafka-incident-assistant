---
id: RB-03
title: Country code not recognised
action: patch_and_replay
field: country
---

## Cause

The country field holds a full name or an old code, such as UK or Germany, in place of the two-letter ISO 3166 code.

## Fix

Set country to the ISO code, for example GB, DE or NL, and replay.

## Typical error texts

not an ISO 3166 code, unknown country, invalid country code
