Update `CLAUDE.md`'s `geo/` row (structure table, ~line 48) to record the confirmed
source of `uk-nations.geojson`, replacing the "provenance not recorded" note.

## Why

That row currently reads (in part):

> `uk-nations.geojson` (the 4 UK home nations' polygons — see CLAUDE.md's own "UK home
> nations" section; provenance not recorded beyond "manually sourced, committed once" —
> moved here from the `data/` submodule, where it always was pipeline-untouched static
> geometry anyway)

The "provenance not recorded" part is now out of date — a `mundial-build` session traced
the source and confirmed it with high confidence.

## What was found

`uk-nations.geojson`'s four features are cut from Natural Earth's **"Admin 0 – Map
Subunits"** dataset (1:10m Cultural Vectors, `ne_10m_admin_0_map_subunits.geojson`) — the
layer where Natural Earth deliberately splits the UK into England/Scotland/Wales/Northern
Ireland as subunits of GBR.

Verification method: downloaded
`https://raw.githubusercontent.com/nvkelso/natural-earth-vector/master/geojson/ne_10m_admin_0_map_subunits.geojson`
and diffed properties feature-by-feature against this repo's `geo/uk-nations.geojson`.
Every identifying field matches exactly for all four nations:

| Nation | NE_ID | WOE_ID | WIKIDATAID |
|---|---|---|---|
| England | 1159320743 | 24554868 | Q21 |
| Scotland | 1159320747 | 12578048 | Q22 |
| Wales | 1159320749 | 12578049 | Q25 |
| N. Ireland | 1159320745 | 20070563 | Q26 |

`LABEL_X`/`LABEL_Y`/`POP_EST` also matched exactly per nation. That's not a coincidental
match — `NE_ID` and `WOE_ID` are arbitrary upstream identifiers nobody would
independently reproduce. (Note: the raw polygon coordinate arrays are *not*
byte-identical to the current upstream file — likely a different Natural Earth version
or simplification pass at the time this was originally extracted — but the identity of
the source dataset itself is unambiguous.)

Natural Earth is public domain — no attribution legally required, though customary.

## What to do

1. Replace the "provenance not recorded beyond..." clause in `CLAUDE.md`'s `geo/` row
   with something like: *"source: Natural Earth 1:10m Admin 0 – Map Subunits
   (naturalearthdata.com), filtered to the 4 UK subunits — confirmed by matching
   NE_ID/WOE_ID/WIKIDATAID against the upstream dataset"*, in the same style as the
   existing `cape-verde.geojson`/`curacao.geojson` source note earlier in that row.
2. Check whether `README.md`'s own `uk-nations.geojson` mention is worth the same
   source note for consistency (it currently just describes the move from the `data/`
   submodule, doesn't claim provenance is unknown — lower priority than `CLAUDE.md`).
3. Review the diff, then commit if it looks right.
