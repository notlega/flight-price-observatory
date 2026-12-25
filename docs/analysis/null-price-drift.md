# null-price drift: analysis

null-price share in silver one-way rows climbed from ~17% (aug) to ~27% (dec)
2026. verdict up front: this is upstream behavior from google flights, not a
pipeline or fli bug. nothing to fix at our layer. the numbers:

## trajectory (74.3m silver rows, remote scan 2026-12-25)

| month | rows | null % |
|---|---|---|
| 2026-07 | 4.2m | 20.5 |
| 2026-08 | 19.2m | 16.8 |
| 2026-09 | 13.7m | 18.4 |
| 2026-10 | 15.7m | 21.2 |
| 2026-11 | 11.7m | 26.5 |
| 2026-12 | 7.8m | 27.1 |

## finding 1: every null lives in one-way

round-trip rows are 0.0% null in every month. the drift is entirely in
one-way inventory. return legs (direction=RETURN) run slightly worse than
outbound (33.0 vs 31.3 in dec).

## finding 2: four carriers account for the climb

dec 2026, one-way rows where price is null:

| carrier | null rows | currency | duration | booking_token |
|---|---|---|---|---|
| vietnam airlines | 446k | null | present | present |
| china eastern | 336k | null | present | present |
| garuda indonesia | 218k | null | present | present |
| malindo airways | 164k | null | present | present |

all-time one-way null rate: china eastern 100%, vietnam airlines 96%,
malindo 61%, garuda 30%. meanwhile cathay, malaysia, thai, china southern,
philippine airlines and scoot sit at ~0% in every month.

the row shape matters: these are complete itineraries (schedule, duration
and booking token all present) with the whole fare block absent. a parser
desync would corrupt duration too. google is returning unpriced schedule
results for these carriers in one-way mode, and round-trip mode prices the
same carriers at 0% null, so the fare exists but google does not expose it
per-leg for them.

## finding 3: route pattern matches carrier mix

one-way null rate by destination, aug/sep vs nov/dec:

| destination | aug-sep % | nov-dec % |
|---|---|---|
| dps | 7.7 | 48.2 |
| cgk | 9.7 | 27.6 |
| kul | 12.9 | 30.7 |
| han | 55.3 | 58.3 |
| pek | 37.6 | 42.6 |

the lcc-heavy routes (dps, cgk, kul) dove as vietnam/garuda/malindo inventory
went unpriced. han and pek were always bad.

## finding 4: not a lead-time effect

dec one-way null rate by lead bucket: <14d 33.2, 14-59d 33.8, 60-134d 31.9,
135d+ 29.7. flat.

## why we do not "fix" it

- the pipeline stores what google serves; the payload genuinely lacks fares
- fli is behaving correctly, so there is no upstream bug to file
- synthesizing prices would poison the dataset
- consumers are already protected: gold tables compute stats only on
  price_present = true, and the dashboard filters the same way

## action

none in code. this document is the record; the quirks section in the readme
points here.
