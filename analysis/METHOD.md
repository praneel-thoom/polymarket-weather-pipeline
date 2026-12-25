# Phase 4 method: do Polymarket storm markets move before or after NHC products?

Written and committed **before any result was computed**. Changes made after results exist are
listed at the end with their date and reason, and the original text stays in the git history.

## Question

Around an NHC product that raises Atlantic storm risk, does the market price move in the 24 hours
**before** the product more than it does at comparable times with no such product? We also measure
the 24 hours **after**, as a secondary result.

## What we had already seen before writing this

- **Isaias (AL092026, Oct 5 to 10, 2026).** Its Cat 4 market jumped from 7.5 to 13.5 cents about three
  hours after the outlook that raised formation odds to 80%, and a day before the first advisory. This
  is where the idea came from, so Isaias is **left out of every test** and shown only as an example.
- **Event timings and trade counts.** While counting usable events we looked at NHC issue times and at
  how many trades each market had near each event. We did **not** look at any price, price change or
  price path around any event other than Isaias.
- **Earlier dashboard numbers.** Pressure and price correlate on levels but not on hourly changes
  (PROJECT_PLAN.md, Phase 4 item 2). They do not involve NHC products.

## Data

| Source | File | Committed |
| - | - | - |
| NHC outlooks (TWOAT) and Atlantic public advisories (TCPAT1 to TCPAT5), 2025 | `data/reference/nhc_raw_2025.json`, from `src/backfill_nhc.py` (Iowa State AFOS archive) | yes |
| The same products for 2026 | `data/reference/nhc_raw_2026.json` | yes |
| Storm markets | `data/reference/markets.csv` (2026), `data/reference/markets_2025.csv` (from `src/find_storm_markets.py`) | yes |
| Which markets count, and their direction | `analysis/market_rules.csv`, from `scripts/make_market_rules.py` | yes |
| Trades for every market above | `data/reference/trades.parquet`, from `src/backfill_trades.py` | **no** (gitignored) |
| Half-hourly prices from Sep 25, 2026 | `data/reference/prices_30min.parquet` | yes (robustness only) |

The archive kept timing out on Dec 24, so `nhc_raw_2025.json` was built with
`backfill_nhc.py --raw-dir` from full archive responses fetched earlier that day. Its `fetched_note`
field says so.

Trades are stored without wallet addresses, names, bios, pictures or transaction hashes. Only
aggregated results are committed (`analysis/results/`). Tests that need the trades file skip when
it is missing, as in CI.

**Times.** Every NHC time is the issue time in the product's WMO header (`src/nhc_text.py`).
`data/reference/nhc_outlooks_2026.csv` is **not used**: it labels outlooks with the scheduled
synoptic hour, which is later than the real issue time (for example 00:00 for an outlook issued at
23:46). A market move inside that gap would look like a lead.

## Events

All three event types are taken from the NHC products alone, before any market data is joined.

1. **Outlook rise.** For each outlook, take the highest 7-day formation chance over all systems it
   lists (0 if none). An outlook *qualifies* when its chance is at least **20 points** above the
   lowest chance among outlooks issued in the previous 24 hours. The **event time** is the issue time
   of the first outlook after the last outlook at that 24-hour low: the first outlook in the rise
   that went above the low. Example: 30, 30, 40, 50 within 24 hours gives an event at the 40 outlook.
   A qualifying outlook whose event time is within 24 hours of the previous event's time is not a new
   event.
   - The rise is identified using outlooks up to the qualifying one, which can be later than the event
     time. That is selection on the NHC sequence, not on market data; those later outlooks fall in the
     post-event window, which is intended.
2. **First advisory.** The first public advisory for each storm id, including advisories for
   potential tropical cyclones.
3. **Strengthening.** The first advisory at which a storm reaches each new Saffir-Simpson category,
   from 1 to 5, using maximum sustained wind in mph (74, 96, 111, 130, 157).

**Storm clusters.** Rows from one storm are not independent, so every resampling step uses
clusters:
- Advisory and strengthening events belong to their storm.
- An outlook rise belongs to the storm whose first advisory comes 0 to 7 days after the event time.
- Outlook rises with no such storm form their own clusters, and unmatched rises within 5 days of the
  previous unmatched rise join its cluster.

**Isaias is excluded.** Every event in cluster AL092026 and every event with a time from Oct 4, 2026
00:00 UTC to Oct 11, 2026 00:00 UTC is dropped from all tests. Placebo times in that span are
dropped too.

## Markets

**Which markets count** (`analysis/market_rules.csv`). Rules on the question text only, fixed before
any result:
- **Excluded:** non-Atlantic markets, a seasonal forecast (CSU), timing bins ("first hurricane forms
  between ..."), name bins, and middle bins of a count or a category, whose direction is ambiguous.
- **Direction +1:** YES gets more likely when storm risk rises. Examples are landfall, "forms by",
  "becomes category N", and the highest bin of a set.
- **Direction −1:** "no hurricane" markets and the lowest bin of a set.
- **Scope:** markets naming a storm count only for that storm's events. All others count for every
  event while they are open.

**Eligibility at an event** at time *t0*, decided only from what was known before the pre-event
window starts at *t0 − 24h*:
- the market is included, its scope matches, it was created before *t0 − 24h*, and its scheduled end
  date is after *t0 + 24h*;
- it had **at least 3 trades in the 7 days before *t0 − 24h***, from *t0 − 8 days* up to *t0 − 24h*.

Trades inside the event window play no part in choosing markets. An event with no eligible market is
dropped. A market with no trade inside the window simply shows no move.

## Measurement

- **Price at time *t*:** the YES-equivalent price of the last trade strictly before *t* (a trade in
  the NO token at price *q* counts as 1 − *q*). It is kept between 0.01 and 0.99 and converted to
  log-odds, *L(t)*. We record how old each price is.
- **Pre-event move** for market *m* with direction *d*: *d* · (*L(t0)* − *L(t0 − 24h)*).
- **Post-event move:** *d* · (*L(t0 + 24h)* − *L(t0)*).
- **Averaging:** markets are averaged within each event, events within each storm cluster, and
  clusters equally. Each cluster counts once, however many events or markets it has.
- **Event-study path:** the same signed change from *L(t0)* at every hour from −24 to +24, averaged
  the same way, plotted separately for each event type.

## Placebo

- **Pool:** the issue times of outlooks that are not events, at least 48 hours from any event of any
  type and outside the Isaias span, with at least one eligible market under the same rule.
  Outlooks go out at fixed times of day, so the placebo shares the real events' time-of-day pattern.
- **Draws:** 5,000. Each draw replaces every real event with a placebo time from the same year, within
  30 days of the real event, and keeps the real cluster structure. It then computes the same
  statistic.
- **Second placebo, as a check:** uniformly random times from Jun 1 to Nov 30 under the same
  exclusions.

## Hypotheses and statistics

**Primary (the only one tested at 5%):** for outlook rises, 2025 and 2026 pooled, the mean pre-event
move is larger than under the placebo.

- **Estimate:** the real mean pre-event move minus the mean over placebo draws, in log-odds.
- **95% CI:** percentile interval from 10,000 bootstrap resamples of storm clusters. Each resample is
  paired with one fresh placebo draw matched to the resampled events, so the interval includes
  placebo noise.
- **p-value:** two-sided, from where the real statistic falls among the 5,000 placebo draws.
- **Reporting:** the estimate, CI, p-value, number of storm clusters and number of events are reported
  whatever they show.
- **How to read it:** "the market led" only if the CI is above 0 and p < 0.05. "The market lagged"
  needs the same of the post-event move, and is a secondary result. Otherwise we report **no
  reliable lead**.

**Secondary (reported with CIs, not counted as confirmation):**
1. Post-event move for outlook rises.
2. First advisories, pre and post.
3. Strengthening, pre and post. In practice this is 2025 only, from a handful of storms (see counts),
   so it is descriptive.
4. Each year separately.
5. Windows of ±6 hours instead of ±24.
6. For events from Sep 25, 2026, the same measures on half-hourly prices instead of trades.
7. Leaving out one storm cluster at a time.
8. Absolute moves |Δ*L*| instead of signed ones, which do not depend on the direction rules.
9. The uniform random-time placebo.
10. How old the prices were: median age at *t0 − 24h*, *t0* and *t0 + 24h*, and the share of
    event-market pairs with no trade inside the window.

**Optional secondary: forecast scoring.** For resolved markets, Brier scores and a calibration plot
of the daily market price against a historical base rate. Outcomes resolved by the same storm are
related, so scores are grouped and resampled by storm or by resolution date. These run only if time
allows and do not change the headline.

**Dropped:** the 6-hour price-change prediction model, because there are too few storms to fit and
test it honestly.

## Isaias example

Shown separately, never pooled: the price paths of its eligible markets from Oct 3 to Oct 11, 2026,
with outlook and advisory times marked, measured the same way as above.

## Sample size before results

Counts of events and storm clusters with at least one eligible market, from NHC times and
pre-window trade counts only. No prices were used.

| Event type | 2025 events (clusters) | 2026 events, without Isaias (clusters) | Pooled clusters |
| - | - | - | - |
| Outlook rise | 32 (16) | 23 (13) | **29** |
| First advisory | 13 (13) | 9 (9) | 22 |
| Strengthening | 19 (5) | 0 | 5 |

- Every event had at least one eligible market, with a median of 5 (6 for strengthening). Season-wide
  markets such as the Cat 4 and Cat 5 landfall markets trade at least 3 times in most weeks.
- Strengthening comes from Erin, Gabrielle, Humberto, Imelda and Melissa, all in 2025. 2026 had no
  hurricane besides Isaias.
- Isaias contributed 7 events (3 outlook rises, its first advisory and 3 strengthenings), all
  excluded.
- 2025 NHC products were checked for completeness: 13 storms with no missing advisory numbers, and no
  gap longer than 8 hours between outlooks.
- The primary test therefore rests on **29 storm clusters**. A wide interval is expected.

## Outputs

- `src/lead_lag.py`: event, eligibility, measurement, placebo and bootstrap functions, tested in
  `tests/test_lead_lag.py`.
- `analysis/lead_lag.ipynb`: the event-study plots, placebo, CIs and Isaias example.
- `analysis/results/`: aggregated CSVs (events, per-cluster moves, placebo and bootstrap summaries).
- The README opens with the primary estimate, its 95% CI and the number of storms.

## Amendments before results

Made on **2026-12-24**, after `a958ba8` and before any result was computed. Where they conflict with
the text above, these amendments win.

1. **How the confidence interval is built.**
   - For each real event, compute its **expected placebo value**: the mean over all eligible placebo
     times in the same year within 30 days of the event, using the same measure and market rules.
   - Take real minus expected for each event, and average these differences within each storm
     cluster.
   - The **estimate** is the mean of the cluster differences over clusters. The **95% CI** is the
     percentile interval from 10,000 bootstrap resamples of those cluster differences.
   - The 5,000 placebo draws are kept for the **p-value only**.
   - This replaces pairing each bootstrap resample with one fresh placebo draw.
   - *Reason:* pairing with a single draw counts placebo sampling noise as if it were uncertainty in
     the estimate, which widens the interval for no good reason. Comparing each event with its own
     expected placebo value also keeps the comparison matched in year and season.
2. **New secondary analysis: the primary test in cents.** The same outlook-rise test, placebo,
   averaging and CI as the primary, but on signed price changes in cents instead of log-odds:
   *d* · 100 · (*p(t0)* − *p(t0 − 24h)*) before the event, and the matching change after it. *p* is
   the same last-trade YES price, without the 0.01 to 0.99 clipping.
   - *Reason:* log-odds magnify moves near 0 and 1, where many of these markets trade. Cents show
     whether the result depends on that scale and are easier to read.
3. **New Limitations section** (below).
   - *Reason:* to state, before results, the known weaknesses that limit what any result can show.

## Limitations

- **Basin-wide maximum chance.** Outlook rises use the highest 7-day chance over all systems in an
  outlook. A single system's rise can be missed when another system already has a higher chance. It
  can also be blurred or faked when systems appear, merge or drop out between outlooks.
- **Thin trading leaves stale prices.** Prices come from the last trade, and many markets trade only
  a few times a day or less. A market with no trade in the window shows no move, even if its fair
  price changed, which biases moves toward zero. Price age is reported (secondary analysis 10), but
  it cannot be corrected.
- **Strengthening rests on 5 storms**, all from 2025 (Erin, Gabrielle, Humberto, Imelda, Melissa).
  Its intervals will be wide and it is descriptive only.

## Changes after results

None yet.
