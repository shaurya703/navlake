# navlake

A daily ELT pipeline over India's mutual-fund NAV history: **7.03M observations
across 6,601 schemes**, landed as immutable raw JSON, transformed with PySpark,
modelled with dbt, orchestrated by Airflow, and provisioned with Terraform.

It measures one thing: how much a **Regular** mutual-fund plan costs its investor
versus the **Direct** plan of the identical fund. Both plans hold the same
portfolio, so the gap in their realised returns is not skill or risk — it is the
recurring distributor commission, and it is otherwise invisible on a statement.

## Why this exists

There was already a pandas study that answered this question. It worked, and its
answer was right, but it was a notebook: single-threaded, run by hand, with no
tests, no schedule, and no way to know if a re-run would still be correct.

This is that analysis rebuilt as infrastructure. The interesting part is not that
it produces a number — it is that it produces **the same number**, provably, on a
schedule, with the checks that make the answer trustworthy.

### It reproduces the original result

Same source data, completely different mechanics — pandas loops over per-fund
Series versus set-based SQL window functions in a warehouse:

| | original (pandas) | navlake (SQL) | delta |
|---|---:|---:|---:|
| Funds compared | 1,084 | 1,083 | −1 |
| Direct plan wins | 98.99% | 99.08% | +0.09 |
| Mean drag | 0.8883 pp/yr | 0.9125 pp/yr | +0.0242 |
| **Equity funds** | **367** | **367** | **0** |
| **Equity mean drag** | **1.4165 pp/yr** | **1.4165 pp/yr** | **0.0000** |

The equity figure agrees to four decimal places on an identical fund count. The
one-fund difference is a single pair this pipeline flags as `is_implausible`
(|drag| > 10 pp/yr, an artefact rather than a commission) and the original
retained. Two independent implementations landing on the same number is the
strongest correctness evidence available without a ground truth.

The relationship is pinned by a dbt test, so a future change to the pairing or
window logic that breaks it fails the build rather than quietly shifting the
answer.

### It found a real defect in the source

The upstream API documents `scheme_type` as a three-value field. It is not.
The pipeline's data-quality model measures:

```
scheme_type   total=6601   malformed=1532 (23.21%)   distinct bad values=37
              413 rows are raw semicolon-delimited source records
                  e.g. "135488;INF174K01Y15;-;Kotak FMP Series 180"
             1119 rows are a fund-house name in the wrong field
                  e.g. "IL&FS Mutual Fund"
```

Nearly a quarter of the field is corrupt — a scrape leaking its own input rows
into an output column. That matters here because `scheme_type` is what separates
open-ended funds (comparable) from close-ended ones (not), so trusting it blindly
silently changes which funds get measured. It is published as a **model**
(`dq_source_quality`) rather than asserted as a test, because it is an upstream
defect this project cannot fix and should track rather than fail on nightly.

## Architecture

```
  mfapi.in / AMFI
        │
        ▼
  ┌───────────────┐   raw/nav/ingest_date=YYYY-MM-DD/{code}.json
  │ BRONZE  raw   │   immutable, append-only, exactly as the API returned it
  └───────┬───────┘   each partition a complete snapshot, seeded by hardlink
          │           from its predecessor so only the delta is downloaded
          ▼  PySpark
  ┌───────────────┐   curated/fact_nav/nav_year=YYYY/*.parquet   7.03M rows
  │ SILVER curated│   curated/dim_scheme, curated/scheme_universe
  └───────┬───────┘   typed, deduped, partitioned  ·  306MB JSON → 44MB Parquet
          │
          ▼  load_warehouse.py  (DuckDB views │ BigQuery external tables)
  ┌───────────────┐   staging → intermediate → marts
  │ GOLD    dbt   │   fct_plan_drag, agg_category_drag,
  └───────────────┘   agg_fund_house_drag, dq_source_quality
                      32 tests: uniqueness, referential integrity,
                      ranges, and the reproduction assertion
```

Orchestration is a single Airflow DAG (`navlake_daily`) chaining
**ingest → transform → quality gate → load → dbt run → dbt test**.

The quality gate is its own task. It reads the Spark job's emitted metrics and
fails the run if the reject rate crosses 2% or the scheme count collapses —
because a parser that silently starts discarding 40% of rows still exits 0, and
nobody finds out for a month.

## Running it

```bash
git clone <this repo> && cd navlake
make setup                 # venv + pinned deps
source env.sh              # JAVA_HOME, PYSPARK_PYTHON, warehouse coordinates

make seed CACHE=/path/to/existing/nav/cache   # or: make ingest  (downloads ~8.8k schemes)
make transform             # PySpark  → curated Parquet   (~55s for 7M rows)
make load                  # register warehouse sources
make dbt                   # build + test every model
make test                  # unit tests for the Spark transform
```

`make airflow` starts a local scheduler and UI on :8080 to run the DAG on a
schedule instead.

### Why `env.sh` exists

Three settings that each cost a debugging session:

- **`PYSPARK_PYTHON`** — Spark launches workers via whatever `python3` resolves
  to. On this machine that is 3.12 for the driver and 3.14 for the worker, and
  every job dies with `PYTHON_VERSION_MISMATCH` until both are pinned.
- **`JAVA_HOME`** — PySpark 4 requires Java 17+; the system default here is 11.
- **`SPARK_LOCAL_IP`** — Spark binds the driver to the resolved hostname, which
  fails on a laptop whose hostname does not resolve.

## Cloud

The dbt project is adapter-portable: identical SQL runs on DuckDB locally and
BigQuery in the cloud. The two places the dialects genuinely diverge — regex
escaping/global-replace, and the absent `MEDIAN` aggregate — are isolated in
`dbt/macros/`, so no model contains a vendor branch.

```bash
cd terraform
cp terraform.tfvars.example terraform.tfvars   # fill in project + bucket
terraform init && terraform apply

eval "$(terraform output -raw env_exports)"    # NAVLAKE_ENV=gcp, GCP_PROJECT, ...
cd .. && make transform load && (cd dbt && dbt build --target gcp)
```

Terraform provisions a versioned GCS bucket with lifecycle rules (raw cools to
Nearline at 30 days and is never deleted, because the API only ever serves
*current* history and the raw zone is the one thing that cannot be regenerated),
two BigQuery datasets, and a service account holding exactly four grants —
dataset-scoped `dataEditor` rather than project-wide, plus `jobUser` to run
queries.

Curated data is exposed as BigQuery **external** tables over the Parquet already
in GCS, so only the dbt-materialised models occupy warehouse storage.

### The unit tests caught a real bug

Writing tests for the Spark job surfaced a defect the 7M-row production run
could not: **Spark 4 enables ANSI mode by default**, which makes a plain
`cast()` *raise* on malformed input rather than return null. The transform's
whole rejection-counting design assumes null. Real data happens to contain no
unparseable NAV strings today, so every production run passed — but the first
time this scrape leaked a bad number into the NAV field, the nightly job would
have died instead of rejecting one row and carrying on. Given the same feed
already leaks raw CSV rows into `scheme_type`, that was a question of when.

The fix is `try_cast` / `try_to_timestamp`. The behaviour on real data is
byte-identical (7,037,633 read, 8,852 rejected before and after), which is
exactly what makes this the kind of bug only a test finds.

## Design decisions worth defending

**Raw is immutable and never deleted.** The API serves only current history — it
cannot answer "what did this look like in March". If the transform logic turns
out to be wrong, it must be re-runnable against history rather than re-fetched
from a third party who may no longer serve the same bytes. That is also why
`catchup=False`: backfilling would write *today's* data into an old partition and
look like it had worked.

**Bad rows are counted, not dropped.** Every filter in the Spark job records what
it removed, and those counts become the quality gate's input.

**Pairs are matched conservatively.** A base key qualifies only if it resolves to
exactly one Direct-Growth and exactly one Regular-Growth scheme. Fund houses
reuse names across series, so an ambiguous key is dropped rather than guessed at:
a wrong pair does not produce a missing number, it produces a plausible and wrong
one.

**Only the population we model gets downloaded.** IDCW plans pay cash out of NAV
and can never reach the marts, so the ingest filters them out at the source
rather than fetching ~29k payloads the warehouse would discard.

**The fetch is capped per run.** `--max-new` bounds a cold start, so a malformed
scheme list cannot turn one run into 37,000 requests against a free,
volunteer-operated API.

## Known limitations

- **Drag is measured, not decomposed.** The gap between the two plans is the
  commission *plus* any tracking difference between them. In practice the latter
  is small, but this measures the total, not the commission in isolation.
- **Survivorship.** Only funds whose two plans both still publish NAV appear.
  Funds wound up mid-window drop out, which likely biases measured drag downward.
- **The 2-year window floor** is a judgement call inherited from the original
  study. Shorter windows make CAGR noisy enough to swamp a ~1pp effect.
- **`approx_quantiles` on BigQuery.** The median in the league tables is exact on
  DuckDB and approximate on BigQuery. Well inside the measurement's own noise,
  but it is a real difference.

## Data source

Daily NAVs published by [AMFI](https://www.amfiindia.com/), accessed via the free
[mfapi.in](https://www.mfapi.in/) mirror. Non-commercial, educational use.
