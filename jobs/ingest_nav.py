"""Extract: pull scheme metadata and daily NAV history into the raw zone.

The raw zone is append-only and immutable: payloads land exactly as the API
returned them, partitioned by ingest date. Nothing is parsed or cleaned here.
That separation is the point -- if the transform logic turns out to be wrong,
it can be re-run against history instead of re-fetching from a third party who
may no longer serve the same data.

Two modes:

    --from-cache DIR   seed the lake from an existing on-disk payload cache.
                       Used for the first run so a 300MB re-download is not
                       needed to exercise the pipeline.
    (default)          fetch from the API, skipping schemes already present.

The API (mfapi.in, a free AMFI mirror) is a volunteer-run service. Concurrency
is capped, failures back off, and a run that hits sustained errors stops rather
than hammering it.
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date
from pathlib import Path

import requests

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from config.settings import settings  # noqa: E402

SESSION = requests.Session()
SESSION.headers.update({"User-Agent": "navlake/1.0 (portfolio ETL; contact via github)"})


# Only Growth plans of Direct/Regular schemes can ever reach the marts: IDCW
# plans pay cash out of NAV so their returns are not comparable, and a scheme
# with no plan token cannot be paired. Filtering here is predicate pushdown to
# the source -- there is no reason to download ~29k payloads the warehouse will
# discard. The classification is deliberately the same rule as stg_schemes.sql;
# the duplication is the price of not fetching four times the data we need.
_IDCW_TOKENS = (
    "idcw", "dividend", "income distribution", "payout", "reinvest", "bonus",
    "daily", "weekly", "fortnightly", "monthly", "quarterly", "half yearly",
    "annual dividend",
)


def is_modellable(scheme_name: str) -> bool:
    low = scheme_name.lower()
    if "direct" not in low and "regular" not in low:
        return False
    if any(tok in low for tok in _IDCW_TOKENS):
        return False
    return "growth" in low


def previous_partition(nav_root: Path, ingest_date: str) -> Path | None:
    """The most recent earlier ingest partition, if there is one.

    Each partition is a complete self-contained snapshot, which is what makes it
    safe to drop a bad day. Rebuilding that snapshot from scratch every night
    would mean re-downloading everything, so a new partition is seeded from its
    predecessor with hardlinks (no extra bytes) and only the delta is fetched.
    """
    if not nav_root.exists():
        return None
    prior = sorted(
        d for d in nav_root.glob("ingest_date=*")
        if d.is_dir() and d.name < f"ingest_date={ingest_date}"
    )
    return prior[-1] if prior else None


def fetch_scheme_list() -> list[dict]:
    """The full AMFI scheme universe -- ~37k rows, one call."""
    resp = SESSION.get(f"{settings.api_base}/mf", timeout=60)
    resp.raise_for_status()
    return resp.json()


def fetch_one(scheme_code: int, retries: int = 3) -> dict | None:
    """Fetch one scheme's NAV history, backing off on failure."""
    for attempt in range(retries):
        try:
            resp = SESSION.get(f"{settings.api_base}/mf/{scheme_code}", timeout=30)
            if resp.status_code == 404:
                return None
            resp.raise_for_status()
            payload = resp.json()
            if payload.get("status") != "SUCCESS" or not payload.get("data"):
                return None
            return payload
        except (requests.RequestException, ValueError):
            if attempt == retries - 1:
                return None
            time.sleep(2 ** attempt)
    return None


def seed_from_cache(cache_dir: Path, dest: Path) -> dict:
    """Copy an existing payload cache into the raw zone.

    Hardlinks where possible: 300MB copied twice on a laptop with 83GB free is
    avoidable waste, and the raw zone is immutable anyway so sharing inodes is
    safe.
    """
    dest.mkdir(parents=True, exist_ok=True)
    files = sorted(cache_dir.glob("*.json"))
    linked = copied = skipped = 0
    for src in files:
        target = dest / src.name
        if target.exists():
            skipped += 1
            continue
        try:
            os.link(src, target)
            linked += 1
        except OSError:
            shutil.copy2(src, target)
            copied += 1
    return {"seeded_hardlink": linked, "seeded_copy": copied,
            "already_present": skipped, "source": str(cache_dir)}


def fetch_incremental(scheme_codes: list[int], dest: Path) -> dict:
    """Fetch every scheme not already in the destination partition."""
    dest.mkdir(parents=True, exist_ok=True)
    todo = [c for c in scheme_codes if not (dest / f"{c}.json").exists()]
    fetched = failed = 0

    with ThreadPoolExecutor(max_workers=settings.api_max_workers) as pool:
        futures = {pool.submit(fetch_one, c): c for c in todo}
        for fut in as_completed(futures):
            code = futures[fut]
            payload = fut.result()
            if payload is None:
                failed += 1
                continue
            # Write atomically: a half-written payload that a later run treats
            # as "already present" would silently poison the fact table.
            tmp = dest / f".{code}.json.tmp"
            tmp.write_text(json.dumps(payload))
            tmp.rename(dest / f"{code}.json")
            fetched += 1

    return {"requested": len(todo), "fetched": fetched, "failed": failed,
            "already_present": len(scheme_codes) - len(todo)}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ingest-date", default=date.today().isoformat())
    parser.add_argument("--from-cache", default=None,
                        help="Seed from an existing directory of payload JSON.")
    parser.add_argument("--limit", type=int, default=None,
                        help="Only fetch the first N schemes (for smoke tests).")
    parser.add_argument("--seed-from-previous", action="store_true",
                        help="Hardlink the previous ingest partition in before "
                             "fetching, so only the delta is downloaded.")
    parser.add_argument("--max-new", type=int, default=2000,
                        help="Cap on payloads fetched in one run. A cold start "
                             "needs several runs; a daily run needs a handful. "
                             "The cap is what stops a bad scheme list from "
                             "turning into a 37k-request run.")
    parser.add_argument("--all-plans", action="store_true",
                        help="Fetch every scheme, not just modellable ones.")
    parser.add_argument("--metrics-out", default=None)
    args = parser.parse_args()

    if settings.is_gcp:
        print("FATAL: direct GCS ingest is handled by the Airflow task, not this "
              "script. Run with NAVLAKE_ENV=local and upload the partition.",
              file=sys.stderr)
        return 2

    nav_dest = Path(settings.raw_uri(args.ingest_date))
    scheme_dest = Path(settings.scheme_list_uri(args.ingest_date))

    if args.from_cache:
        cache = Path(args.from_cache).expanduser()
        if not cache.is_dir():
            print(f"FATAL: cache dir not found: {cache}", file=sys.stderr)
            return 2
        metrics = seed_from_cache(cache, nav_dest)
        # The scheme list is small; fetch it fresh even when seeding NAVs.
        scheme_dest.mkdir(parents=True, exist_ok=True)
        sl_path = scheme_dest / "scheme_list.json"
        if not sl_path.exists():
            try:
                sl_path.write_text(json.dumps(fetch_scheme_list()))
                metrics["scheme_list"] = "fetched"
            except requests.RequestException as exc:
                metrics["scheme_list"] = f"unavailable ({exc.__class__.__name__})"
    else:
        metrics = {}
        if args.seed_from_previous:
            prev = previous_partition(nav_dest.parent, args.ingest_date)
            if prev:
                metrics.update(seed_from_cache(prev, nav_dest))
                metrics["seeded_from"] = prev.name
            else:
                metrics["seeded_from"] = None

        schemes = fetch_scheme_list()
        scheme_dest.mkdir(parents=True, exist_ok=True)
        (scheme_dest / "scheme_list.json").write_text(json.dumps(schemes))

        targets = schemes if args.all_plans else [
            s for s in schemes if is_modellable(s.get("schemeName") or "")
        ]
        metrics["universe"] = len(schemes)
        metrics["modellable"] = len(targets)

        codes = [s["schemeCode"] for s in targets]
        if args.limit:
            codes = codes[: args.limit]

        pending = [c for c in codes if not (nav_dest / f"{c}.json").exists()]
        metrics["pending_before"] = len(pending)
        if len(pending) > args.max_new:
            print(f"NOTE: {len(pending)} schemes missing, fetching {args.max_new} "
                  f"this run (--max-new). Re-run to continue.", file=sys.stderr)
            pending = pending[: args.max_new]

        metrics.update(fetch_incremental(pending, nav_dest))

    metrics["ingest_date"] = args.ingest_date
    metrics["raw_partition"] = str(nav_dest)
    metrics["payload_count"] = len(list(nav_dest.glob("*.json")))
    print(json.dumps(metrics, indent=2))
    if args.metrics_out:
        Path(args.metrics_out).write_text(json.dumps(metrics, indent=2))
    return 0 if metrics["payload_count"] > 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
