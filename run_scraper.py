#!/usr/bin/env python3
"""
CLI entry point for the ratings-tool scrapers.

Recommended flow (fastest, no local PDF storage):
    python run_scraper.py --icra          # Step 1: ratings list only (fast)
    python run_scraper.py --bse           # Step 2: financials for listed companies
    python run_scraper.py --icra-pdfs     # Step 3: financials for unlisted via PDF (optional)

Other:
    python run_scraper.py --crisil        # CRISIL ratings
    python run_scraper.py --all           # ICRA + CRISIL + BSE (steps 1+2 only)
    python run_scraper.py --icra --limit 50

2026-10-05 data overhaul — the fortnightly workflow's existing flags now also
run the coverage/staleness passes that used to exist but never ran in CI
(the workflow file itself can't be edited from the maintenance session):
    --icra       additionally runs a bounded ICRA discover slice
                 (search-API universe diff -> detail pages, checkpointed)
    --care-edge  additionally runs run_refresh (re-verify stale CARE ratings,
                 oldest first) and a rotating run_discover slice
Standalone: --care-refresh re-verifies stale CARE Edge ratings on demand.
"""

import argparse
import logging
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

# Ensure project root on path
PROJECT_ROOT = Path(__file__).resolve().parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

# Create data directory
(PROJECT_ROOT / "data").mkdir(parents=True, exist_ok=True)

# Bounded side-pass sizes for the fortnightly CI run. The checkpoints and
# rotation make successive runs converge on full coverage, so smaller slices
# only slow convergence, never lose it.
# 2026-10-06: halved from 300/400/40 — the first overhaul run (dispatched
# 2026-10-05 16:30 IST) produced no commit within the workflow's 350-minute
# timeout, and these passes plus the raised India Ratings ceiling are the
# new runtime. Budget: baseline ~3.5h + IndRa +18k IDs ~30m + these slices
# ~30-40m leaves comfortable headroom under 350m.
ICRA_DISCOVER_SLICE = 150     # companies ADDED per run (not pages fetched)
# 2026-11-12: wall-clock budgets. Four consecutive runs (5 Oct - 7 Nov) were
# cancelled at the 350-minute workflow timeout before the commit step, so no
# ratings were published for seven weeks: the ICRA slice crawled ~2,700 pages
# (2h07m) to find 150 additions, then the 18k-ID India Ratings scan ran out
# of time. Budgets, not counts, are what keep the run inside the window.
ICRA_DISCOVER_BUDGET_S = 20 * 60
INDIA_RATINGS_BUDGET_S = 200 * 60
CARE_REFRESH_SLICE = 200      # stale CARE Edge companies re-verified per run
CARE_DISCOVER_SLICE = 15      # rotating aa..zz prefixes per run (fallback floor)
# 2026-12-23: the workflow's CARE step is killed at 45m. The discover slice now
# takes whatever wall clock is left of this budget instead of a fixed 15
# prefixes — at 15/run the rotation had covered only ~75 of 676 prefixes
# (checkpoint 'cw') since the 5-Oct overhaul, i.e. full CareEdge name coverage
# was ~20 months away. The 5-minute margin lets the slice finish cleanly
# (checkpoint staged) instead of being killed by the step timeout, which would
# also mark the step FAILED and page the pipeline monitor.
CARE_STEP_BUDGET_S = 40 * 60

# ------------------------------------------------------------------ #
# Logging setup                                                        #
# ------------------------------------------------------------------ #
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(PROJECT_ROOT / "data" / "scraper.log", encoding="utf-8"),
    ],
)
logger = logging.getLogger("run_scraper")


def _git_stage(*rel_paths):
    """Stage checkpoint files so the workflow's commit step publishes them.
    Never commits or pushes; silently a no-op outside a git checkout."""
    try:
        subprocess.run(["git", "-C", str(PROJECT_ROOT), "add", *rel_paths],
                       capture_output=True, text=True, timeout=30)
    except Exception:
        pass


# ------------------------------------------------------------------ #
# CLI argument parsing                                                 #
# ------------------------------------------------------------------ #
def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Indian Credit Ratings Scraper",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=__doc__,
    )
    parser.add_argument(
        "--icra", action="store_true", help="Run ICRA scraper (+ bounded discover slice)"
    )
    parser.add_argument(
        "--crisil", action="store_true", help="Run CRISIL scraper"
    )
    parser.add_argument(
        "--nse", action="store_true", help="Run NSE/yfinance financial data loader"
    )
    parser.add_argument(
        "--bse", action="store_true", help="Run BSE XBRL financial data loader (legacy, use --nse)"
    )
    parser.add_argument(
        "--icra-pdfs", action="store_true",
        help="PDF pass: fetch ICRA rationale PDFs in-memory for unlisted companies without financials"
    )
    parser.add_argument(
        "--icra-discover", action="store_true",
        help="Discover ICRA-rated companies missing from the paginated listing via the search API + detail pages"
    )
    parser.add_argument(
        "--icra-fix-source-ids", action="store_true",
        help="Backfill source_id for discover-run companies: re-fetch detail pages to get real RationalIds"
    )
    parser.add_argument(
        "--crisil-index", action="store_true",
        help="Build/refresh the local CRISIL listing index (run before --crisil-financials)"
    )
    parser.add_argument(
        "--force-rebuild", action="store_true",
        help="Force full rebuild of CRISIL index (ignore existing index/last_date)"
    )
    parser.add_argument(
        "--crisil-financials", action="store_true",
        help="Fetch CRISIL rationale HTML pages and extract Key Financial Indicators for CRISIL-rated companies"
    )
    parser.add_argument(
        "--care-edge", action="store_true",
        help="Search CareEdge for each DB company without a CARE Edge rating; "
             "also re-verifies stale CARE ratings and runs a rotating discover slice"
    )
    parser.add_argument(
        "--care-refresh", action="store_true",
        help="Re-verify stale (>6m or undated) CARE Edge ratings against the live site, oldest first"
    )
    parser.add_argument(
        "--care-edge-financials", action="store_true",
        help="Extract brief financials from CareEdge PR PDFs for companies that have a CARE Edge rating but no financials"
    )
    parser.add_argument(
        "--care-edge-discover", action="store_true",
        help="Alphabetical prefix search on CareEdge to discover and add net-new companies (rotates aa..zz across runs)"
    )
    parser.add_argument(
        "--india-ratings", action="store_true",
        help="Enumerate India Ratings issuer IDs and upsert companies + ratings"
    )
    parser.add_argument(
        "--india-ratings-reset", action="store_true",
        help="Reset India Ratings checkpoint and restart from ID 1"
    )
    parser.add_argument(
        "--rationale-nd-ebitda", action="store_true",
        help="Fetch rationale pages/PDFs and extract ND/EBITDA ratio text per company "
             "(priority: CRISIL > ICRA > India Ratings > CARE Edge)"
    )
    parser.add_argument(
        "--force", action="store_true",
        help="Force re-scrape even if nd_ebitda_text already populated (use with --rationale-nd-ebitda)"
    )
    parser.add_argument(
        "--all", action="store_true", help="Run ICRA + CRISIL + NSE (ratings + listed financials)"
    )
    parser.add_argument(
        "--dry-run", action="store_true",
        help="Dry run mode (CRISIL: dumps card HTML for selector debugging)"
    )
    parser.add_argument(
        "--limit", type=int, default=None, metavar="N",
        help="Maximum number of records to process (useful for testing)"
    )
    parser.add_argument(
        "--verbose", "-v", action="store_true",
        help="Enable DEBUG logging"
    )
    parser.add_argument(
        "--push", action="store_true",
        help="After scraping, checkpoint WAL and git commit+push data/ratings.db to GitHub"
    )
    return parser


# ------------------------------------------------------------------ #
# Runner functions                                                     #
# ------------------------------------------------------------------ #
def run_icra(limit=None) -> dict:
    logger.info("=" * 60)
    logger.info("Starting ICRA scraper%s", f" (limit={limit})" if limit else "")
    logger.info("=" * 60)
    from scrapers.icra import run
    t0 = time.time()
    result = run(limit=limit)
    elapsed = time.time() - t0
    logger.info("ICRA done in %.1fs: %s", elapsed, ", ".join(f"{k}={v}" for k, v in result.items()))
    return result


def run_icra_discover_slice(limit=ICRA_DISCOVER_SLICE) -> dict:
    """Bounded ICRA discover pass appended to the fortnightly --icra step."""
    logger.info("=" * 60)
    logger.info("Starting ICRA discover slice (limit=%d)", limit)
    logger.info("=" * 60)
    from scrapers.icra import run_id_scan
    t0 = time.time()
    result = run_id_scan(limit=limit, max_seconds=ICRA_DISCOVER_BUDGET_S)
    elapsed = time.time() - t0
    _git_stage("data/icra_discover_checkpoint.txt")
    logger.info("ICRA discover slice done in %.1fs: %s", elapsed,
                ", ".join(f"{k}={v}" for k, v in result.items()))
    return result


def run_icra_pdfs(limit=None) -> dict:
    logger.info("=" * 60)
    logger.info("Starting ICRA PDF pass (unlisted companies)%s", f" (limit={limit})" if limit else "")
    logger.info("=" * 60)
    from scrapers.icra import run_pdf_pass
    t0 = time.time()
    result = run_pdf_pass(limit=limit)
    elapsed = time.time() - t0
    logger.info("ICRA PDF pass done in %.1fs: %s", elapsed, ", ".join(f"{k}={v}" for k, v in result.items()))
    return result


def run_crisil(limit=None, dry_run=False) -> dict:
    logger.info("=" * 60)
    logger.info(
        "Starting CRISIL scraper%s%s",
        f" (limit={limit})" if limit else "",
        " [DRY RUN]" if dry_run else "",
    )
    logger.info("=" * 60)
    from scrapers.crisil import run
    t0 = time.time()
    result = run(limit=limit, dry_run=dry_run)
    elapsed = time.time() - t0
    logger.info(
        "CRISIL done in %.1fs: %s",
        elapsed,
        ", ".join(f"{k}={v}" for k, v in result.items()),
    )
    return result


def run_nse(limit=None) -> dict:
    logger.info("=" * 60)
    logger.info("Starting NSE/yfinance financial loader%s", f" (limit={limit})" if limit else "")
    logger.info("=" * 60)
    from scrapers.nse_yfinance import run
    t0 = time.time()
    result = run(limit=limit)
    elapsed = time.time() - t0
    logger.info("NSE done in %.1fs: %s", elapsed, ", ".join(f"{k}={v}" for k, v in result.items()))
    return result


def run_crisil_index(force_rebuild=False) -> dict:
    logger.info("=" * 60)
    logger.info("Building CRISIL listing index%s", " (FORCE REBUILD)" if force_rebuild else "")
    logger.info("=" * 60)
    from scrapers.crisil_financials import build_index
    t0 = time.time()
    result = build_index(force_rebuild=force_rebuild)
    elapsed = time.time() - t0
    logger.info("CRISIL index done in %.1fs: %d entries", elapsed, len(result))
    return {"entries": len(result)}


def run_crisil_financials(limit=None) -> dict:
    logger.info("=" * 60)
    logger.info("Starting CRISIL financials scraper%s", f" (limit={limit})" if limit else "")
    logger.info("=" * 60)
    from scrapers.crisil_financials import run
    t0 = time.time()
    result = run(limit=limit)
    elapsed = time.time() - t0
    logger.info("CRISIL financials done in %.1fs: %s", elapsed, ", ".join(f"{k}={v}" for k, v in result.items()))
    return result


def run_care_edge(limit=None) -> dict:
    logger.info("=" * 60)
    logger.info("Starting CareEdge ratings scraper%s", f" (limit={limit})" if limit else "")
    logger.info("=" * 60)
    from scrapers.care_edge import run
    t0 = time.time()
    result = run(limit=limit)
    elapsed = time.time() - t0
    logger.info("CareEdge done in %.1fs: %s", elapsed, ", ".join(f"{k}={v}" for k, v in result.items()))
    return result


def run_care_edge_refresh(limit=CARE_REFRESH_SLICE) -> dict:
    logger.info("=" * 60)
    logger.info("Starting CareEdge stale-rating refresh (limit=%s)", limit)
    logger.info("=" * 60)
    from scrapers.care_edge import run_refresh
    t0 = time.time()
    result = run_refresh(limit=limit)
    elapsed = time.time() - t0
    logger.info("CareEdge refresh done in %.1fs: %s", elapsed,
                ", ".join(f"{k}={v}" for k, v in result.items()))
    return result


def run_care_edge_financials(limit=None) -> dict:
    logger.info("=" * 60)
    logger.info("Starting CareEdge financials scraper%s", f" (limit={limit})" if limit else "")
    logger.info("=" * 60)
    from scrapers.care_edge import run_financials
    t0 = time.time()
    result = run_financials(limit=limit)
    elapsed = time.time() - t0
    logger.info("CareEdge financials done in %.1fs: %s", elapsed, ", ".join(f"{k}={v}" for k, v in result.items()))
    return result


def run_care_edge_discover(limit=None, max_seconds=None) -> dict:
    logger.info("=" * 60)
    logger.info("Starting CareEdge discover scraper%s%s",
                f" (limit={limit})" if limit else "",
                f" (budget={max_seconds}s)" if max_seconds else "")
    logger.info("=" * 60)
    from scrapers.care_edge import run_discover
    t0 = time.time()
    result = run_discover(limit=limit, max_seconds=max_seconds)
    elapsed = time.time() - t0
    logger.info("CareEdge discover done in %.1fs: %s", elapsed, ", ".join(f"{k}={v}" for k, v in result.items()))
    return result


def run_bse(limit=None) -> dict:
    logger.info("=" * 60)
    logger.info("Starting BSE XBRL scraper%s", f" (limit={limit})" if limit else "")
    logger.info("=" * 60)
    from scrapers.bse_xbrl import run
    t0 = time.time()
    result = run(limit=limit)
    elapsed = time.time() - t0
    logger.info("BSE done in %.1fs: %s", elapsed, ", ".join(f"{k}={v}" for k, v in result.items()))
    return result


# ------------------------------------------------------------------ #
# Git auto-push                                                        #
# ------------------------------------------------------------------ #
def git_push_db() -> bool:
    """
    Checkpoint the SQLite WAL, then git add/commit/push data/ratings.db.
    Returns True on success, False if push was skipped or failed.
    """
    db_path = PROJECT_ROOT / "data" / "ratings.db"

    # 1. Checkpoint WAL so all scraper writes land in the main DB file
    try:
        conn = sqlite3.connect(str(db_path))
        result = conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
        conn.close()
        logger.info("WAL checkpoint: busy=%s log=%s checkpointed=%s", *result)
    except Exception as exc:
        logger.error("WAL checkpoint failed: %s", exc)
        return False

    # 2. Stage data/ratings.db
    def _git(*args):
        return subprocess.run(
            ["git", "-C", str(PROJECT_ROOT), *args],
            capture_output=True, text=True,
        )

    _git("add", "data/ratings.db")

    # 3. Check if there's actually anything to commit
    diff = _git("diff", "--cached", "--quiet")
    if diff.returncode == 0:
        logger.info("git push: no changes to data/ratings.db, skipping")
        return True

    # 4. Commit with stats in message
    try:
        conn = sqlite3.connect(str(db_path))
        n = conn.execute("SELECT COUNT(DISTINCT company_id) FROM financials").fetchone()[0]
        conn.close()
    except Exception:
        n = "?"

    from datetime import datetime
    msg = f"Auto-sync: {n} companies with financials ({datetime.now().strftime('%Y-%m-%d')})"
    commit = _git("commit", "-m", msg)
    if commit.returncode != 0:
        logger.error("git commit failed: %s", commit.stderr.strip())
        return False
    logger.info("git commit: %s", commit.stdout.strip())

    # 5. Push
    push = _git("push")
    if push.returncode != 0:
        logger.error("git push failed: %s", push.stderr.strip())
        return False
    logger.info("git push: %s", push.stdout.strip() or push.stderr.strip())
    return True


# ------------------------------------------------------------------ #
# Main                                                                 #
# ------------------------------------------------------------------ #
def main():
    parser = build_parser()
    args = parser.parse_args()

    if args.verbose:
        logging.getLogger().setLevel(logging.DEBUG)

    # Require at least one action
    care_edge = getattr(args, "care_edge", False)
    care_refresh = getattr(args, "care_refresh", False)
    care_edge_financials = getattr(args, "care_edge_financials", False)
    care_edge_discover = getattr(args, "care_edge_discover", False)
    india_ratings = getattr(args, "india_ratings", False)
    india_ratings_reset = getattr(args, "india_ratings_reset", False)
    icra_discover = getattr(args, "icra_discover", False)
    icra_fix_source_ids = getattr(args, "icra_fix_source_ids", False)
    rationale_nd_ebitda = getattr(args, 'rationale_nd_ebitda', False)
    force = getattr(args, 'force', False)
    if not any([args.icra, args.crisil, args.bse, args.nse, args.icra_pdfs,
                args.crisil_index, args.crisil_financials, args.all,
                care_edge, care_refresh, care_edge_financials, care_edge_discover,
                india_ratings, india_ratings_reset, icra_discover, icra_fix_source_ids,
                rationale_nd_ebitda]):
        parser.print_help()
        print("\nError: specify at least one scraper flag")
        sys.exit(1)

    all_results = {}
    total_start = time.time()

    try:
        if args.icra or args.all:
            all_results["ICRA"] = run_icra(limit=args.limit)
            # 2026-10-05: coverage side-pass — companies in ICRA's search-API
            # universe that the paginated listing never surfaces. Bounded and
            # checkpointed; never fails the ICRA step.
            if not args.limit:          # skip during small test runs
                try:
                    all_results["ICRA-Discover-Slice"] = run_icra_discover_slice()
                except Exception as exc:
                    logger.error("ICRA discover slice failed (non-fatal): %s", exc)

        if args.crisil or args.all:
            all_results["CRISIL"] = run_crisil(limit=args.limit, dry_run=args.dry_run)

        if args.nse or args.all:
            all_results["NSE"] = run_nse(limit=args.limit)

        if args.bse:
            all_results["BSE"] = run_bse(limit=args.limit)

        if args.icra_pdfs:
            all_results["ICRA-PDFs"] = run_icra_pdfs(limit=args.limit)

        if icra_discover:
            logger.info("=" * 60)
            logger.info(
                "Starting ICRA discover (search API + detail pages)%s",
                f" (limit={args.limit})" if args.limit else "",
            )
            logger.info("=" * 60)
            from scrapers.icra import run_id_scan
            t0 = time.time()
            result = run_id_scan(limit=args.limit)
            elapsed = time.time() - t0
            _git_stage("data/icra_discover_checkpoint.txt")
            logger.info("ICRA discover done in %.1fs: %s", elapsed, ", ".join(f"{k}={v}" for k, v in result.items()))
            all_results["ICRA-Discover"] = result

        if args.crisil_index:
            all_results["CRISIL-Index"] = run_crisil_index(force_rebuild=args.force_rebuild)

        if args.crisil_financials:
            all_results["CRISIL-Financials"] = run_crisil_financials(limit=args.limit)

        if care_edge:
            t_care = time.time()
            all_results["CareEdge"] = run_care_edge(limit=args.limit)
            # 2026-10-05: staleness + coverage side-passes. run() above only
            # ADDS ratings to companies that have none — these keep the
            # existing CARE book current and grow the net-new universe.
            try:
                all_results["CareEdge-Refresh"] = run_care_edge_refresh()
            except Exception as exc:
                logger.error("CareEdge refresh failed (non-fatal): %s", exc)
            try:
                # 2026-12-23: budget-based discover slice — spend what is left
                # of the CARE step window on the prefix rotation; fall back to
                # the old fixed slice when the earlier passes ate the window.
                remaining = CARE_STEP_BUDGET_S - int(time.time() - t_care)
                if remaining > 300:
                    all_results["CareEdge-Discover-Slice"] = run_care_edge_discover(
                        max_seconds=remaining)
                else:
                    all_results["CareEdge-Discover-Slice"] = run_care_edge_discover(
                        limit=CARE_DISCOVER_SLICE)
            except Exception as exc:
                logger.error("CareEdge discover slice failed (non-fatal): %s", exc)

        if care_refresh:
            all_results["CareEdge-Refresh"] = run_care_edge_refresh(limit=args.limit)

        if care_edge_financials:
            all_results["CareEdge-Financials"] = run_care_edge_financials(limit=args.limit)

        if care_edge_discover:
            all_results["CareEdge-Discover"] = run_care_edge_discover(limit=args.limit)

        if icra_fix_source_ids:
            logger.info("=" * 60)
            logger.info(
                "Starting ICRA fix source IDs%s",
                f" (limit={args.limit})" if args.limit else "",
            )
            logger.info("=" * 60)
            from scrapers.icra import run_fix_source_ids
            t0 = time.time()
            result = run_fix_source_ids(limit=args.limit)
            elapsed = time.time() - t0
            logger.info("ICRA fix source IDs done in %.1fs: %s", elapsed, ", ".join(f"{k}={v}" for k, v in result.items()))
            all_results["ICRA-FixSourceIds"] = result

        if india_ratings or india_ratings_reset:
            logger.info("=" * 60)
            logger.info("Starting India Ratings scraper%s%s",
                        f" (limit={args.limit})" if args.limit else "",
                        " [RESET]" if india_ratings_reset else "")
            logger.info("=" * 60)
            from scrapers.india_ratings import run as run_ir
            t0 = time.time()
            result = run_ir(limit=args.limit, reset=india_ratings_reset,
                            max_seconds=INDIA_RATINGS_BUDGET_S)
            elapsed = time.time() - t0
            logger.info("India Ratings done in %.1fs: %s", elapsed,
                        ", ".join(f"{k}={v}" for k, v in result.items()))
            all_results["India Ratings"] = result

        if rationale_nd_ebitda:
            logger.info('=' * 60)
            logger.info(
                'Starting rationale ND/EBITDA scraper%s%s',
                f' (limit={args.limit})' if args.limit else '',
                ' [FORCE]' if force else '',
            )
            logger.info('=' * 60)
            from scrapers.rationale_nd_ebitda import run as run_nd
            import time as _time
            t0 = _time.time()
            result = run_nd(limit=args.limit, force=force)
            elapsed = _time.time() - t0
            logger.info('Rationale ND/EBITDA done in %.1fs: %s', elapsed,
                        ', '.join(f'{k}={v}' for k, v in result.items()))
            all_results['Rationale-ND-EBITDA'] = result

    except KeyboardInterrupt:
        logger.info("\nInterrupted by user")
        sys.exit(130)
    except Exception as exc:
        logger.exception("Unhandled error: %s", exc)
        sys.exit(1)

    total_elapsed = time.time() - total_start
    logger.info("")
    logger.info("=" * 60)
    logger.info("All scrapers complete in %.1fs", total_elapsed)
    for scraper, result in all_results.items():
        logger.info("  %s: %s", scraper, result)
    logger.info("=" * 60)

    # Print summary to stdout for Streamlit capture
    print("\n--- Summary ---")
    for scraper, result in all_results.items():
        print(f"{scraper}: {result}")
    print(f"Total time: {total_elapsed:.1f}s")

    # Auto-push DB to GitHub if requested
    if args.push:
        logger.info("")
        logger.info("=" * 60)
        logger.info("Pushing updated DB to GitHub")
        logger.info("=" * 60)
        ok = git_push_db()
        print(f"Git push: {'OK' if ok else 'FAILED (see log)'}")


if __name__ == "__main__":
    main()

