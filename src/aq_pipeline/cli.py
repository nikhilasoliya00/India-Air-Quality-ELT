"""Command line entry point: `python -m aq_pipeline {run,backfill,report}`."""

from __future__ import annotations

import argparse
import logging
import sys
from collections.abc import Sequence
from datetime import date

from . import config, extract, load, offline, pipeline, quality


def _parse_date(value: str) -> date:
    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"not an ISO date (YYYY-MM-DD): {value!r}") from exc


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="aq_pipeline", description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    def add_source_flags(p: argparse.ArgumentParser) -> None:
        p.add_argument("--offline", action="store_true",
                       help="use deterministic synthetic data instead of calling the API")
        p.add_argument("--inject-fault", action="store_true",
                       help="(with --offline) plant a bad value to demonstrate the quality gate")

    run = sub.add_parser("run", help="run the pipeline for one day")
    run.add_argument("--date", type=_parse_date, required=True)
    add_source_flags(run)

    back = sub.add_parser("backfill", help="run the pipeline for a date range (inclusive)")
    back.add_argument("--start", type=_parse_date, required=True)
    back.add_argument("--end", type=_parse_date, required=True)
    add_source_flags(back)

    rep = sub.add_parser("report", help="print the latest gold daily summaries")
    rep.add_argument("--limit", type=int, default=12)
    return parser


def _fetcher(args: argparse.Namespace) -> extract.FetchFn:
    if getattr(args, "inject_fault", False) and not args.offline:
        raise SystemExit("--inject-fault only works together with --offline")
    if args.offline:
        return offline.make_fetch(fault=args.inject_fault)
    return extract.fetch_city_day


def _print_report(limit: int) -> None:
    with load.warehouse() as conn:
        rows = conn.execute(
            "SELECT obs_date, city, hours_observed AS hrs, avg_pm2_5, max_pm2_5, avg_us_aqi, "
            "hours_unhealthy AS hrs_unhealthy FROM gold_daily_city_summary "
            "ORDER BY obs_date DESC, avg_pm2_5 DESC LIMIT ?",
            (limit,),
        ).fetchall()
    if not rows:
        print("gold_daily_city_summary is empty - run the pipeline first.")
        return
    header = (
        f"{'date':<11}{'city':<11}{'hrs':>4}{'avg pm2.5':>11}"
        f"{'max pm2.5':>11}{'avg aqi':>9}{'hrs>150':>9}"
    )
    print(header)
    print("-" * len(header))
    for r in rows:
        print(
            f"{r['obs_date']:<11}{r['city']:<11}{r['hrs']:>4}{r['avg_pm2_5']:>11.1f}"
            f"{r['max_pm2_5']:>11.1f}{r['avg_us_aqi']:>9.1f}{r['hrs_unhealthy']:>9}"
        )


def main(argv: Sequence[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(message)s")
    args = build_parser().parse_args(argv)

    if args.command == "report":
        _print_report(args.limit)
        return 0

    cities = config.load_cities()
    fetch = _fetcher(args)
    try:
        if args.command == "run":
            summaries = [pipeline.run_day(args.date, cities, fetch=fetch)]
        else:
            summaries = pipeline.backfill(args.start, args.end, cities, fetch=fetch)
    except quality.DataQualityError as exc:
        logging.error("quality gate failed - gold was NOT built: %s", exc)
        return 1
    except extract.ExtractError as exc:
        logging.error("extract failed: %s", exc)
        return 2

    for s in summaries:
        print(
            f"{s['date']}: silver={s['silver_rows']} rows, "
            f"checks={s['checks']}, gold={s['gold_rows']} rows"
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
