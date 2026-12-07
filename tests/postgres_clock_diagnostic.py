"""Sample the actual PostgreSQL wall clock without running the functional tests."""

import argparse
import json
import math
import os
import time

import psycopg


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--samples", type=int, default=100)
    parser.add_argument(
        "--interval", type=float, default=0.1, help="seconds between reads"
    )
    args = parser.parse_args()
    if args.samples < 2 or not math.isfinite(args.interval) or args.interval < 0:
        parser.error("Require at least two samples and a finite, nonnegative interval")

    url = os.environ["RUNTIME_TEST_DATABASE_URL"].replace(
        "postgresql+psycopg:", "postgresql:", 1
    )
    observations = []
    rollbacks = 0
    forward_jumps = 0
    max_deviation = 0.0
    previous = None
    with psycopg.connect(url, autocommit=True) as connection:
        for index in range(args.samples):
            started = time.monotonic_ns()
            row = connection.execute("SELECT pg_catalog.clock_timestamp()").fetchone()
            ended = time.monotonic_ns()
            assert row is not None
            utc = row[0]
            observation = {
                "utc": utc.isoformat(),
                "mono_start_ns": started,
                "mono_end_ns": ended,
            }
            if previous is not None:
                previous_utc, previous_start, previous_end = previous
                change = (utc - previous_utc).total_seconds()
                upper = (ended - previous_start) / 1e9
                lower = (started - previous_end) / 1e9
                deviation = max(change - upper, lower - change, 0.0)
                rollbacks += change < 0
                forward_jumps += change - upper > 1.0
                max_deviation = max(max_deviation, deviation)
                observation.update(
                    utc_change_seconds=change, deviation_seconds=deviation
                )
            observations.append(observation)
            previous = utc, started, ended
            if index + 1 < args.samples:
                time.sleep(args.interval)
    print(
        json.dumps(
            {
                "rollbacks": rollbacks,
                "forward_jumps": forward_jumps,
                "max_deviation_seconds": max_deviation,
                "samples": observations,
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
