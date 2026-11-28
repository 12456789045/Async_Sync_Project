"""CLI entry point."""

import argparse
import asyncio
import json

from .pipeline import AsyncDataHub


def parse_args():
    parser = argparse.ArgumentParser(description="Fetch and process public API data.")
    parser.add_argument(
        "--concurrency", type=int, default=3, help="Maximum concurrent HTTP requests"
    )
    parser.add_argument(
        "--output", default="output/report.json", help="Where to save the JSON report"
    )
    return parser.parse_args()


async def async_main(args):
    hub = AsyncDataHub(concurrency=max(1, args.concurrency))
    report = await hub.run(args.output)
    print("\n=== RUN SUMMARY ===")
    print(
        json.dumps(
            {
                "record_count": report["record_count"],
                "stats": report["stats"],
                "summary": report["summary"],
                "elapsed_seconds": report["elapsed_seconds"],
                "saved_to": report["saved_to"],
            },
            indent=2,
        )
    )


def main():
    args = parse_args()
    # asyncio.run is used once at the top-level of a regular Python script.
    asyncio.run(async_main(args))


if __name__ == "__main__":
    main()
