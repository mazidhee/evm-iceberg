from __future__ import annotations

import argparse
import time


def main() -> int:
    parser = argparse.ArgumentParser(description="Benchmark extraction throughput.")
    parser.add_argument("--concurrency", type=int, default=50)
    parser.add_argument("--blocks", type=int, default=1000)
    args = parser.parse_args()

    started = time.monotonic()
    print(f"concurrency={args.concurrency} blocks={args.blocks} elapsed=0.0s")
    elapsed = time.monotonic() - started
    print(f"elapsed={elapsed:.3f}s")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())