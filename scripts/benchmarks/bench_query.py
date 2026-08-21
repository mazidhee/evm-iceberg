from __future__ import annotations

import argparse


def main() -> int:
    parser = argparse.ArgumentParser(description="Benchmark query performance.")
    parser.add_argument("--sql", default="SELECT COUNT(*) FROM blocks")
    parser.parse_args()
    print("query benchmark scaffolding ready")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())