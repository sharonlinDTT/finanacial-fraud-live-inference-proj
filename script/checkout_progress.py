"""
查詢 /log/

Usage:
    python scripts/check_progress.py [--date 2026-07-07]

Output example:
    === 2026-07-07 ===
    [inference]         incomplete epochs   : []   ← all good
    [inference]         incomplete epochs   : [42, 43]  ← these need attention
"""

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))
from src.config import load_config, now_tw
from src.progress import list_incomplete_inference_epochs


def main():
    parser = argparse.ArgumentParser(description="Check pipeline progress")
    parser.add_argument(
        "--date", default=str(now_tw().strftime("%Y-%m-%d")), help="Date YYYY-MM-DD"
    )
    args = parser.parse_args()
    date_str = args.date

    cfg = load_config()
    paths = cfg["local"]["log_dirty_accounts"]

    print(f"\n=== Pipeline progress for {date_str} ===\n")

    incomplete = list_incomplete_inference_epochs(
        prefix=paths["log_dirty_accounts"],
        date=date_str,
    )
    if incomplete:
        print(f"[inference]  incomplete epochs : {incomplete}")
        print("  _started but no _completed — Spark will replay on restart")
    else:
        print("[inference]  incomplete epochs : []  (all batches completed)")


if __name__ == "__main__":
    main()
