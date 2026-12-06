import argparse
import csv
import os
import sys

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from meesee import Meesee  # noqa: E402

RESULT_FIELDS = [
    "task_id",
    "customer",
    "amount",
    "currency",
    "amount_cents",
    "checksum",
    "worker_id",
    "status",
]


def get_redis_config():
    return {
        "host": os.environ.get("REDIS_HOST", "localhost"),
        "port": int(os.environ.get("REDIS_PORT", "6379")),
    }


def write_batch_csv(items, output_dir, batch_num):
    os.makedirs(output_dir, exist_ok=True)
    out_path = os.path.join(output_dir, f"results_batch_{batch_num:03d}.csv")
    with open(out_path, mode="w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=RESULT_FIELDS)
        writer.writeheader()
        writer.writerows(items)
    return out_path


def run_collector(output_dir, batch_size, wait_seconds, namespace, stop_when_idle=False):
    box = Meesee(namespace=namespace, redis_config=get_redis_config())

    @box.collector(wait=wait_seconds, until=batch_size, queue="results")
    def collect_batch(items):
        return items

    batch_num = 1
    print(f"Collector listening on '{namespace}:results' (batch_size={batch_size}, wait={wait_seconds}s)...")
    try:
        while True:
            items = collect_batch()
            if items:
                path = write_batch_csv(items, output_dir, batch_num)
                print(f"Wrote {len(items)} results to {path}")
                batch_num += 1
            elif stop_when_idle:
                print("Queue idle — collector stopping.")
                break
    except KeyboardInterrupt:
        print("Collector stopped.")


def parse_args():
    default_out = os.path.join(os.path.dirname(os.path.abspath(__file__)), "output")
    parser = argparse.ArgumentParser(description="Collector node: gathers processed tasks into batched CSV files.")
    parser.add_argument("--output-dir", default=default_out, help="Directory for output CSV batch files")
    parser.add_argument("--batch-size", type=int, default=5, help="Maximum rows per output CSV file")
    parser.add_argument("--wait", type=float, default=5.0, help="Seconds to wait before flushing a partial batch")
    parser.add_argument(
        "--stop-when-idle",
        action="store_true",
        help="Exit once an empty batch occurs after --wait seconds (omit to run continuously)",
    )
    parser.add_argument(
        "--namespace",
        default=os.environ.get("MEESEE_NAMESPACE", "csv_pipeline"),
        help="Meesee Redis namespace",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    run_collector(
        output_dir=args.output_dir,
        batch_size=args.batch_size,
        wait_seconds=args.wait,
        namespace=args.namespace,
        stop_when_idle=args.stop_when_idle,
    )
