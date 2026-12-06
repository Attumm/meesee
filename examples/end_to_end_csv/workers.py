import argparse
import hashlib
import json
import os
import sys

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from meesee import Meesee  # noqa: E402


def _resolve_namespace():
    if "--namespace" in sys.argv:
        idx = sys.argv.index("--namespace")
        if idx + 1 < len(sys.argv):
            return sys.argv[idx + 1]
    return os.environ.get("MEESEE_NAMESPACE", "csv_pipeline")


REDIS_CONFIG = {
    "host": os.environ.get("REDIS_HOST", "localhost"),
    "port": int(os.environ.get("REDIS_PORT", "6379")),
}

box = Meesee(namespace=_resolve_namespace(), redis_config=REDIS_CONFIG)


@box.worker_producer(input_queue="tasks", output_queue="results")
def process_row(item, worker_id):
    row = json.loads(item)
    amount_cents = int(round(float(row["amount"]) * 100))
    payload = f"{row['task_id']}:{row['customer']}:{amount_cents}:{row['currency']}"
    checksum = hashlib.sha256(payload.encode("utf-8")).hexdigest()[:12]

    result = {
        "task_id": row["task_id"],
        "customer": row["customer"],
        "amount": row["amount"],
        "currency": row["currency"],
        "amount_cents": amount_cents,
        "checksum": checksum,
        "worker_id": worker_id,
        "status": "processed",
    }
    print(f"worker {worker_id} processed task_id={row['task_id']} -> '{box.namespace}:results'")
    return [result]


def parse_args():
    parser = argparse.ArgumentParser(description="Worker node: processes CSV row tasks and forwards to collector.")
    parser.add_argument("-w", "--workers", type=int, default=4, help="Number of worker processes")
    parser.add_argument(
        "--wait",
        type=float,
        default=None,
        help="Optional idle timeout in seconds (omit to run continuously)",
    )
    parser.add_argument(
        "--namespace",
        default=os.environ.get("MEESEE_NAMESPACE", "csv_pipeline"),
        help="Meesee Redis namespace",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    os.environ["MEESEE_NAMESPACE"] = args.namespace
    box.namespace = args.namespace
    box.push_button(workers=args.workers, wait=args.wait)
