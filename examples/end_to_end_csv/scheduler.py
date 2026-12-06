import argparse
import csv
import os
import sys

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from meesee import Meesee  # noqa: E402


def get_redis_config():
    return {
        "host": os.environ.get("REDIS_HOST", "localhost"),
        "port": int(os.environ.get("REDIS_PORT", "6379")),
    }


def schedule_csv(csv_path, namespace):
    box = Meesee(namespace=namespace, redis_config=get_redis_config())

    @box.produce(queue="tasks")
    def stream_csv_rows(path):
        with open(path, mode="r", encoding="utf-8", newline="") as fh:
            reader = csv.DictReader(fh)
            for row in reader:
                yield row

    stream_csv_rows(csv_path)


def parse_args():
    default_csv = os.path.join(os.path.dirname(os.path.abspath(__file__)), "tasks.csv")
    parser = argparse.ArgumentParser(description="Scheduler node: streams CSV rows as tasks to Redis.")
    parser.add_argument("--input", default=default_csv, help="Path to input CSV file")
    parser.add_argument(
        "--namespace",
        default=os.environ.get("MEESEE_NAMESPACE", "csv_pipeline"),
        help="Meesee Redis namespace",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    print(f"Scheduling rows from {args.input} into '{args.namespace}:tasks'...")
    schedule_csv(args.input, args.namespace)
    print("Done scheduling CSV tasks.")
