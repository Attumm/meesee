import csv
import os
import sys

from settipy import settipy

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

DEFAULT_OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "output")
settipy.set("OUTPUT_DIR", DEFAULT_OUT, "Directory for output CSV batch files")
settipy.set_int("BATCH_SIZE", 5, "Maximum rows per output CSV file")
settipy.set_int("WAIT", 5, "Seconds to wait before flushing a partial batch")
settipy.set_bool("STOP_WHEN_IDLE", False, "Exit once an empty batch occurs after WAIT seconds")
settipy.set("NAMESPACE", "csv_pipeline", "Meesee Redis namespace")
settipy.set("REDIS_HOST", "localhost", "Redis/Valkey hostname")
settipy.set_int("REDIS_PORT", 6379, "Redis/Valkey port")
settipy.parse()

REDIS_CONFIG = {
    "host": settipy["REDIS_HOST"],
    "port": settipy.get_int("REDIS_PORT"),
}

box = Meesee(namespace=settipy["NAMESPACE"], redis_config=REDIS_CONFIG)


@box.collector(wait=settipy.get_int("WAIT"), until=settipy.get_int("BATCH_SIZE"), queue="results")
def collect_batch(items):
    return items


def write_batch_csv(items, output_dir, batch_num):
    os.makedirs(output_dir, exist_ok=True)
    out_path = os.path.join(output_dir, f"results_batch_{batch_num:03d}.csv")
    with open(out_path, mode="w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=RESULT_FIELDS)
        writer.writeheader()
        writer.writerows(items)
    return out_path


if __name__ == "__main__":
    output_dir = settipy["OUTPUT_DIR"]
    stop_when_idle = settipy.get_bool("STOP_WHEN_IDLE")
    batch_num = 1
    print(f"Collector listening on '{settipy['NAMESPACE']}:results'...")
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
