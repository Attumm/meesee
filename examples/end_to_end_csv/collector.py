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


def write_batch_csv(items, output_dir, batch_num):
    os.makedirs(output_dir, exist_ok=True)
    out_path = os.path.join(output_dir, f"results_batch_{batch_num:03d}.csv")
    with open(out_path, mode="w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=RESULT_FIELDS)
        writer.writeheader()
        writer.writerows(items)
    return out_path


def run_collector(output_dir, batch_size, wait_seconds, namespace, redis_config, stop_when_idle=False):
    box = Meesee(namespace=namespace, redis_config=redis_config)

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


if __name__ == "__main__":
    default_out = os.path.join(os.path.dirname(os.path.abspath(__file__)), "output")
    settipy.set("OUTPUT_DIR", default_out, "Directory for output CSV batch files")
    settipy.set_int("BATCH_SIZE", 5, "Maximum rows per output CSV file")
    settipy.set_int("WAIT", 5, "Seconds to wait before flushing a partial batch")
    settipy.set_bool("STOP_WHEN_IDLE", False, "Exit once an empty batch occurs after WAIT seconds")
    settipy.set("NAMESPACE", "csv_pipeline", "Meesee Redis namespace")
    settipy.set("REDIS_HOST", "localhost", "Redis/Valkey hostname")
    settipy.set_int("REDIS_PORT", 6379, "Redis/Valkey port")
    settipy.parse()

    redis_cfg = {
        "host": settipy["REDIS_HOST"],
        "port": settipy.get_int("REDIS_PORT"),
    }
    run_collector(
        output_dir=settipy["OUTPUT_DIR"],
        batch_size=settipy.get_int("BATCH_SIZE"),
        wait_seconds=settipy.get_int("WAIT"),
        namespace=settipy["NAMESPACE"],
        redis_config=redis_cfg,
        stop_when_idle=settipy.get_bool("STOP_WHEN_IDLE"),
    )
