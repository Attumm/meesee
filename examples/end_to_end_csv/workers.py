import hashlib
import json
import os
import sys

from settipy import settipy

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from meesee import Meesee  # noqa: E402

settipy.set("NAMESPACE", "csv_pipeline", "Meesee Redis namespace")
settipy.set("REDIS_HOST", "localhost", "Redis/Valkey hostname")
settipy.set_int("REDIS_PORT", 6379, "Redis/Valkey port")
settipy.set_int("WORKERS", 4, "Number of worker processes")
settipy.set_int("WAIT", 0, "Idle timeout in seconds (0 = run continuously)")
settipy.parse()

REDIS_CONFIG = {
    "host": settipy["REDIS_HOST"],
    "port": settipy.get_int("REDIS_PORT"),
}

box = Meesee(namespace=settipy["NAMESPACE"], redis_config=REDIS_CONFIG)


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


if __name__ == "__main__":
    # Propagate resolved settings into os.environ so spawned/forkserver child workers inherit CLI overrides
    os.environ["NAMESPACE"] = settipy["NAMESPACE"]
    os.environ["REDIS_HOST"] = settipy["REDIS_HOST"]
    os.environ["REDIS_PORT"] = str(settipy.get_int("REDIS_PORT"))

    wait_val = settipy.get_int("WAIT")
    box.push_button(workers=settipy.get_int("WORKERS"), wait=wait_val if wait_val > 0 else None)
