import hashlib
import json
import os
import sys

from settipy import settipy

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from meesee import Meesee  # noqa: E402

box = Meesee(
    namespace=os.environ.get("NAMESPACE", "csv_pipeline"),
    redis_config={
        "host": os.environ.get("REDIS_HOST", "localhost"),
        "port": int(os.environ.get("REDIS_PORT", "6379")),
    },
)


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
    settipy.set("NAMESPACE", "csv_pipeline", "Meesee Redis namespace")
    settipy.set("REDIS_HOST", "localhost", "Redis/Valkey hostname")
    settipy.set_int("REDIS_PORT", 6379, "Redis/Valkey port")
    settipy.set_int("WORKERS", 4, "Number of worker processes")
    settipy.set_int("WAIT", 0, "Idle timeout in seconds (0 = run continuously)")
    settipy.parse()

    box.namespace = settipy["NAMESPACE"]
    box.redis_config = {
        "host": settipy["REDIS_HOST"],
        "port": settipy.get_int("REDIS_PORT"),
    }
    os.environ["NAMESPACE"] = box.namespace
    os.environ["REDIS_HOST"] = box.redis_config["host"]
    os.environ["REDIS_PORT"] = str(box.redis_config["port"])

    wait_val = settipy.get_int("WAIT")
    box.push_button(workers=settipy.get_int("WORKERS"), wait=wait_val if wait_val > 0 else None)
