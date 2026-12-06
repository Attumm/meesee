import csv
import os
import sys

from settipy import settipy

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from meesee import Meesee  # noqa: E402


def schedule_csv(csv_path, namespace, redis_config):
    box = Meesee(namespace=namespace, redis_config=redis_config)

    @box.produce(queue="tasks")
    def stream_csv_rows(path):
        with open(path, mode="r", encoding="utf-8", newline="") as fh:
            reader = csv.DictReader(fh)
            for row in reader:
                yield row

    stream_csv_rows(csv_path)


if __name__ == "__main__":
    default_csv = os.path.join(os.path.dirname(os.path.abspath(__file__)), "tasks.csv")
    settipy.set("INPUT_CSV", default_csv, "Path to input CSV file")
    settipy.set("NAMESPACE", "csv_pipeline", "Meesee Redis namespace")
    settipy.set("REDIS_HOST", "localhost", "Redis/Valkey hostname")
    settipy.set_int("REDIS_PORT", 6379, "Redis/Valkey port")
    settipy.parse()

    redis_cfg = {
        "host": settipy["REDIS_HOST"],
        "port": settipy.get_int("REDIS_PORT"),
    }
    print(f"Scheduling rows from {settipy['INPUT_CSV']} into '{settipy['NAMESPACE']}:tasks'...")
    schedule_csv(settipy["INPUT_CSV"], settipy["NAMESPACE"], redis_cfg)
    print("Done scheduling CSV tasks.")
