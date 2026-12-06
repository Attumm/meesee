import csv
import os
import sys

from settipy import settipy

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from meesee import Meesee  # noqa: E402

DEFAULT_CSV = os.path.join(os.path.dirname(os.path.abspath(__file__)), "tasks.csv")
settipy.set("INPUT_CSV", DEFAULT_CSV, "Path to input CSV file")
settipy.set("NAMESPACE", "csv_pipeline", "Meesee Redis namespace")
settipy.set("REDIS_HOST", "localhost", "Redis/Valkey hostname")
settipy.set_int("REDIS_PORT", 6379, "Redis/Valkey port")
settipy.parse()

REDIS_CONFIG = {
    "host": settipy["REDIS_HOST"],
    "port": settipy.get_int("REDIS_PORT"),
}

box = Meesee(namespace=settipy["NAMESPACE"], redis_config=REDIS_CONFIG)


@box.produce(queue="tasks")
def stream_csv_rows(path):
    with open(path, mode="r", encoding="utf-8", newline="") as fh:
        for row in csv.DictReader(fh):
            yield row


if __name__ == "__main__":
    print(f"Scheduling rows from {settipy['INPUT_CSV']} into '{settipy['NAMESPACE']}:tasks'...")
    stream_csv_rows(settipy["INPUT_CSV"])
    print("Done scheduling CSV tasks.")
