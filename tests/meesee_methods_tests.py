import csv
import glob
import json
import os
import subprocess
import sys
import tempfile
import time
import unittest
from meesee import Meesee, RedisQueue, config
import redis
import uuid


box = Meesee(workers=2, namespace="test1", timeout=2)


@box.worker_producer(input_queue="foo", output_queue="foobar")
def foo(item, worker_id):
    redis_client = redis.Redis(**config['redis_config'])
    key = f"test1:result_test:foo:{worker_id}:{uuid.uuid4()}"
    redis_client.set(key, f"foo_processed_{item}")
    return [f"foo_processed_{item}"]


@box.worker()
def foobar(item, worker_id):
    redis_client = redis.Redis(**config['redis_config'])
    key = f"test1:result_test:foobar:{worker_id}:{uuid.uuid4()}"
    redis_client.set(key, item)


@box.worker_producer(output_queue="collected_results")
def process_for_collector(item, worker_id):
    data = json.loads(item)
    data["processed"] = True
    return [data]


class TestMeesee(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.box = box
        cls.redis_client = redis.Redis(**config['redis_config'])

    def setUp(self):
        self.clean_up_redis()

    def tearDown(self):
        self.clean_up_redis()

    def clean_up_redis(self):
        patterns = [
            "test1:result_test:foo:*",
            "test1:result_test:foobar:*",
            "test1:collected_results",
            "test1:custom_collect_queue",
            "test1:default_name_queue",
            "test1:process_for_collector",
        ]
        for pattern in patterns:
            for key in self.redis_client.scan_iter(pattern):
                self.redis_client.delete(key)

    def test_produce_to_functionality(self):
        expected = ["item1", "item2", "item3"]

        @self.box.produce()
        def produce_to_foobar(items):
            return items

        produce_to_foobar(expected)
        self.box.push_button(workers=5, wait=3)

        results = []
        for key in self.redis_client.scan_iter("test1:result_test:foobar:*"):
            value = self.redis_client.get(key).decode('utf-8')
            results.append(value)

        self.assertEqual(sorted(results), sorted(expected))

    def test_worker_producer_functionality(self):
        expected = ["item1", "item2", "item3"]

        @self.box.produce(queue="foo")
        def produce_to_foo(items):
            return items

        produce_to_foo(expected)
        self.box.push_button(workers=10, wait=3)

        foo_results = []
        for key in self.redis_client.scan_iter("test1:result_test:foo:*"):
            value = self.redis_client.get(key).decode('utf-8')
            foo_results.append(value)

        foobar_results = []
        for key in self.redis_client.scan_iter("test1:result_test:foobar:*"):
            value = self.redis_client.get(key).decode('utf-8')
            foobar_results.append(value)

        self.assertEqual(sorted(foo_results), sorted([f"foo_processed_{item}" for item in expected]))
        self.assertEqual(sorted(foobar_results), sorted([f"foo_processed_{item}" for item in expected]))

    def test_collector_end_to_end_pipeline_and_until_override(self):
        items = [{"name": f"name{i}"} for i in range(6)]

        @self.box.produce()
        def produce_to_process_for_collector(data):
            return data

        @self.box.collector(wait=1, until=4)
        def collected_results(batch):
            return batch

        produce_to_process_for_collector(items)
        self.box.push_button(workers=6, wait=2)

        first_batch = collected_results()
        self.assertEqual(len(first_batch), 4)
        self.assertTrue(all(isinstance(i, dict) and i.get("processed") is True for i in first_batch))

        second_batch = collected_results(until=100, wait=1)
        self.assertEqual(len(second_batch), 2)

        empty_batch = collected_results(wait=1)
        self.assertEqual(empty_batch, [])

        all_names = sorted(i["name"] for i in first_batch + second_batch)
        self.assertEqual(all_names, sorted(i["name"] for i in items))

    def test_collector_types_and_custom_queue(self):
        @self.box.produce(queue="custom_collect_queue")
        def produce_mixed():
            return [
                "plain_string",
                "{malformed_json",
                {"a": 1},
                [1, 2, 3],
            ]

        @self.box.collector(wait=1, queue="custom_collect_queue")
        def collect_mixed(batch, prefix="ok"):
            return prefix, batch

        produce_mixed()
        prefix, collected = collect_mixed(prefix="done")

        self.assertEqual(prefix, "done")
        self.assertEqual(
            collected,
            [
                "plain_string",
                "{malformed_json",
                {"a": 1},
                [1, 2, 3],
            ],
        )
        self.assertEqual(collect_mixed.__name__, "collect_mixed")


class TestRedisSocketTimeoutParity(unittest.TestCase):
    def setUp(self):
        self.redis_client = redis.Redis(**config['redis_config'])
        self.redis_client.delete("test1:blpop_over_5s")

    def tearDown(self):
        self.redis_client.delete("test1:blpop_over_5s")

    def test_default_socket_timeout_is_none_and_respects_override(self):
        caller_redis_config = {}
        q_default = RedisQueue("test1", "socket_check", caller_redis_config)
        self.assertIsNone(q_default.r.connection_pool.connection_kwargs["socket_timeout"])
        self.assertEqual(caller_redis_config, {})

        q_custom = RedisQueue("test1", "socket_check", {"socket_timeout": 12})
        self.assertEqual(q_custom.r.connection_pool.connection_kwargs["socket_timeout"], 12)

    def test_blpop_waits_past_five_seconds_cleanly(self):
        q = RedisQueue("test1", "blpop_over_5s", {}, timeout=6)
        start = time.monotonic()
        items = list(q)
        elapsed = time.monotonic() - start

        self.assertEqual(items, [])
        self.assertGreaterEqual(elapsed, 5.8)
        self.assertLess(elapsed, 8.0)


class TestEndToEndCsvPipeline(unittest.TestCase):
    def setUp(self):
        self.namespace = "test_e2e_csv"
        self.redis_client = redis.Redis(**config['redis_config'])
        self._clean()

    def tearDown(self):
        self._clean()

    def _clean(self):
        for key in self.redis_client.scan_iter(f"{self.namespace}:*"):
            self.redis_client.delete(key)

    def test_scheduler_workers_collector_end_to_end_csv_pipeline(self):
        repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        example_dir = os.path.join(repo_root, "examples", "end_to_end_csv")
        scheduler_script = os.path.join(example_dir, "scheduler.py")
        workers_script = os.path.join(example_dir, "workers.py")
        collector_script = os.path.join(example_dir, "collector.py")
        sample_csv = os.path.join(example_dir, "tasks.csv")

        for path in (scheduler_script, workers_script, collector_script, sample_csv):
            self.assertTrue(os.path.isfile(path), f"Missing example file: {path}")

        with open(sample_csv, mode="r", encoding="utf-8", newline="") as fh:
            expected_rows = list(csv.DictReader(fh))
        self.assertGreaterEqual(len(expected_rows), 10)

        with tempfile.TemporaryDirectory() as out_dir:
            workers_proc = subprocess.Popen(
                [sys.executable, workers_script, "-WORKERS", "4", "-WAIT", "3", "-NAMESPACE", self.namespace],
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
            )
            collector_proc = subprocess.Popen(
                [
                    sys.executable,
                    collector_script,
                    "-OUTPUT_DIR",
                    out_dir,
                    "-BATCH_SIZE",
                    "5",
                    "-WAIT",
                    "3",
                    "-STOP_WHEN_IDLE",
                    "true",
                    "-NAMESPACE",
                    self.namespace,
                ],
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
            )

            try:
                sched_res = subprocess.run(
                    [sys.executable, scheduler_script, "-INPUT_CSV", sample_csv, "-NAMESPACE", self.namespace],
                    capture_output=True,
                    text=True,
                    timeout=15,
                )
                self.assertEqual(sched_res.returncode, 0, sched_res.stdout + sched_res.stderr)

                workers_out, _ = workers_proc.communicate(timeout=20)
                collector_out, _ = collector_proc.communicate(timeout=20)
                self.assertEqual(workers_proc.returncode, 0, workers_out)
                self.assertEqual(collector_proc.returncode, 0, collector_out)
            finally:
                for proc in (workers_proc, collector_proc):
                    if proc.poll() is None:
                        proc.kill()
                        proc.wait()

            batch_files = sorted(glob.glob(os.path.join(out_dir, "results_batch_*.csv")))
            expected_file_count = (len(expected_rows) + 4) // 5
            self.assertEqual(len(batch_files), expected_file_count)

            collected_rows = []
            for batch_file in batch_files:
                with open(batch_file, mode="r", encoding="utf-8", newline="") as fh:
                    rows = list(csv.DictReader(fh))
                    self.assertGreater(len(rows), 0)
                    self.assertLessEqual(len(rows), 5)
                    collected_rows.extend(rows)

            self.assertEqual(len(collected_rows), len(expected_rows))
            self.assertEqual(
                sorted(r["task_id"] for r in collected_rows),
                sorted(r["task_id"] for r in expected_rows),
            )
            self.assertTrue(all(r.get("checksum") and r.get("worker_id") for r in collected_rows))


if __name__ == '__main__':
    unittest.main()
