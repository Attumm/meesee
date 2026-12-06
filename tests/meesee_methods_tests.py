import json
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


if __name__ == '__main__':
    unittest.main()
