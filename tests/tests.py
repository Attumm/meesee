import unittest
import time

import redis

from meesee import startapp, RedisQueue

example_config = {
    "namespace": "test",
    "key": "tasks",
    "redis_config": {},
    "maxsize": 1000
}

redis_instance = redis.StrictRedis()

example_config['timeout'] = 1
example_config['maxsize'] = float('inf')


def produce(amount):
    r = RedisQueue(**example_config)
    for i in range(1, amount + 1):
        r.send(i)


def produce_items(items):
    r = RedisQueue(**example_config)
    for i in items:
        r.send(i)


def increment_by_one(item, worker_id, key, r):
    r.r.incr(key)


def append_worker_id(item, worker_id, key, r):
    r.r.lpush(key, worker_id)


def incr_and_append_worker_id(item, worker_id, key, r):
    key_amount = 'test:amount'
    key_worker_id = 'test:workerids'
    time.sleep(0.005)
    increment_by_one(item, worker_id, key_amount, r)
    append_worker_id(item, worker_id, key_worker_id, r)


class TestAmounts(unittest.TestCase):

    def tearDown(self):
        keys_to_remove = ['test:amount', 'test:workerids']
        redis_instance.delete(*keys_to_remove)

    def test_incr_key_equals_produces_single_worker(self):
        expected = 100
        produce(expected)

        key = 'test:amount'
        kwargs = {'key': key, 'r': RedisQueue}
        init_kwargs = {'r': example_config}

        startapp(increment_by_one, workers=1, config=example_config, func_kwargs=kwargs, init_kwargs=init_kwargs)

        result = int(redis_instance.get(key))
        self.assertEqual(result, expected)

    def test_incr_key_equals_produces_five_workers(self):
        expected = 100
        produce(expected)

        key = 'test:amount'
        kwargs = {'key': key, 'r': RedisQueue}
        init_kwargs = {'r': example_config}

        startapp(increment_by_one, workers=5, config=example_config, func_kwargs=kwargs, init_kwargs=init_kwargs)

        result = int(redis_instance.get(key))
        self.assertEqual(result, expected)

    def test_incr_key_equals_produces_multiple_workers(self):
        expected = 123
        produce(expected)

        key = 'test:amount'
        kwargs = {'key': key, 'r': RedisQueue}
        init_kwargs = {'r': example_config}

        startapp(increment_by_one, workers=7, config=example_config, func_kwargs=kwargs, init_kwargs=init_kwargs)

        result = int(redis_instance.get(key))
        self.assertEqual(result, expected)

    def test_all_workers_are_present(self):
        expected = 268
        expected_workers_amount = 5
        expected_workers = {i for i in range(1, expected_workers_amount + 1)}

        produce(expected)

        key = 'test:amount'
        key_workerids = 'test:workerids'
        kwargs = {'key': key, 'r': RedisQueue}
        init_kwargs = {'r': example_config}

        startapp(incr_and_append_worker_id, workers=expected_workers_amount, config=example_config, func_kwargs=kwargs, init_kwargs=init_kwargs)

        result = int(redis_instance.get(key))
        self.assertEqual(result, expected)

        result_workers = redis_instance.lrange(key_workerids, 0, -1)
        result_workers_set = {int(i) for i in sorted(result_workers)}

        self.assertEqual(result_workers_set, expected_workers)


def append_item(item, worker_id, key, r, test_result_key):
    r.r.lpush(test_result_key, item)


class TestReceivedItemsEqualsSendItems(unittest.TestCase):

    def tearDown(self):
        keys_to_remove = ['test:items', 'test:result']
        redis_instance.delete(*keys_to_remove)

    def test_items_send_are_handled_single_worker(self):
        expected = ['1', '2', '3']
        produce_items(expected)

        key = 'test:items'
        result_key = 'test:result'
        kwargs = {'key': key, 'r': RedisQueue, 'test_result_key': result_key}
        init_kwargs = {'r': example_config}

        startapp(append_item, workers=5, config=example_config, func_kwargs=kwargs, init_kwargs=init_kwargs)

        result = [i.decode('utf-8') for i in redis_instance.lrange(result_key, 0, -1)]
        self.assertEqual(sorted(result), sorted(expected))

    def test_items_send_are_handled_multiple_worker(self):
        expected = ['1', '2', '3']
        produce_items(expected)

        key = 'test:items'
        result_key = 'test:result'
        kwargs = {'key': key, 'r': RedisQueue, 'test_result_key': result_key}
        init_kwargs = {'r': example_config}

        startapp(append_item, workers=5, config=example_config, func_kwargs=kwargs, init_kwargs=init_kwargs)

        result = [i.decode('utf-8') for i in redis_instance.lrange(result_key, 0, -1)]
        self.assertEqual(sorted(result), sorted(expected))


def sysexit(item, *args):
    if item == 'still_worked_on':
        time.sleep(0.1)
        raise SystemExit


class TestOSSignal(unittest.TestCase):

    def tearDown(self):
        list_key = '{}:{}'.format(example_config['namespace'], example_config['key'])
        keys_to_remove = ['test:items', 'test:result', list_key]
        redis_instance.delete(*keys_to_remove)

    def test_handle_sys(self):
        items = ['1', '2', 'still_worked_on']
        produce_items(items)
        list_key = '{}:{}'.format(example_config['namespace'], example_config['key'])

        startapp(sysexit, workers=5, config=example_config)

        result = [i.decode('utf-8') for i in redis_instance.lrange(list_key, 0, -1)]
        self.assertEqual(result, ['still_worked_on'])


class StatefulWorkerResource:
    _generation = 0

    def __init__(self, namespace):
        StatefulWorkerResource._generation += 1
        self.generation = StatefulWorkerResource._generation
        self.namespace = namespace
        self.r = redis.StrictRedis()


def slow_or_fast_task(item, worker_id):
    if item == 'slow':
        time.sleep(0.8)
    else:
        time.sleep(0.02)
    redis_instance.rpush('test:fairness_order', item)


def stateful_healing_task(item, worker_id, resource):
    if item == 'crash':
        resource.r.rpush('{}:generations'.format(resource.namespace), 'crash:{}'.format(resource.generation))
        raise RuntimeError('simulated connection drop')
    if item == 'stop':
        raise SystemExit
    resource.r.rpush('{}:generations'.format(resource.namespace), '{}:{}'.format(item, resource.generation))


def poison_pill_task(item, worker_id):
    if item == 'poison':
        raise ValueError('corrupt payload')
    if item == 'stop':
        raise SystemExit
    redis_instance.rpush('test:poison_ok', item)


def route_to_dlq(item, exc, r_queue, worker_id):
    if item is not None:
        r_queue.send_to('dlq', item)


def head_of_line_sysexit(item, worker_id):
    if item == 'completed_first':
        redis_instance.rpush('test:hol_done', item)
        return
    if item == 'interrupted_second':
        raise SystemExit


class TestMissionCriticalGuarantees(unittest.TestCase):

    def setUp(self):
        self._clean()

    def tearDown(self):
        self._clean()

    def _clean(self):
        for key in redis_instance.scan_iter('test:*'):
            redis_instance.delete(key)

    def test_prefetch_one_prevents_head_of_line_starvation(self):
        cfg = {
            "namespace": "test",
            "key": "fairness_q",
            "redis_config": {},
            "timeout": 1,
        }
        q = RedisQueue(**cfg)
        for item in ['slow', 'fast1', 'fast2', 'fast3', 'fast4']:
            q.send(item)

        startapp(slow_or_fast_task, workers=2, config=cfg)

        order = [i.decode('utf-8') for i in redis_instance.lrange('test:fairness_order', 0, -1)]
        self.assertEqual(len(order), 5)
        self.assertEqual(order[-1], 'slow')
        self.assertEqual(redis_instance.exists('test:fairness_q'), 0)

    def test_init_kwargs_rebuilds_stateful_resource_after_exception(self):
        cfg = {
            "namespace": "test",
            "key": "heal_q",
            "redis_config": {},
        }
        q = RedisQueue(**cfg)
        for item in ['crash', 'recovered', 'stop']:
            q.send(item)

        startapp(
            stateful_healing_task,
            func_kwargs={'resource': StatefulWorkerResource},
            init_kwargs={'resource': {'namespace': 'test'}},
            workers=1,
            config=cfg,
        )

        events = [i.decode('utf-8') for i in redis_instance.lrange('test:generations', 0, -1)]
        self.assertEqual(events, ['crash:1', 'recovered:2'])

    def test_poison_pill_isolated_to_dlq_without_stopping_daemon_worker(self):
        cfg = {
            "namespace": "test",
            "key": "poison_q",
            "redis_config": {},
        }
        q = RedisQueue(**cfg)
        for item in ['good1', 'poison', 'good2', 'stop']:
            q.send(item)

        startapp(poison_pill_task, workers=1, config=cfg, on_failure_func=route_to_dlq)

        ok_items = [i.decode('utf-8') for i in redis_instance.lrange('test:poison_ok', 0, -1)]
        dlq_items = [i.decode('utf-8') for i in redis_instance.lrange('test:dlq', 0, -1)]
        self.assertEqual(ok_items, ['good1', 'good2'])
        self.assertEqual(dlq_items, ['poison'])

    def test_signal_rescues_inflight_item_to_head_without_duplicating_completed(self):
        cfg = {
            "namespace": "test",
            "key": "hol_q",
            "redis_config": {},
        }
        q = RedisQueue(**cfg)
        for item in ['completed_first', 'interrupted_second', 'waiting_third']:
            q.send(item)

        startapp(head_of_line_sysexit, workers=1, config=cfg)

        done = [i.decode('utf-8') for i in redis_instance.lrange('test:hol_done', 0, -1)]
        remaining = [i.decode('utf-8') for i in redis_instance.lrange('test:hol_q', 0, -1)]
        self.assertEqual(done, ['completed_first'])
        self.assertEqual(remaining, ['interrupted_second', 'waiting_third'])


if __name__ == '__main__':
    unittest.main()
