import datetime
import os
import signal
import sys
import threading
import time
import unittest
from collections.abc import Iterator
from contextlib import contextmanager
from time import sleep
from typing import Any
from unittest.case import skipIf
from uuid import uuid4

from umadb import (
    AppendCondition,
    Event,
    IntegrityError,
    Query,
    QueryItem,
    SequencedEvent,
    TrackingInfo,
    TransportError,
    cancel_all_stream_responses,
    CancelledByUserError,
    ServingStatus,
    Client,
    CancelledByServerError,
    ServerInfo,
)
from umadb.testing import umadb_client, umadb_server_url, umadb_server


class TestUmaDbClient(unittest.TestCase):
    def setUp(self) -> None:
        self.client = self.enterContext(umadb_client())

    def _generate_tagged_event(self, tag: str) -> Event:
        return Event(
            uuid=uuid4(),
            event_type="OrderCreated",
            data=b"12345",
            tags=[tag],
        )

    def _generate_tag(self) -> str:
        return "foo" + str(uuid4()) + ":" + "bar"

    def test_fail_to_connect(self) -> None:
        with self.assertRaises(TransportError) as ctx:
            Client("http://127.0.0.1:55555")
        # The error message should include the underlying cause, not just
        # "transport error".
        self.assertIn("tcp connect error", str(ctx.exception).lower())

    def test_client_url_and_repr(self) -> None:
        self.assertIsInstance(self.client.url, str)
        self.assertIn("http://127.0.0.1", self.client.url)
        self.assertIn(self.client.url, repr(self.client))

    @skipIf(sys.platform == "win32", reason="Cannot interrupt Windows process like POSIX")
    def test_interrupt_stream_response_on_main_thread_next(self) -> None:
        subscription = self.client.subscribe(query=Query([QueryItem(tags=[str(uuid4())])]))

        def send_sigint_after_one_second() -> None:
            time.sleep(1)
            os.kill(os.getpid(), signal.SIGINT)

        sigint_thread = threading.Thread(target=send_sigint_after_one_second)
        sigint_thread.start()

        with self.assertRaises(KeyboardInterrupt):
            next(subscription)

    @skipIf(sys.platform == "win32", reason="Cannot interrupt Windows process like POSIX")
    def test_interrupt_stream_response_on_main_thread_next_batch(self) -> None:
        subscription = self.client.subscribe(query=Query([QueryItem(tags=[str(uuid4())])]))

        def send_sigint_after_one_second() -> None:
            time.sleep(1)
            os.kill(os.getpid(), signal.SIGINT)

        sigint_thread = threading.Thread(target=send_sigint_after_one_second)
        sigint_thread.start()

        with self.assertRaises(KeyboardInterrupt):
            subscription.next_batch()

    def test_cancel_all_stream_responses_after_one_second_with_subscription_next_on_main_thread(self) -> None:
        subscription = self.client.subscribe(query=Query([QueryItem(tags=[str(uuid4())])]))

        def cancel_all_after_one_second() -> None:
            time.sleep(1)
            cancel_all_stream_responses()

        thread = threading.Thread(target=cancel_all_after_one_second)
        thread.start()

        with self.assertRaises(CancelledByUserError):
            next(subscription)

    def test_cancel_all_stream_responses_after_one_second_with_subscription_next_on_daemon_thread(self) -> None:
        subscription1 = self.client.subscribe(query=Query([QueryItem(tags=[str(uuid4())])]))

        subscription_thread_errors = []

        def cancel_all_after_one_second() -> None:
            time.sleep(1)
            cancel_all_stream_responses()

        def block_on_subscription() -> None:
            subscription2 = self.client.subscribe(
                query=Query([QueryItem(tags=[str(uuid4())])])
            )
            try:
                next(subscription2)
            except BaseException as e:
                subscription_thread_errors.append(e)

        stopper_thread = threading.Thread(target=cancel_all_after_one_second)
        stopper_thread.start()

        subscription_thread = threading.Thread(target=block_on_subscription)
        subscription_thread.start()

        with self.assertRaises(CancelledByUserError):
            next(subscription1)

        subscription_thread.join(timeout=3)
        self.assertFalse(subscription_thread.is_alive())

        self.assertEqual(len(subscription_thread_errors), 1)
        self.assertIsInstance(subscription_thread_errors[0], CancelledByUserError)

    def test_cancel_subscription_after_one_second(self) -> None:
        subscription = self.client.subscribe(query=Query([QueryItem(tags=[str(uuid4())])]))

        def cancel_after_one_second() -> None:
            time.sleep(1)
            subscription.cancel()

        thread = threading.Thread(target=cancel_after_one_second)
        thread.start()

        with self.assertRaises(CancelledByUserError):
            next(subscription)

    @skipIf(sys.platform == "win32", reason="Cannot interrupt Windows process like POSIX")
    def test_sigint_handler_cancels_all_stream_responses_does_not_raise_keyboard_interrupt(self) -> None:
        subscription = self.client.subscribe(query=Query([QueryItem(tags=[str(uuid4())])]))

        def sigint_handler(*args: Any) -> None:
            # print("Handling sigint")
            cancel_all_stream_responses()

        original_handler = signal.signal(signal.SIGINT, sigint_handler)

        def send_sigint_after_one_second() -> None:
            time.sleep(1)
#             print("Sending sigint")
            os.kill(os.getpid(), signal.SIGINT)

        sigint_thread = threading.Thread(target=send_sigint_after_one_second)
        sigint_thread.start()

        try:
            with self.assertRaises(CancelledByUserError):
                next(subscription)
        finally:
            sigint_thread.join()
            signal.signal(signal.SIGINT, original_handler)

    @skipIf(sys.platform == "win32", reason="Cannot interrupt Windows process like POSIX")
    def test_sigint_handler_cancels_all_stream_responses_does_raise_keyboard_interrupt(self) -> None:
        subscription = self.client.subscribe(query=Query([QueryItem(tags=[str(uuid4())])]))

        def sigint_handler(*args: Any) -> None:
            # print("Handling sigint")
            cancel_all_stream_responses()
            raise KeyboardInterrupt

        original_handler = signal.signal(signal.SIGINT, sigint_handler)

        def send_sigint_after_one_second() -> None:
            time.sleep(1)
#             print("Sending sigint")
            os.kill(os.getpid(), signal.SIGINT)

        sigint_thread = threading.Thread(target=send_sigint_after_one_second)
        sigint_thread.start()

        try:
            with self.assertRaises(KeyboardInterrupt):
                next(subscription)
        finally:
            sigint_thread.join()
            signal.signal(signal.SIGINT, original_handler)

    @skipIf(sys.platform == "win32", reason="Cannot interrupt Windows process like POSIX")
    def test_default_python_sigint_handler_with_threaded_stream_responses(self) -> None:
        def kill_after_one_second() -> None:
            time.sleep(1)
            os.kill(os.getpid(), signal.SIGINT)

        subscription_errors = []

        def block_on_subscription() -> None:
            subscription2 = self.client.subscribe(
                query=Query([QueryItem(tags=[str(uuid4())])])
            )
            try:
                next(subscription2)
            except BaseException as e:
                subscription_errors.append(e)

        subscription_thread = threading.Thread(target=block_on_subscription)
        subscription_thread.start()

        killer_thread = threading.Thread(target=kill_after_one_second)
        killer_thread.start()

        try:
            with self.assertRaises(KeyboardInterrupt):
                try:
                    while True:
                        time.sleep(0.05)
                finally:
                    killer_thread.join()
        finally:
            subscription_thread.join(timeout=1)
            self.assertFalse(subscription_thread.is_alive())
            self.assertEqual(len(subscription_errors), 1)
            self.assertIsInstance(subscription_errors[0], CancelledByUserError)

    def test_client_context_manager_auto_cancels_threaded_stream_response(self) -> None:
        subscription_errors = []

        with Client(self.client.url) as client:

            def block_on_subscription() -> None:
                subscription = client.subscribe(
                    query=Query([QueryItem(tags=[str(uuid4())])])
                )
                print("Calling next(subscription)")
                try:
                    next(subscription)
                except BaseException as e:
                    subscription_errors.append(e)

            subscription_thread = threading.Thread(target=block_on_subscription)
            subscription_thread.start()

            # All subscription to start, and register etc.
            time.sleep(1)

        try:
            subscription_thread.join(timeout=1)
            self.assertFalse(subscription_thread.is_alive())
            self.assertEqual(len(subscription_errors), 1)
            self.assertIsInstance(subscription_errors[0], CancelledByUserError)
        finally:
            cancel_all_stream_responses()
            subscription_thread.join(timeout=1)
            self.assertFalse(subscription_thread.is_alive())

    def test_client_context_manager_auto_stops_threaded_read_response_before_fetch_batch(self) -> None:
        with Client(self.client.url) as client:

            tag1 = self._generate_tag()
            client.append(
                events=[
                    self._generate_tagged_event(tag1),
                    self._generate_tagged_event(tag1),
                ],
                condition=AppendCondition(
                    fail_if_events_match=Query(
                        items=[
                            QueryItem(
                                tags=[tag1],
                                types=["OrderCreated"],
                            )
                        ]
                    ),
                    after=0,
                ),
            )

            # Just check we have something to read.
            read_response = client.read(
                query=Query([QueryItem(tags=[tag1])])
            )
            next(read_response)

            del(read_response)

            read_response = client.read(
                query=Query([QueryItem(tags=[tag1])])
            )

        # After exiting, check the read response just stops.
        with self.assertRaises(CancelledByUserError):
            next(read_response)

    def test_client_context_manager_auto_stops_threaded_read_response_after_fetch_batch(self) -> None:
        with Client(self.client.url) as client:

            tag1 = self._generate_tag()
            client.append(
                events=[
                    self._generate_tagged_event(tag1),
                    self._generate_tagged_event(tag1),
                ],
                condition=AppendCondition(
                    fail_if_events_match=Query(
                        items=[
                            QueryItem(
                                tags=[tag1],
                                types=["OrderCreated"],
                            )
                        ]
                    ),
                    after=0,
                ),
            )

            read_response = client.read(
                query=Query([QueryItem(tags=[tag1])])
            )
            # This loads a batch.
            next(read_response)


        # After exiting, check the read response just stops.
        with self.assertRaises(CancelledByUserError):
            next(read_response)

    def test_client_del_auto_stops_threaded_stream_responses(self) -> None:
        client = Client(self.client.url)

        subscription_errors = []

        def block_on_subscription() -> None:
            subscription = client.subscribe(
                query=Query([QueryItem(tags=[str(uuid4())])])
            )
            try:
                next(subscription)
            except BaseException as e:
                subscription_errors.append(e)

        subscription_thread = threading.Thread(target=block_on_subscription)
        subscription_thread.start()

        # All subscription to start, and register etc.
        time.sleep(1)

        del client

        try:
            subscription_thread.join(timeout=1)
            self.assertFalse(subscription_thread.is_alive())
            self.assertEqual(len(subscription_errors), 1)
            self.assertIsInstance(subscription_errors[0], CancelledByUserError)
        finally:
            cancel_all_stream_responses()
            subscription_thread.join(timeout=1)
            self.assertFalse(subscription_thread.is_alive())

    # @skipIf("TEST_BENCHMARK_NUM_ITERS" not in os.environ, "Don't mess up the tags")
    def test_benchmark_dcb_append(self) -> None:
        # Just for comparison with Axon Server.
        print()
        num_iters = int(os.environ.get("TEST_BENCHMARK_NUM_ITERS", 3))
        for i in range(num_iters):
            start = datetime.datetime.now()
            num_per_iter = 1000
            for j in range(num_per_iter):
                tag1 = self._generate_tag()
                self.client.append(
                    events=[self._generate_tagged_event(tag1)],
                    condition=AppendCondition(
                        fail_if_events_match=Query(
                            items=[
                                QueryItem(
                                    tags=[tag1],
                                    types=["OrderCreated"],
                                )
                            ]
                        ),
                        after=0,
                    ),
                )
            duration = datetime.datetime.now() - start
            rate = num_per_iter / duration.total_seconds()
            print(f"After {(i + 1) * num_per_iter:} events, rate: {rate:.0f} events/s")

    def test_event_too_large_for_page_size_raises_value_error(self) -> None:
        events = [
            Event(
                event_type="X" * 5000,
                data=b'',
            ),
        ]
        with self.assertRaises(ValueError) as cm:
            self.client.append(events)

        self.assertEqual("invalid argument: event too large for page size", str(cm.exception))

    def test_cancel_subscription_from_another_thread_is_fast(self) -> None:
        subscription = self.client.subscribe(query=Query([QueryItem(tags=[str(uuid4())])]))

        started = threading.Event()
        subscription_errors: list[BaseException] = []

        def run_projection() -> None:
            started.set()
            try:
                for _ in subscription:
                    pass
            except BaseException as exc:
                subscription_errors.append(exc)

        thread = threading.Thread(target=run_projection)
        thread.start()

        self.assertTrue(started.wait(timeout=1.0))
        # Let the projection thread enter `__next__` and hold `inner.lock()` across a few polls
        time.sleep(0.15)

        t0 = time.monotonic()
        subscription.cancel()
        cancel_duration = time.monotonic() - t0

        thread.join(timeout=1.0)
        total_duration = time.monotonic() - t0

        self.assertFalse(thread.is_alive())
        self.assertEqual(len(subscription_errors), 1)
        self.assertIsInstance(subscription_errors[0], CancelledByUserError)
        self.assertLess(
            cancel_duration,
            0.02,
            f"subscription.cancel() blocked for {cancel_duration:.3f}s",
        )
        self.assertLess(
            total_duration,
            0.05,
            f"Projection thread took {total_duration:.3f}s to exit after cancel()",
        )

class TestBasicUsage(unittest.TestCase):
    """Tests mirroring ``umadb-python/examples/basic_usage.py``.

    The UmaDB server is shared and persists across every test (it is started
    once by the ``test-umadb-python-unittests`` Makefile target), so each test
    isolates the events it cares about by tagging them with a value that is
    unique to that test run. Reads are then filtered on that unique tag.
    """

    def setUp(self) -> None:
        self.client = self.enterContext(umadb_client())
        # TODO: This 'run_tag' is not necessary when using unique client and server fixtures per test:
        # A tag unique to this test invocation, used to isolate the events this
        # test appends from anything else already present on the shared server.
        self.run_tag = "basic-usage:" + str(uuid4())

    def _query(self) -> Query:
        return Query(items=[QueryItem(tags=[self.run_tag])])

    def test_get_server_info(self) -> None:
        server_info = self.client.get_server_info()
        assert isinstance(server_info, ServerInfo)
        self.assertEqual(server_info.version, "0.8.7")
        self.assertEqual(server_info.protocol_version, 2)
        self.assertEqual("ServerInfo(version='0.8.7', protocol_version=2)", repr(server_info))

    def test_head_returns_optional_int(self) -> None:
        head = self.client.head()
        self.assertTrue(head is None or isinstance(head, int))

    def test_head_advances_after_append(self) -> None:
        position = _append_sample_events(self.client, self.run_tag)
        self.assertIsInstance(position, int)
        head = self.client.head()
        self.assertIsNotNone(head)
        assert head is not None
        self.assertGreaterEqual(head, position)

    def test_append_and_read_all_for_run(self) -> None:
        _append_sample_events(self.client, self.run_tag)
        response = self.client.read(query=self._query())
        events = list(response)
        self.assertEqual(len(events), 3)
        for seq_event in events:
            self.assertIsInstance(seq_event, SequencedEvent)
            self.assertIn(self.run_tag, seq_event.event.tags)
        self.assertEqual(
            [se.event.event_type for se in events],
            ["UserCreated", "UserUpdated", "OrderCreated"],
        )

    def test_read_response_head(self) -> None:
        _append_sample_events(self.client, self.run_tag)
        response = self.client.read(query=self._query())
        head = response.head()
        self.assertTrue(head is None or isinstance(head, int))
        # Consuming the events should not raise and head remains accessible.
        list(response)
        self.assertTrue(response.head() is None or isinstance(response.head(), int))

    def test_event_metadata_round_trip(self) -> None:
        correlation_id = str(uuid4())
        self.client.append(
            [
                Event(
                    event_type="UserCreated",
                    data=b"{}",
                    tags=[self.run_tag],
                    metadata={"source": "basic_usage", "correlation_id": correlation_id},
                )
            ]
        )
        events = list(self.client.read(query=self._query()))
        self.assertEqual(len(events), 1)
        metadata = events[0].event.metadata
        self.assertEqual(metadata["source"], "basic_usage")
        self.assertEqual(metadata["correlation_id"], correlation_id)

    def test_read_with_query_filter_by_tags(self) -> None:
        _append_sample_events(self.client, self.run_tag)
        query = Query(items=[QueryItem(tags=["user", self.run_tag])])
        events = list(self.client.read(query=query))
        # Only UserCreated and UserUpdated carry the "user" tag.
        self.assertEqual(len(events), 2)
        self.assertEqual(
            [se.event.event_type for se in events],
            ["UserCreated", "UserUpdated"],
        )

    def test_read_with_multiple_filters_or_logic(self) -> None:
        _append_sample_events(self.client, self.run_tag)
        query = Query(
            items=[
                QueryItem(types=["UserCreated"], tags=[self.run_tag]),
                QueryItem(types=["OrderCreated"], tags=[self.run_tag]),
            ]
        )
        events = list(self.client.read(query=query))
        self.assertEqual(
            [se.event.event_type for se in events],
            ["UserCreated", "OrderCreated"],
        )

    def test_read_with_limit_forwards(self) -> None:
        _append_sample_events(self.client, self.run_tag)
        events = list(self.client.read(query=self._query(), limit=2))
        self.assertEqual(len(events), 2)
        self.assertEqual(
            [se.event.event_type for se in events],
            ["UserCreated", "UserUpdated"],
        )

    def test_read_with_limit_backwards(self) -> None:
        _append_sample_events(self.client, self.run_tag)
        events = list(self.client.read(query=self._query(), limit=2, backwards=True))
        self.assertEqual(len(events), 2)
        # Reading backwards yields the most recent events first.
        self.assertEqual(
            [se.event.event_type for se in events],
            ["OrderCreated", "UserUpdated"],
        )

    def test_read_backwards_without_limit(self) -> None:
        _append_sample_events(self.client, self.run_tag)
        events = list(self.client.read(query=self._query(), backwards=True))
        self.assertEqual(
            [se.event.event_type for se in events],
            ["OrderCreated", "UserUpdated", "UserCreated"],
        )
        positions = [se.position for se in events]
        self.assertEqual(positions, sorted(positions, reverse=True))

    def test_read_forwards_positions_ascending(self) -> None:
        _append_sample_events(self.client, self.run_tag)
        events = list(self.client.read(query=self._query()))
        positions = [se.position for se in events]
        self.assertEqual(positions, sorted(positions))

    def test_collect_with_head(self) -> None:
        _append_sample_events(self.client, self.run_tag)
        response = self.client.read(query=self._query())
        events, head = response.collect_with_head()
        self.assertEqual(len(events), 3)
        self.assertTrue(head is None or isinstance(head, int))

    def test_next_batch(self) -> None:
        _append_sample_events(self.client, self.run_tag)
        response = self.client.read(query=self._query())
        collected = []
        while True:
            batch = response.next_batch()
            if not batch:
                break
            collected.extend(batch)
        self.assertEqual(len(collected), 3)

    def test_conditional_append_fails_on_match(self) -> None:
        _append_sample_events(self.client, self.run_tag)
        fail_query = Query(
            items=[QueryItem(types=["UserCreated"], tags=["user:123", self.run_tag])]
        )
        condition = AppendCondition(fail_if_events_match=fail_query)
        duplicate_event = Event(
            event_type="UserCreated",
            data=b'{"user_id": "123", "name": "Alice Again"}',
            tags=["user", "user:123", self.run_tag],
        )
        with self.assertRaises(IntegrityError):
            self.client.append([duplicate_event], condition=condition)

    def test_conditional_append_succeeds_for_new_user(self) -> None:
        new_user_tag = str(uuid4())
        new_user_event = Event(
            event_type="UserCreated",
            data=b'{"user_id": "456", "name": "Bob"}',
            tags=["user", new_user_tag, self.run_tag],
        )
        fail_query = Query(
            items=[QueryItem(types=["UserCreated"], tags=[new_user_tag])]
        )
        condition = AppendCondition(fail_if_events_match=fail_query)
        position = self.client.append([new_user_event], condition=condition)
        self.assertIsInstance(position, int)

    def test_get_tracking_info_unknown_source(self) -> None:
        self.assertIsNone(self.client.get_tracking_info("not-a-source:" + str(uuid4())))

    def test_tracking_info_round_trip(self) -> None:
        tracking_source = "example-source:" + str(uuid4())
        pos_before = self.client.get_tracking_info(tracking_source)
        self.assertIsNone(pos_before)

        tracking_info = TrackingInfo(tracking_source, (pos_before or 0) + 1)
        self.assertEqual(tracking_info.source, tracking_source)
        self.assertEqual(tracking_info.position, 1)

        tag = f"tracking-demo-{uuid4()}"
        events = [
            Event(
                event_type="UpstreamCommitted",
                data=b"{}",
                tags=[tag, self.run_tag],
            )
        ]
        self.client.append(events, tracking_info=tracking_info)

        pos_after = self.client.get_tracking_info(tracking_source)
        self.assertEqual(pos_after, tracking_info.position)

        sequenced_events = list(self.client.read(Query(items=[QueryItem(tags=[tag])])))
        self.assertEqual(len(sequenced_events), 1)
        self.assertTrue(sequenced_events[0].tracking_info)


    def test_check_health_overall(self) -> None:
        status = self.client.check_health()
        self.assertEqual(status, ServingStatus.SERVING)

    def test_check_health_named_service(self) -> None:
        status = self.client.check_health("umadb.v1.DCB")
        self.assertEqual(status, ServingStatus.SERVING)

    def test_watch_health_overall(self) -> None:
        watch = self.client.watch_health()
        status = next(watch)
        self.assertEqual(status, ServingStatus.SERVING)
        watch.cancel()

    def test_tracking_info_duplicate_position_fails(self) -> None:
        tracking_source = "example-source:" + str(uuid4())
        tracking_info = TrackingInfo(tracking_source, 1)
        events = [
            Event(
                event_type="UpstreamCommitted",
                data=b"{}",
                tags=["tracking-demo", self.run_tag],
            )
        ]
        self.client.append(events, tracking_info=tracking_info)
        self.assertEqual(self.client.get_tracking_info(tracking_source), 1)

        with self.assertRaises(IntegrityError):
            self.client.append(events, tracking_info=tracking_info)

    def test_read_cancel(self) -> None:
        _append_sample_events(self.client, self.run_tag)
        events = self.client.read()
        next(events)
        events.cancel()
        with self.assertRaises(CancelledByUserError):
            next(events)

        # Check we get a clean exit when read response is fully consumed.
        events = self.client.read()
        try:
            while True:
                next(events)
        except StopIteration:
            pass
        events.cancel()
        with self.assertRaises(StopIteration):
            next(events)

    def test_subscription_cancel(self) -> None:
        _append_sample_events(self.client, self.run_tag)
        subscription = self.client.subscribe()
        next(subscription)
        subscription.cancel()
        with self.assertRaises(CancelledByUserError):
            next(subscription)

    def test_health_watch_cancel(self) -> None:
        health_watch = self.client.watch_health()
        next(health_watch)
        health_watch.cancel()
        with self.assertRaises(CancelledByUserError):
            next(health_watch)

    def test_read_context_manager(self) -> None:
        _append_sample_events(self.client, self.run_tag)
        with self.client.read() as events:
            next(events)

        with self.assertRaises(CancelledByUserError):
            next(events)

        # Check we get a clean exit when read response is fully consumed.
        with self.client.read() as events:
            try:
                while True:
                    next(events)
            except StopIteration:
                pass

        with self.assertRaises(StopIteration):
            next(events)


    def test_subscription_context_manager(self) -> None:
        _append_sample_events(self.client, self.run_tag)
        with self.client.subscribe() as subscription:
            next(subscription)

        with self.assertRaises(CancelledByUserError):
            next(subscription)

    def test_health_watch_context_manager(self) -> None:
        with self.client.watch_health() as health_watch:
            next(health_watch)

        with self.assertRaises(CancelledByUserError):
            next(health_watch)



class TestHealthCheckServerShutdown(unittest.TestCase):
    """Tests that verify health check behaviour after the server is shut down."""

    def test_check_health_after_server_exit(self) -> None:
        with umadb_server_url() as url:
            client = Client(url)
            self.assertEqual(client.check_health(), ServingStatus.SERVING)

        with self.assertRaises(TransportError):
            client.check_health()

    def test_next_health_watch_after_server_exit(self) -> None:
        with umadb_server_url() as url:
            client = Client(url)
            watch = client.watch_health()
            self.assertEqual(next(watch), ServingStatus.SERVING)

        # After graceful shutdown, the stream yields NOT_SERVING then ends.
        self.assertEqual(next(watch), ServingStatus.NOT_SERVING)
        with self.assertRaises(StopIteration):
            next(watch)

    def test_next_health_watch_after_server_kill(self) -> None:
        with umadb_server() as server:
            with Client(server.url) as client:
                watch = client.watch_health()

                # Wait for the server to be running.
                self.assertEqual(next(watch), ServingStatus.SERVING)

                # Kill the server.
                server.process.kill()
                # proc.wait(timeout=3)

                # After a hard kill the connection is severed abruptly,
                # so the watch stream should raise TransportError.
                with self.assertRaises(TransportError):
                    next(watch)


@contextmanager
def max_message_bytes(size: int) -> Iterator[None]:
    os.environ["UMADB_MAX_MESSAGE_BYTES"] = str(size)
    yield None
    del os.environ["UMADB_MAX_MESSAGE_BYTES"]

@contextmanager
def connection_window_bytes(size: int) -> Iterator[None]:
    os.environ["UMADB_CONNECTION_WINDOW_BYTES"] = str(size)
    yield None
    del os.environ["UMADB_CONNECTION_WINDOW_BYTES"]

@contextmanager
def stream_response_channel_depth(size: int) -> Iterator[None]:
    os.environ["UMADB_STREAM_RESPONSE_CHANNEL_DEPTH"] = str(size)
    yield None
    del os.environ["UMADB_STREAM_RESPONSE_CHANNEL_DEPTH"]


class TestReadResponseServerShutdown(unittest.TestCase):
    """Tests that verify read response behaviour after the server is shut down."""

    def test_read_response_after_server_exit_big_window_fast_interrupt_expect_cancelled_by_server(self) -> None:
        with (
            max_message_bytes(1000),
            connection_window_bytes(1000000),
            stream_response_channel_depth(1),
            umadb_server_url() as url,
        ):
            client = Client(url, batch_size=1)
            for _ in range(100):
                _append_sample_events(client, str(uuid4()))
            events = client.read()
            # Quickly interrupt the server while it is
            # trying to complete the read request, which
            # causes the server to send a cancelled error.

        # Expect to receive a cancelled error whilst consuming the read response.
        with self.assertRaises(CancelledByServerError):
            while True:
                next(events)

    def test_read_response_after_server_exit_big_window_delayed_interrupt_expect_stop_iteration(self) -> None:
        with (
            max_message_bytes(10000),
            connection_window_bytes(1000000),
            stream_response_channel_depth(1),
            umadb_server_url() as url,
        ):
            client = Client(url, batch_size=1000)
            for _ in range(3):
                _append_sample_events(client, str(uuid4()))
            events = client.read()

            # Time for server to send. Because the server can
            # send everything into the client's connection window,
            # the server finishes the read response before shutting down.
            sleep(1)

        # Expect client receives everything because the window gets everything.
        received = []
        with self.assertRaises(StopIteration):
            while True:
                received.append(next(events))
        self.assertEqual(len(received), 3 * 3)

    def test_read_response_after_server_exit_small_window_enough_time_to_send_expect_transport_error(self) -> None:
        with (
            max_message_bytes(500),
            connection_window_bytes(500),
            stream_response_channel_depth(1),
            umadb_server_url() as url,
        ):
            client = Client(url, batch_size=6)
            for _ in range(10):
                _append_sample_events(client, str(uuid4()))
            events = client.read()
            # Time for server to fill client's connection window,
            # which means the server cannot send a cancelled error,
            # and will get blocked on sending the full read response.
            sleep(1)

        # Expect a transport error because server can't drain connection
        # and so hits graceful shutdown timeout, which breaks the connection.
        with self.assertRaises(TransportError):
            while True:
                next(events)

    def test_read_response_after_server_kill_small_window_enough_time_to_send_expect_transport_error(self) -> None:
        with (
            max_message_bytes(500),
            connection_window_bytes(500),
            stream_response_channel_depth(1),
            umadb_server() as server,
        ):
            client = Client(server.url, batch_size=6)
            for _ in range(10):
                _append_sample_events(client, str(uuid4()))
            events = client.read()
            # Kill the server
            server.process.kill()
            server.process.wait(timeout=5)

        # Expect a transport error because connection is severed by the OS.
        with self.assertRaises(TransportError):
            while True:
                next(events)


class TestSubscriptionServerShutdown(unittest.TestCase):
    """Tests that verify subscription behaviour after the server is shut down."""

    def test_subscription_after_server_exit_big_window_fast_interrupt_expect_cancelled_by_server(self) -> None:
        with (
            max_message_bytes(1000),
            connection_window_bytes(1000000),
            stream_response_channel_depth(1),
            umadb_server_url() as url,
        ):
            client = Client(url, batch_size=1)
            for _ in range(100):
                _append_sample_events(client, str(uuid4()))
            events = client.subscribe()
            # Quickly interrupt the server while it is
            # trying to complete the read request, which
            # causes the server to send a cancelled error.

        # Expect to receive a cancelled error whilst consuming the read response.
        with self.assertRaises(CancelledByServerError):
            while True:
                next(events)

    def test_subscription_after_server_exit_big_window_delayed_interrupt_expect_cancelled_by_server(self) -> None:
        with (
            max_message_bytes(10000),
            connection_window_bytes(1000000),
            stream_response_channel_depth(1),
            umadb_server_url() as url,
        ):
            client = Client(url, batch_size=1000)
            for _ in range(3):
                _append_sample_events(client, str(uuid4()))
            events = client.subscribe()

            # Time for server to send. Because subscriptions never finish,
            # the subscription will fill the buffer with all appended events.
            sleep(1)

        # Expect client receives everything because the window gets everything.
        received = []
        with self.assertRaises(CancelledByServerError):
            while True:
                received.append(next(events))
        self.assertEqual(len(received), 3 * 3)

    def test_subscription_after_server_exit_small_window_enough_time_to_send_expect_transport_error(self) -> None:
        with (
            max_message_bytes(500),
            connection_window_bytes(500),
            stream_response_channel_depth(1),
            umadb_server_url() as url,
        ):
            client = Client(url, batch_size=6)
            for _ in range(10):
                _append_sample_events(client, str(uuid4()))
            events = client.subscribe()
            # Time for server to fill client's connection window,
            # which means the server cannot send a cancelled error,
            # and will get blocked on sending the full read response.
            sleep(1)

        # Expect a transport error because server can't drain connection
        # and so hits graceful shutdown timeout, which breaks the connection.
        with self.assertRaises(TransportError):
            while True:
                next(events)

    def test_subscription_after_server_kill_small_window_enough_time_to_send_expect_transport_error(self) -> None:
        with (
            max_message_bytes(500),
            connection_window_bytes(500),
            stream_response_channel_depth(1),
            umadb_server() as server,
        ):
            client = Client(server.url, batch_size=6)
            for _ in range(10):
                _append_sample_events(client, str(uuid4()))
            events = client.subscribe()
            # Kill the server
            server.process.kill()
            server.process.wait(timeout=5)

        # Expect a transport error because connection is severed by the OS.
        with self.assertRaises(TransportError):
            while True:
                next(events)


def _append_sample_events(client: Client, run_tag: str) -> int:
    """Appends three tagged events (matching basic_usage.py) and returns
    the last position."""
    events = [
        Event(
            event_type="UserCreated",
            data=b'{"user_id": "123", "name": "Alice"}',
            tags=["user", "user:123", run_tag],
            metadata={
                "source": "basic_usage",
                "correlation_id": str(uuid4()),
            },
        ),
        Event(
            event_type="UserUpdated",
            data=b'{"user_id": "123", "email": "alice@example.com"}',
            tags=["user", "user:123", run_tag],
        ),
        Event(
            event_type="OrderCreated",
            data=b'{"order_id": "456", "user_id": "123"}',
            tags=["order", "user:123", "order:456", run_tag],
        ),
    ]
    return client.append(events)
