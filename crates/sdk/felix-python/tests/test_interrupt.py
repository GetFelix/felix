"""Ctrl+C while a call waits.

Each test runs a child process that blocks in a call, sends it a real SIGINT and
reads what it did next. Signals only reach Python's main thread, and a child is
the one place to have that without stopping pytest.
"""

from __future__ import annotations

import json
import signal
import socket
import subprocess
import sys
import textwrap
import threading
import time
import urllib.request

import pytest

# A shell that starts a job with `&` leaves SIGINT ignored, and children inherit
# that, so the child installs Python's handler itself.
PREAMBLE = """
import asyncio, json, os, signal, sys, threading, time, urllib.request
import felix

signal.signal(signal.SIGINT, signal.default_int_handler)
fixture = json.loads(sys.argv[1])

def say(word):
    print(word, flush=True)

def connect(addrs=None, **options):
    options.setdefault("token", fixture["token"])
    return felix.Client(
        addrs or fixture["addrs"], tenant_id=fixture["tenant_id"],
        ca_file=fixture["ca_file"], **options)

def scope(stream="durable_stream"):
    return (fixture["tenant_id"], fixture["namespace"], fixture[stream])

def link(path, body):
    urllib.request.urlopen(urllib.request.Request(
        fixture["control_url"] + path, data=json.dumps(body).encode(),
        method="POST", headers={"content-type": "application/json"}), timeout=60).read()

def stall():
    link("/link", {"fault": "stall", "hold_ms": 30000})

def heal():
    link("/heal", {})

def blocked(call, *args, then=lambda: say("waiting"), **kwargs):
    # Makes `call`, and runs `then` only once the main thread has sat on that one
    # instruction for half a second, which is to say inside it.
    frame, returned = sys._getframe(), threading.Event()

    def watch():
        main, seen, still = threading.main_thread().ident, None, 0
        while not returned.wait(0.05):
            top = sys._current_frames()[main]
            at = top.f_lasti if top is frame else None
            still = still + 1 if at is not None and at == seen else 0
            seen = at
            if still == 10:
                then()
                return

    threading.Thread(target=watch, daemon=True).start()
    try:
        return call(*args, **kwargs)
    finally:
        returned.set()

async def blocked_await(awaitable):
    task = asyncio.ensure_future(awaitable)
    done, _ = await asyncio.wait({task}, timeout=0.5)
    assert not done, task
    say("waiting")
    return await task
"""

# Generous for a loaded runner. The wait itself notices within about 50 ms.
PROMPT = 3.0


def _run(script, fixture):
    done = subprocess.run(
        [sys.executable, "-c", PREAMBLE + script, json.dumps(fixture)],
        capture_output=True,
        text=True,
        timeout=90,
    )
    assert done.returncode == 0, done.stderr


def _interrupt(script, fixture=None, *, signals=1):
    """Run `script`, interrupting it each time it says `waiting`, `signals` times."""
    child = subprocess.Popen(
        [sys.executable, "-c", PREAMBLE + textwrap.dedent(script), json.dumps(fixture or {})],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    # Kills a child that ignores the signal, which ends the read below.
    watchdog = threading.Timer(60, child.kill)
    watchdog.start()
    output, sent, latencies, expected = [], None, [], signals
    try:
        for line in child.stdout:
            output.append(line)
            if line.strip() == "waiting" and signals:
                signals -= 1
                sent = time.monotonic()
                child.send_signal(signal.SIGINT)
            elif line.strip() == "interrupted":
                latencies.append(time.monotonic() - sent)
        status = child.wait(timeout=30)
    finally:
        watchdog.cancel()
        child.kill()
    log = "".join(output)
    assert status == 0, f"the child ended with {status}:\n{log}"
    assert len(latencies) == expected and max(latencies) < PROMPT, f"{latencies}:\n{log}"


@pytest.fixture
def silent_server():
    """An address that takes packets and never answers, so a connect waits."""
    server = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    server.bind(("127.0.0.1", 0))
    yield f"127.0.0.1:{server.getsockname()[1]}"
    server.close()


def test_ctrl_c_ends_a_blocking_connect(silent_server):
    _interrupt(
        f"""
        try:
            blocked(felix.Client, "{silent_server}", tenant_id="t", token="x",
                    tuning=felix.ClientTuning(connect_timeout=600))
        except KeyboardInterrupt:
            say("interrupted")
        """
    )


def test_ctrl_c_ends_an_asyncio_connect(silent_server):
    _interrupt(
        f"""
        async def main():
            await blocked_await(felix.AsyncClient.connect(
                "{silent_server}", tenant_id="t", token="x",
                tuning=felix.ClientTuning(connect_timeout=600)))

        try:
            asyncio.run(main())
        except KeyboardInterrupt:
            say("interrupted")
        """
    )


def test_a_record_that_arrives_as_ctrl_c_does_is_read_next(fixture):
    # The handler publishes and then raises, so the record is on its way while
    # the wait it interrupts is still the one that would have read it.
    _interrupt(
        """
        publisher = connect()

        def publish_then_interrupt(signum, frame):
            publisher.publish(*scope(), b"during-interrupt", ack="per_message")
            raise KeyboardInterrupt

        with connect() as client, client.subscribe(*scope()) as events:
            signal.signal(signal.SIGINT, publish_then_interrupt)
            try:
                event = blocked(events.next_event)
                raise AssertionError(f"nothing was published yet: {event}")
            except KeyboardInterrupt:
                say("interrupted")
            event = events.next_event(timeout=10)
            assert event is not None and event.payload == b"during-interrupt", event
        assert events.closed
        """,
        fixture,
    )


# Each interrupts a read just before `write` lands, so the read has the item in
# hand when it finds the signal. A wait looks for signals every 50 ms from its
# start, and the delays put the signal at several points between two looks.
ARRIVAL = """
def interrupted(read, write):
    def run():
        time.sleep(delay)
        os.kill(os.getpid(), signal.SIGINT)
        write()

    writer = threading.Thread(target=run)
    writer.start()
    try:
        got = read()
    except KeyboardInterrupt:
        writer.join()
        time.sleep(0.2)
        return
    raise AssertionError(f"returned {got!r}")

key = f"arrival-{time.time_ns()}"
client = connect()
for index, delay in enumerate((0.205, 0.21, 0.215, 0.22, 0.225, 0.23)):
    name = f"{key}-{index}"
"""

ARRIVALS = {
    "subscription": """
    with client.subscribe(*scope()) as events:
        interrupted(events.next_event, lambda: client.publish(*scope(), name.encode()))
        event = events.next_event(timeout=20)
        assert event is not None and event.payload == name.encode(), event
""",
    "sharded_subscription": """
    with client.subscribe_sharded(*scope()) as events:
        interrupted(
            events.next_event,
            lambda: client.publish(*scope(), name.encode(), key=name.encode()),
        )
        seen = events.positions()
        record = events.next_event(timeout=20)
        assert record is not None and record.event.payload == name.encode(), record
        assert seen.get(record.shard, -1) < record.event.offset, seen
        assert events.positions()[record.shard] == record.event.offset
""",
    "cache_watch": """
    with client.watch_cache(*scope("cache"), felix.CacheWatchFilter.key(name)) as watch:
        interrupted(watch.recv, lambda: client.cache_put(*scope("cache"), name, b"v"))
        resume_from = watch.resume_from
        change = watch.recv(timeout=20)
        assert change is not None and change.key == name, change
        assert resume_from <= change.offset < watch.resume_from
""",
    "closed_cache_watch": """
    only = felix.CacheWatchFilter.key(name)
    with client.watch_cache(*scope("cache"), only) as watch:
        interrupted(watch.recv, lambda: client.cache_put(*scope("cache"), name, b"v"))
    assert watch.recv() is None
    with client.watch_cache(*scope("cache"), only, start=watch.resume_from) as watch:
        change = watch.recv(timeout=20)
        assert change is not None and change.key == name, change
""",
    "sharded_cache_watch": """
    with client.watch_cache_sharded(*scope("cache"), name) as watch:
        interrupted(watch.recv, lambda: client.cache_put(*scope("cache"), name, b"v"))
        resume = watch.resume_offsets()
        item = watch.recv(timeout=20)
        assert item is not None and item.change.key == name, item
        assert resume[item.shard] <= item.change.offset < watch.resume_offsets()[item.shard]
""",
}


@pytest.mark.parametrize("handle", ARRIVALS)
def test_an_item_a_read_already_took_is_read_next(handle, fixture):
    _run(ARRIVAL + ARRIVALS[handle], fixture)


def test_ctrl_c_ends_a_with_block_on_an_idle_subscription(fixture):
    _interrupt(
        """
        try:
            with connect() as client, client.subscribe(*scope()) as events:
                blocked(events.next_event)
        except KeyboardInterrupt:
            say("interrupted")
        assert events.closed
        """,
        fixture,
    )


def test_ctrl_c_ends_an_asyncio_subscription(fixture):
    _interrupt(
        """
        async def main():
            client = await felix.AsyncClient.connect(
                fixture["addrs"], tenant_id=fixture["tenant_id"],
                token=fixture["token"], ca_file=fixture["ca_file"])
            async with await client.subscribe(*scope()) as events:
                await blocked_await(events.next_event())

        try:
            asyncio.run(main())
        except KeyboardInterrupt:
            say("interrupted")
        """,
        fixture,
    )


# A group starts at the oldest record, so it is created at the tail instead.
GROUP_PREAMBLE = """
group = "interrupt-%s" % os.getpid()
connect(token=fixture["group_operator_token"]).group_create(*scope(), 0, group, "latest")
client = connect()

def publish():
    client.publish(*scope(), group.encode(), ack="per_message")

def read(**options):
    deadline = time.monotonic() + 40
    while time.monotonic() < deadline:
        for record in client.group_poll(*scope(), 0, group, **options):
            if record.payload == group.encode():
                assert client.group_dead_letters(*scope(), 0, group) == []
                return record
    raise AssertionError("the record never came back")
"""


def test_an_interrupted_group_poll_keeps_its_claim_and_nacks_nothing(fixture):
    # The broker ends interrupted waiting polls once their request streams
    # close, so a record published afterwards is delivered on its first attempt.
    _interrupt(
        GROUP_PREAMBLE
        + """
for _ in range(3):
    try:
        blocked(client.group_poll, *scope(), 0, group, wait=10.0, visibility=0.3)
    except KeyboardInterrupt:
        say("interrupted")
publish()
time.sleep(0.5)
assert client.group_dead_letters(*scope(), 0, group) == []
record = read(wait=1.0)
assert record.attempts == 1, record.attempts
""",
        fixture,
        signals=3,
    )


def test_a_handler_that_returns_lets_a_group_poll_go_on(fixture):
    # Only the handler publishes, so the poll gets a record only if the handler
    # ran while it was still waiting.
    child = GROUP_PREAMBLE + """
order = []
publisher = connect()

def publish_and_return(signum, frame):
    order.append("handler")
    publisher.publish(*scope(), group.encode(), ack="per_message")

signal.signal(signal.SIGINT, publish_and_return)
records = blocked(client.group_poll, *scope(), 0, group, wait=30.0,
                  then=lambda: os.kill(os.getpid(), signal.SIGINT))
order.append("returned")
assert order == ["handler", "returned"], order
assert [record.payload for record in records] == [group.encode()], records
"""
    _run(child, fixture)


def test_cancelled_asyncio_group_polls_dead_letter_nothing(fixture):
    child = GROUP_PREAMBLE + """
async def abandon():
    asynchronous = await felix.AsyncClient.connect(
        fixture["addrs"], tenant_id=fixture["tenant_id"],
        token=fixture["token"], ca_file=fixture["ca_file"])
    for _ in range(8):
        try:
            await asyncio.wait_for(
                asynchronous.group_poll(*scope(), 0, group, wait=10.0, visibility=0.3), 0.05)
        except asyncio.TimeoutError:
            pass
    publish()
    await asyncio.sleep(0.5)
    record = read(wait=1.0)
    assert record.attempts == 1, record.attempts
    assert client.group_dead_letters(*scope(), 0, group) == []

asyncio.run(abandon())
"""
    _run(child, fixture)


@pytest.fixture
def linked(fixture):
    """The fixture, healed afterwards: these stall the link to one broker."""
    if not fixture.get("link_addr") or not fixture.get("control_url"):
        pytest.skip("this fixture has no link interposer")
    yield fixture
    request = urllib.request.Request(fixture["control_url"] + "/heal", data=b"{}", method="POST")
    urllib.request.urlopen(request, timeout=60).read()


def test_ctrl_c_ends_a_publish_that_cannot_finish(linked):
    _interrupt(
        """
        with connect([fixture["link_addr"]]) as client:
            # Nothing is published first: a client that knows the shard's owner
            # publishes straight to it, past the link. Here the question is held too.
            stall()
            try:
                blocked(client.publish, *scope("link_stream"), b"stalled", ack="per_message")
                raise AssertionError("the publish was not held")
            except KeyboardInterrupt:
                say("interrupted")
            heal()
            # Healing frees new packets only. The old connection still waits for the
            # held ones, so a new client shows that the broker takes publishes.
            with connect([fixture["link_addr"]]) as fresh:
                fresh.publish(*scope("link_stream"), b"after", ack="per_message")
        """,
        linked,
    )


def test_ctrl_c_leaves_a_handed_answer_and_a_producer_to_close(linked):
    _interrupt(
        """
        client = connect([fixture["link_addr"]])
        with client.producer() as producer:
            producer.publish(*scope("link_stream"), b"before")
            stall()
            handed = producer.hand_off_batch(*scope("link_stream"), [b"stalled"])
            try:
                blocked(handed.offset)
                raise AssertionError("the answer was not held")
            except KeyboardInterrupt:
                say("interrupted")
            heal()
            handed.offset()  # not "already read"
        assert producer.closed
        """,
        linked,
    )
