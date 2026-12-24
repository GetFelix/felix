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
import asyncio, json, os, signal, sys, time, urllib.request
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
"""

# Generous for a loaded runner. The wait itself notices within about 50 ms.
PROMPT = 3.0


def _interrupt(script, fixture=None, *, signals=1):
    """Run `script`, interrupting it each time it says `waiting`."""
    child = subprocess.Popen(
        [sys.executable, "-c", PREAMBLE + textwrap.dedent(script), json.dumps(fixture or {})],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    # Kills a child that ignores the signal, which ends the read below.
    watchdog = threading.Timer(60, child.kill)
    watchdog.start()
    output, sent, latencies = [], None, []
    try:
        for line in child.stdout:
            output.append(line)
            if line.strip() == "waiting" and signals:
                signals -= 1
                time.sleep(0.5)  # into the wait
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
    assert latencies and max(latencies) < PROMPT, f"{latencies}:\n{log}"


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
        say("waiting")
        try:
            felix.Client("{silent_server}", tenant_id="t", token="x",
                         tuning=felix.ClientTuning(connect_timeout=600))
        except KeyboardInterrupt:
            say("interrupted")
        """
    )


def test_ctrl_c_ends_an_asyncio_connect(silent_server):
    _interrupt(
        f"""
        async def main():
            say("waiting")
            await felix.AsyncClient.connect(
                "{silent_server}", tenant_id="t", token="x",
                tuning=felix.ClientTuning(connect_timeout=600))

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
                say("waiting")
                for event in events:
                    raise AssertionError(f"nothing was published yet: {event.payload}")
            except KeyboardInterrupt:
                say("interrupted")
            event = events.next_event(timeout=10)
            assert event is not None and event.payload == b"during-interrupt", event
        assert events.closed
        """,
        fixture,
    )


def test_ctrl_c_ends_a_with_block_on_an_idle_subscription(fixture):
    _interrupt(
        """
        try:
            with connect() as client, client.subscribe(*scope()) as events:
                say("waiting")
                events.next_event()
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
                say("waiting")
                await events.next_event()

        try:
            asyncio.run(main())
        except KeyboardInterrupt:
            say("interrupted")
        """,
        fixture,
    )


# A group starts at the oldest record, so it is created at the tail instead.
# The claim is made long: a record the abandoned poll kept would not come back.
GROUP_PREAMBLE = """
group = "interrupt-%s" % os.getpid()
connect(token=fixture["group_operator_token"]).group_create(*scope(), 0, group, "latest")
client = connect()

def read_after_abandoning():
    client.publish(*scope(), group.encode(), ack="per_message")
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        for record in client.group_poll(*scope(), 0, group, wait=1.0):
            if record.payload == group.encode():
                return
    raise AssertionError("the record stayed claimed by the abandoned poll")
"""


def test_a_group_poll_ended_by_ctrl_c_hands_its_records_back(fixture):
    _interrupt(
        GROUP_PREAMBLE
        + """
try:
    say("waiting")
    client.group_poll(*scope(), 0, group, wait=30.0, visibility=60.0)
except KeyboardInterrupt:
    say("interrupted")
read_after_abandoning()
""",
        fixture,
    )


def test_a_cancelled_asyncio_group_poll_hands_its_records_back(fixture):
    child = GROUP_PREAMBLE + """
async def abandon():
    asynchronous = await felix.AsyncClient.connect(
        fixture["addrs"], tenant_id=fixture["tenant_id"],
        token=fixture["token"], ca_file=fixture["ca_file"])
    try:
        await asyncio.wait_for(
            asynchronous.group_poll(*scope(), 0, group, wait=30.0, visibility=60.0), 0.5)
    except asyncio.TimeoutError:
        pass
    # The abandoned poll runs on the Felix runtime, so blocking here is fine.
    read_after_abandoning()

asyncio.run(abandon())
"""
    done = subprocess.run(
        [sys.executable, "-c", PREAMBLE + child, json.dumps(fixture)],
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert done.returncode == 0, done.stderr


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
            client.publish(*scope("link_stream"), b"before", ack="per_message")
            stall()
            try:
                say("waiting")
                client.publish(*scope("link_stream"), b"stalled", ack="per_message")
            except KeyboardInterrupt:
                say("interrupted")
            heal()
            client.publish(*scope("link_stream"), b"after", ack="per_message")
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
                say("waiting")
                handed.offset()
            except KeyboardInterrupt:
                say("interrupted")
            heal()
            handed.offset()  # not "already read"
        assert producer.closed
        """,
        linked,
    )
