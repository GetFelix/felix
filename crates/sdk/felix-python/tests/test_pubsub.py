"""Publish and subscribe, against a real cluster.

Each test tags the conformance scenario it demonstrates. The tags are what
turn this file into evidence rather than assertion: a scenario with no passing
test here is reported missing by `felix-conformance verify`.
"""

from __future__ import annotations

import pytest

TIMEOUT = 20.0


def drain(subscription, count, timeout=TIMEOUT):
    """The next `count` events, or fewer if the stream goes quiet."""
    events = []
    while len(events) < count:
        event = subscription.next_event(timeout=timeout)
        if event is None:
            break
        events.append(event)
    return events


@pytest.mark.scenario("pubsub.roundtrip")
def test_a_published_record_reaches_a_subscriber(client, fixture, key):
    stream = fixture["durable_stream"]
    payload = f"roundtrip-{key}".encode()

    with client.subscribe(fixture["tenant_id"], fixture["namespace"], stream) as events:
        client.publish(fixture["tenant_id"], fixture["namespace"], stream, payload)
        received = drain(events, 1)

    assert received, "nothing arrived"
    # Byte for byte: a client that coerces to text or wraps in JSON fails here,
    # which is the point of asserting on bytes rather than on a decoded value.
    assert received[0].payload == payload
    assert isinstance(received[0].payload, bytes)


@pytest.mark.scenario("pubsub.order")
def test_records_arrive_in_publish_order(client, fixture, key):
    stream = fixture["durable_stream"]
    payloads = [f"{key}-{index}".encode() for index in range(20)]

    with client.subscribe(fixture["tenant_id"], fixture["namespace"], stream) as events:
        for payload in payloads:
            client.publish(fixture["tenant_id"], fixture["namespace"], stream, payload)
        received = drain(events, len(payloads))

    mine = [event.payload for event in received if event.payload in payloads]
    assert mine == payloads, "records were reordered"


@pytest.mark.scenario("pubsub.offsets_are_contiguous")
def test_offsets_increase_by_one(client, fixture, key):
    stream = fixture["durable_stream"]
    payloads = [f"{key}-{index}".encode() for index in range(10)]

    with client.subscribe(fixture["tenant_id"], fixture["namespace"], stream) as events:
        for payload in payloads:
            client.publish(fixture["tenant_id"], fixture["namespace"], stream, payload)
        received = drain(events, len(payloads))

    offsets = [event.offset for event in received]
    assert all(offset is not None for offset in offsets), (
        "a durable stream must deliver offsets; without them an application "
        "cannot detect a drop or resume after one"
    )
    for earlier, later in zip(offsets, offsets[1:]):
        assert later == earlier + 1, f"offsets jumped: {earlier} then {later}"


@pytest.mark.scenario(
    "pubsub.resume_from_offset",
    "reconnect.subscription_resumes_at_the_next_offset",
)
def test_a_subscription_resumes_at_the_next_offset(client, fixture, key):
    """Resume at offset + 1: no gap, no duplicate.

    The single most expensive client bug is off-by-one here — one direction
    loses records silently, the other duplicates them — so this asserts both
    directions rather than only that something arrived.
    """
    stream = fixture["durable_stream"]
    first_half = [f"{key}-a{index}".encode() for index in range(5)]
    second_half = [f"{key}-b{index}".encode() for index in range(5)]

    with client.subscribe(fixture["tenant_id"], fixture["namespace"], stream) as events:
        for payload in first_half:
            client.publish(fixture["tenant_id"], fixture["namespace"], stream, payload)
        received = drain(events, len(first_half))

    mine = [event for event in received if event.payload in first_half]
    assert mine, "nothing to resume from"
    last_handled = mine[-1].offset
    assert last_handled is not None

    # Published while nothing is subscribed: these exist only in the log, so a
    # resume that silently started at the tail would miss all of them.
    for payload in second_half:
        client.publish(fixture["tenant_id"], fixture["namespace"], stream, payload)

    with client.subscribe(
        fixture["tenant_id"],
        fixture["namespace"],
        stream,
        start=last_handled + 1,
    ) as resumed:
        after = drain(resumed, len(second_half))

    payloads = [event.payload for event in after]
    assert all(payload not in first_half for payload in payloads), (
        "a record already handled was delivered again"
    )
    for payload in second_half:
        assert payload in payloads, f"resume skipped {payload!r}"


@pytest.mark.scenario("ack.per_message_means_the_broker_accepted_it")
def test_an_acknowledged_publish_returns_after_the_broker_accepted_it(
    client, fixture, key
):
    stream = fixture["durable_stream"]
    payload = f"acked-{key}".encode()

    client.publish(
        fixture["tenant_id"],
        fixture["namespace"],
        stream,
        payload,
        ack="per_message",
    )

    # The acknowledgement is the claim that the broker has the record, so it
    # must be readable from the log immediately afterwards — without any
    # further wait on the test's part.
    with client.subscribe(
        fixture["tenant_id"], fixture["namespace"], stream, start="earliest"
    ) as events:
        received = drain(events, 200, timeout=5.0)
    assert payload in [event.payload for event in received], (
        "a record the broker acknowledged was not in the log"
    )


@pytest.mark.scenario("ack.none_does_not_wait_for_the_broker")
def test_an_unacknowledged_publish_does_not_wait(client, fixture, key):
    """`none` must not block on a broker round trip.

    Timing is the only observable difference, so this asserts a bound loose
    enough not to flake on a loaded machine and tight enough to catch a client
    that waits for an acknowledgement it was told not to want.
    """
    import time

    stream = fixture["durable_stream"]

    # Warm the connection so the measurement is not dominated by setup.
    client.publish(fixture["tenant_id"], fixture["namespace"], stream, b"warm")

    started = time.monotonic()
    for index in range(20):
        client.publish(
            fixture["tenant_id"],
            fixture["namespace"],
            stream,
            f"{key}-{index}".encode(),
            ack="none",
        )
    elapsed = time.monotonic() - started

    assert elapsed < 2.0, (
        f"20 unacknowledged publishes took {elapsed:.2f}s; a client that waits "
        "for the broker has turned the cheapest ack mode into the dearest"
    )


@pytest.mark.scenario("pubsub.start_earliest")
def test_a_subscription_can_start_at_the_oldest_retained_record(client, fixture, key):
    """`earliest` is "as far back as you can", not offset 0.

    A trimmed log has no offset 0 to ask for, and asking is an error — which is
    why this is a separate start position rather than a number a caller could
    have written themselves.
    """
    stream = fixture["durable_stream"]
    payload = f"earliest-{key}".encode()
    client.publish(
        fixture["tenant_id"], fixture["namespace"], stream, payload, ack="per_message"
    )

    with client.subscribe(
        fixture["tenant_id"], fixture["namespace"], stream, start="earliest"
    ) as events:
        received = drain(events, 500, timeout=5.0)

    payloads = [event.payload for event in received]
    assert payload in payloads, (
        "a subscription starting at the earliest retained record did not "
        "replay history, so it started somewhere else"
    )
    # History, not just the live tail: the record was published before the
    # subscription existed.
    assert len(payloads) > 1


def read_to_end(subscription, limit=1000):
    """Every event until the subscription ends by itself."""
    events = []
    for _ in range(limit):
        event = subscription.next_event(timeout=TIMEOUT)
        if event is None:
            break
        events.append(event)
    return events


@pytest.mark.scenario("pubsub.range_ends_at_its_end")
def test_a_range_already_in_the_log_ends_at_its_end(client, fixture, key):
    scope = (fixture["tenant_id"], fixture["namespace"], fixture["durable_stream"])
    payloads = [f"{key}-{index}".encode() for index in range(5)]

    with client.subscribe(*scope) as live:
        for payload in payloads:
            client.publish(*scope, payload)
        mine = [event for event in drain(live, 50, timeout=2.0) if event.payload in payloads]
        assert not live.reached_end, "a subscription without an end has none to reach"
    assert [event.payload for event in mine] == payloads
    first, last = mine[0].offset, mine[-1].offset

    # Published after the range's end, so delivering it would overrun.
    client.publish(*scope, f"{key}-past".encode(), ack="per_message")

    with client.subscribe(*scope, start=first, end=last + 1) as bounded:
        received = read_to_end(bounded)
        assert bounded.reached_end, "the range ended without reaching its end"
        assert bounded.closed

    assert [event.offset for event in received] == list(range(first, last + 1))
    assert [event.payload for event in received if event.payload in payloads] == payloads


@pytest.mark.scenario("pubsub.range_ends_at_its_end")
def test_a_range_past_the_tail_is_filled_by_later_publishes(client, fixture, key):
    scope = (fixture["tenant_id"], fixture["namespace"], fixture["durable_stream"])
    client.publish(*scope, f"{key}-before".encode(), ack="per_message")
    with client.subscribe(*scope) as live:
        tail = live.live_offset
    assert tail is not None

    with client.subscribe(*scope, start=tail, end=tail + 3) as bounded:
        for index in range(5):
            client.publish(*scope, f"{key}-{index}".encode(), ack="per_message")
        received = read_to_end(bounded)
        assert bounded.reached_end

    assert [event.offset for event in received] == [tail, tail + 1, tail + 2]


@pytest.mark.scenario("pubsub.range_ends_at_its_end")
def test_an_empty_range_ends_at_once(client, fixture, key):
    scope = (fixture["tenant_id"], fixture["namespace"], fixture["durable_stream"])
    client.publish(*scope, f"{key}".encode(), ack="per_message")
    with client.subscribe(*scope) as live:
        tail = live.live_offset

    with client.subscribe(*scope, start=tail, end=tail) as bounded:
        assert read_to_end(bounded) == []
        assert bounded.reached_end


def test_an_async_range_ends_at_its_end(fixture, key):
    import asyncio

    import felix

    scope = (fixture["tenant_id"], fixture["namespace"], fixture["durable_stream"])

    async def run():
        async with await felix.AsyncClient.connect(
            fixture["addrs"],
            tenant_id=fixture["tenant_id"],
            token=fixture["token"],
            ca_file=fixture["ca_file"],
        ) as client:
            payload = f"{key}".encode()
            async with await client.subscribe(*scope) as live:
                await client.publish(*scope, payload)
                async for event in live:
                    if event.payload == payload:
                        break
            bounded = await client.subscribe(
                *scope, start=event.offset, end=event.offset + 1
            )
            received = [item async for item in bounded]
            return payload, received, bounded.reached_end

    payload, received, reached = asyncio.run(run())
    assert [event.payload for event in received] == [payload]
    assert reached


def test_an_identity_publishes_and_subscribes_over_shared_connections(
    client, fixture, key
):
    """A client made by `with_identity` publishes and subscribes on its own
    token, over the parent's connections."""
    stream = fixture["durable_stream"]
    payload = f"identity-{key}".encode()
    identity = client.with_identity(fixture["tenant_id"], fixture["token"])

    with identity.subscribe(fixture["tenant_id"], fixture["namespace"], stream) as events:
        identity.publish(fixture["tenant_id"], fixture["namespace"], stream, payload)
        received = drain(events, 1)

    assert payload in [event.payload for event in received], "nothing arrived"
