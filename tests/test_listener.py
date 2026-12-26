"""Tests for plato-forge-listener — filtering, dead-lettering, replay and stats."""
import pytest

from plato_forge_listener import (
    EventFilter,
    EventSeverity,
    ForgeEvent,
    ForgeListener,
    ListenerConfig,
)


@pytest.fixture
def listener():
    return ForgeListener()


def make_event(**kwargs):
    defaults = {
        "id": "evt-1",
        "event_type": "tile.write",
        "source": "plato-core",
        "payload": {"content": "hello world"},
        "severity": EventSeverity.INFO,
        "room": "room-a",
    }
    defaults.update(kwargs)
    return ForgeEvent(**defaults)


def test_subscribe_returns_id(listener):
    sid = listener.subscribe(EventFilter(), lambda e: None)
    assert isinstance(sid, str) and sid
    assert len(listener.subscriptions()) == 1


def test_unsubscribe_removes_subscription(listener):
    sid = listener.subscribe(EventFilter(), lambda e: None)
    assert listener.unsubscribe(sid) is True
    assert listener.unsubscribe(sid) is False
    assert listener.subscriptions() == []


def test_subscription_ids_are_unique_after_unsubscribe(listener):
    # Regression: the id used to be derived from the subscription count, so a
    # new subscription could reuse the id of a live one and replace it.
    first = listener.subscribe(EventFilter(), lambda e: None)
    listener.subscribe(EventFilter(), lambda e: None)
    listener.unsubscribe(first)
    third = listener.subscribe(EventFilter(), lambda e: None)
    assert third not in [s["id"] for s in listener.subscriptions()[:-1]]
    assert len(listener.subscriptions()) == 2


def test_emit_delivers_to_matching_subscription(listener):
    seen = []
    listener.subscribe(EventFilter(), seen.append)
    listener.emit(make_event())
    assert len(seen) == 1
    assert seen[0].event_type == "tile.write"


def test_emit_filters_by_event_type(listener):
    seen = []
    listener.subscribe(EventFilter(event_types=["tile.write"]), seen.append)
    listener.emit(make_event(event_type="tile.read"))
    assert seen == []
    listener.emit(make_event(event_type="tile.write"))
    assert len(seen) == 1


def test_emit_filters_by_source(listener):
    seen = []
    listener.subscribe(EventFilter(sources=["plato-core"]), seen.append)
    listener.emit(make_event(source="other"))
    assert seen == []
    listener.emit(make_event(source="plato-core"))
    assert len(seen) == 1


def test_emit_filters_by_room(listener):
    seen = []
    listener.subscribe(EventFilter(rooms=["room-a"]), seen.append)
    listener.emit(make_event(room="room-b"))
    assert seen == []
    listener.emit(make_event(room="room-a"))
    assert len(seen) == 1


def test_emit_filters_by_severity_membership(listener):
    seen = []
    listener.subscribe(EventFilter(severities=[EventSeverity.ERROR]), seen.append)
    listener.emit(make_event(severity=EventSeverity.WARNING))
    assert seen == []
    listener.emit(make_event(severity=EventSeverity.ERROR))
    assert len(seen) == 1


def test_emit_filters_by_min_severity(listener):
    seen = []
    listener.subscribe(EventFilter(min_severity=EventSeverity.ERROR), seen.append)
    listener.emit(make_event(severity=EventSeverity.WARNING))
    assert seen == []
    listener.emit(make_event(severity=EventSeverity.CRITICAL))
    assert len(seen) == 1


def test_emit_filters_by_regex_pattern(listener):
    seen = []
    listener.subscribe(EventFilter(pattern="hello"), seen.append)
    listener.emit(make_event(payload={"content": "goodbye"}))
    assert seen == []
    listener.emit(make_event(payload={"content": "say hello"}))
    assert len(seen) == 1


def test_handler_exception_goes_to_dead_letter(listener):
    def boom(event):
        raise RuntimeError("handler failed")

    listener.subscribe(EventFilter(), boom)
    listener.emit(make_event())
    assert listener.stats["dead_lettered"] == 1
    dead = listener.dead_letters()
    assert len(dead) == 1
    assert dead[0]["error"] == "handler failed"
    assert dead[0]["subscription"]


def test_retry_dead_letters_recovers(listener):
    state = {"fail": True}

    def flaky(event):
        if state["fail"]:
            raise RuntimeError("transient")

    listener.subscribe(EventFilter(), flaky)
    listener.emit(make_event())
    assert len(listener.dead_letters()) == 1
    state["fail"] = False
    assert listener.retry_dead_letters() == 1
    assert listener.dead_letters() == []


def test_retry_dead_letters_keeps_failing_entry(listener):
    def boom(event):
        raise RuntimeError("permanent")

    listener.subscribe(EventFilter(), boom)
    listener.emit(make_event())
    assert listener.retry_dead_letters() == 0
    assert len(listener.dead_letters()) == 1


def test_replay_returns_buffered_events(listener):
    listener.emit(make_event(id="a"))
    listener.emit(make_event(id="b"))
    replayed = listener.replay()
    assert [e.id for e in replayed] == ["a", "b"]


def test_replay_filters_by_event_type(listener):
    listener.emit(make_event(id="a", event_type="tile.write"))
    listener.emit(make_event(id="b", event_type="tile.read"))
    assert [e.id for e in listener.replay(event_type="tile.read")] == ["b"]


def test_replay_respects_limit(listener):
    for i in range(5):
        listener.emit(make_event(id=str(i)))
    assert len(listener.replay(limit=2)) == 2


def test_replay_respects_since(listener):
    listener.emit(make_event(id="old", timestamp=100.0))
    listener.emit(make_event(id="new", timestamp=200.0))
    assert [e.id for e in listener.replay(since=150.0)] == ["new"]


def test_replay_disabled_by_config():
    listener = ForgeListener(ListenerConfig(replay_enabled=False))
    listener.emit(make_event())
    assert listener.replay() == []


def test_stats_counters(listener):
    listener.subscribe(EventFilter(event_types=["tile.write"]), lambda e: None)
    listener.emit(make_event())
    listener.emit(make_event(event_type="other"))
    stats = listener.stats
    assert stats["received"] == 2
    assert stats["delivered"] == 1
    assert stats["filtered"] == 1
    assert stats["subscriptions"] == 1
    assert stats["buffer_usage"] == 2


def test_subscriptions_listing(listener):
    listener.subscribe(EventFilter(event_types=["tile.write"]), lambda e: None)
    subs = listener.subscriptions()
    assert len(subs) == 1
    assert subs[0]["filter_types"] == ["tile.write"]
    assert subs[0]["events_received"] == 0


def test_subscription_counts_events_received(listener):
    listener.subscribe(EventFilter(), lambda e: None)
    listener.emit(make_event())
    assert listener.subscriptions()[0]["events_received"] == 1


def test_recent_events(listener):
    listener.emit(make_event(id="a"))
    listener.emit(make_event(id="b"))
    assert [e.id for e in listener.recent_events(1)] == ["b"]


def test_emit_simple_builds_event(listener):
    seen = []
    listener.subscribe(EventFilter(), seen.append)
    listener.emit_simple("tile.write", "plato-core", {"a": 1}, severity="error")
    assert len(seen) == 1
    assert seen[0].severity is EventSeverity.ERROR
    assert seen[0].payload == {"a": 1}


def test_event_buffer_respects_max_buffer():
    listener = ForgeListener(ListenerConfig(max_buffer=3))
    for i in range(10):
        listener.emit(make_event(id=str(i)))
    assert listener.stats["buffer_usage"] == 3
    assert len(listener.recent_events(100)) == 3


def test_dead_letter_queue_respects_max_size():
    listener = ForgeListener(ListenerConfig(dead_letter_max=2))

    def boom(event):
        raise RuntimeError("nope")

    listener.subscribe(EventFilter(), boom)
    for i in range(5):
        listener.emit(make_event(id=str(i)))
    assert len(listener.dead_letters(limit=100)) == 2
