import pytest

from app.core import Event, ValidationError, classify, is_closed, validate, window_params, window_start


def test_params():
    assert window_params("30") == (30, 10)
    assert window_params("31") == (60, 30)
    assert window_params("32") == (120, 60)
    with pytest.raises(SystemExit):
        window_params("")


def test_window_start():
    assert window_start(59.9, 60) == 0
    assert window_start(60.0, 60) == 60
    assert window_start(125, 60) == 120


def test_is_closed_boundary():
    # window [0,60), lateness 30 -> closes when max_ts >= 90
    assert not is_closed(0, 60, 89.9, 30)
    assert is_closed(0, 60, 90.0, 30)


def test_classify_on_time_and_late():
    ev = Event("a", 10.0, "s", 1.0)
    assert classify(ev, 50.0, 60, 30)[0] == "on_time"
    assert classify(ev, 100.0, 60, 30) == ("late", 100.0)
    assert classify(Event("b", 200.0, "s", 1), 100.0, 60, 30) == ("on_time", 200.0)


GOOD = '{"event_id":"e1","ts":100.5,"entity_id":"s1","value":3}'


def test_validate_ok():
    assert validate(GOOD) == Event("e1", 100.5, "s1", 3.0)
    assert validate(GOOD.encode()).entity_id == "s1"


@pytest.mark.parametrize("raw", [
    "###", '{"event_id":"e","ts":1,"entity_id":"s"}', '{"event_id":"e","ts":1,"entity_id":"","value":1}',
    '{"event_id":"e","ts":-5,"entity_id":"s","value":1}', '{"event_id":"e","ts":1,"entity_id":"s","value":"x"}',
    '{"event_id":"e","ts":NaN,"entity_id":"s","value":1}', "[]", None, b"\xff\xfe",
    '{"event_id":"e","ts":true,"entity_id":"s","value":1}',
])
def test_validate_rejects(raw):
    with pytest.raises(ValidationError):
        validate(raw)


def test_partition_skew_does_not_cause_false_late():
    from app.core import classify_partitioned
    maxes = {}
    # partition 0 races far ahead (backlog); partition 1 is still at old event times
    assert classify_partitioned(Event("a", 1000.0, "s", 1), 0, maxes, 2, 60, 30) == "on_time"
    assert classify_partitioned(Event("b", 10.0, "s", 1), 1, maxes, 2, 60, 30) == "on_time"
    assert classify_partitioned(Event("c", 500.0, "s", 1), 1, maxes, 2, 60, 30) == "on_time"
    # partition 1 catches up past window end + lateness -> old event is now genuinely late
    assert classify_partitioned(Event("d", 700.0, "s", 1), 1, maxes, 2, 60, 30) == "on_time"
    assert classify_partitioned(Event("e", 20.0, "s", 1), 1, maxes, 2, 60, 30) == "late"
