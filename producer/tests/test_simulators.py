import random
from datetime import datetime, timedelta, timezone

from producer.simulators.base import ShowClock
from producer.simulators.food_court import FoodCourtSimulator
from producer.simulators.gate import GateSimulator
from producer.simulators.parking import LOT_CAPACITY, ParkingSimulator
from producer.validation import validate

START = datetime(2026, 11, 27, 9, 0, tzinfo=timezone.utc)


def _clock():
    return ShowClock(START, show_start_offset_min=10, show_duration_min=40)


def _run(sim, minutes=70, per_minute=60):
    out = []
    for i in range(minutes * per_minute):
        out.append(sim.next_event(START + timedelta(seconds=i * 60 / per_minute)))
    return out


def test_every_simulated_event_is_valid():
    rng = random.Random(1)
    for cls in (GateSimulator, FoodCourtSimulator, ParkingSimulator):
        for e in _run(cls(_clock(), "VENUE_01", rng)):
            assert validate(e) is None, (cls.__name__, e)
            assert e["is_synthetic"] is True


def test_gate_entries_peak_before_show_exits_after():
    events = _run(GateSimulator(_clock(), "VENUE_01", random.Random(2)))
    def share(kind, lo, hi):
        sel = [e for e in events if lo <= (datetime.fromisoformat(e["event_time"][:-1]).replace(tzinfo=timezone.utc) - START).total_seconds() / 60 < hi]
        return sum(e["event_type"] == kind for e in sel) / len(sel)
    assert share("entry", 0, 10) > 0.8
    assert share("exit", 50, 70) > 0.8


def test_parking_never_exceeds_capacity_or_goes_negative():
    sim = ParkingSimulator(_clock(), "VENUE_01", random.Random(3))
    for _ in range(20000):
        sim.next_event(START + timedelta(minutes=5))  # arrival phase: lots fill up
        for zone, cap in LOT_CAPACITY.items():
            assert 0 <= sim.occupancy[zone] <= cap
    assert any(sim.occupancy[z] == c for z, c in LOT_CAPACITY.items())


def test_food_queue_rises_at_intermission():
    sim = FoodCourtSimulator(_clock(), "VENUE_01", random.Random(4))
    events = _run(sim)
    def avg_q(lo, hi):
        qs = [e["queue_length"] for e in events if e["event_type"] == "queue_sample"
              and lo <= (datetime.fromisoformat(e["event_time"][:-1]).replace(tzinfo=timezone.utc) - START).total_seconds() / 60 < hi]
        return sum(qs) / len(qs)
    assert avg_q(27, 33) > 3 * avg_q(0, 8)
