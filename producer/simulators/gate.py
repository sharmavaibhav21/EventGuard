"""Gate simulator (SIMULATED): entry/exit bursts.

Entries dominate before and during the show, exits dominate after it ends.
Each event is one turnstile reading: count_delta people passed in that reading.
"""
from __future__ import annotations

import random
from datetime import datetime

from producer.event_schema import make_event
from producer.simulators.base import ShowClock

GATES = ("GATE_A", "GATE_B")


class GateSimulator:
    def __init__(self, clock: ShowClock, venue_id: str, rng: random.Random):
        self.clock = clock
        self.venue_id = venue_id
        self.rng = rng

    def next_event(self, now: datetime) -> dict:
        phase = self.clock.phase(now)
        p_entry = {"arrival": 0.9, "show": 0.5, "departure": 0.1}[phase]
        # average people per reading: rises towards show start, large when everyone leaves
        burst = {"arrival": 1.0 + 1.5 * self.clock.arrival_pressure(now), "show": 1.0, "departure": 4.0}[phase]
        zone = self.rng.choice(GATES)
        event_type = "entry" if self.rng.random() < p_entry else "exit"
        count = max(1, int(self.rng.expovariate(1.0 / burst)) + 1)
        return make_event(
            zone_id=zone,
            event_type=event_type,
            device_id=f"{zone}_TURNSTILE_{self.rng.randint(1, 4)}",
            event_time=now,
            produced_at=now,
            venue_id=self.venue_id,
            count_delta=min(count, 40),
        )
