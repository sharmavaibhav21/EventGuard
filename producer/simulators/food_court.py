"""Food-court simulator (SIMULATED): orders plus queue length / wait samples.

Queue length follows a slowly moving state that rises around the intermission
(middle of the show). Wait time = queue length x average service time + noise.
"""
from __future__ import annotations

import random
from datetime import datetime

from producer.event_schema import make_event
from producer.simulators.base import ShowClock

FOOD_ZONES = ("FOOD_1", "FOOD_2")
SERVICE_SECONDS_PER_PERSON = 25.0


class FoodCourtSimulator:
    def __init__(self, clock: ShowClock, venue_id: str, rng: random.Random):
        self.clock = clock
        self.venue_id = venue_id
        self.rng = rng
        self.queue = {z: 5.0 for z in FOOD_ZONES}

    def next_event(self, now: datetime) -> dict:
        zone = self.rng.choice(FOOD_ZONES)
        peak = self.clock.intermission_peak(now) if self.clock.phase(now) == "show" else 0.0
        target = 5.0 + 55.0 * peak
        # move the queue 10% towards the target, plus noise
        self.queue[zone] += 0.1 * (target - self.queue[zone]) + self.rng.gauss(0, 1.5)
        self.queue[zone] = max(0.0, self.queue[zone])

        if self.rng.random() < 0.4:
            q = int(round(self.queue[zone]))
            wait = round(q * SERVICE_SECONDS_PER_PERSON * self.rng.uniform(0.8, 1.2), 1)
            return make_event(
                zone_id=zone, event_type="queue_sample", device_id=f"{zone}_QCAM",
                event_time=now, produced_at=now, venue_id=self.venue_id,
                queue_length=q, wait_seconds=wait,
            )
        return make_event(
            zone_id=zone, event_type="order", device_id=f"{zone}_POS_{self.rng.randint(1, 3)}",
            event_time=now, produced_at=now, venue_id=self.venue_id,
            count_delta=self.rng.randint(1, 4),
        )
