"""Parking simulator (SIMULATED): vehicle in/out with lot capacity.

Each lot keeps an occupancy state that never goes below 0 or above capacity.
Every few events the lot also reports an occupancy_sample (its current count),
which is what the dashboard uses for utilisation.
"""
from __future__ import annotations

import random
from datetime import datetime

from producer.event_schema import make_event
from producer.simulators.base import ShowClock

LOT_CAPACITY = {"PARK_N": 2000, "PARK_S": 1500}  # must match db/init/003_metadata.sql


class ParkingSimulator:
    def __init__(self, clock: ShowClock, venue_id: str, rng: random.Random):
        self.clock = clock
        self.venue_id = venue_id
        self.rng = rng
        self.occupancy = {z: int(cap * 0.1) for z, cap in LOT_CAPACITY.items()}

    def next_event(self, now: datetime) -> dict:
        zone = self.rng.choice(tuple(LOT_CAPACITY))
        cap = LOT_CAPACITY[zone]
        common = dict(zone_id=zone, event_time=now, produced_at=now, venue_id=self.venue_id)

        if self.rng.random() < 0.15:
            return make_event(event_type="occupancy_sample", device_id=f"{zone}_COUNTER",
                              occupancy=self.occupancy[zone], **common)

        # net fill ~6 vehicles/s at 50 events/s: the lots get close to full around show start
        p_in = {"arrival": 0.65, "show": 0.5, "departure": 0.25}[self.clock.phase(now)]
        want_in = self.rng.random() < p_in
        n = self.rng.randint(1, 3)
        if want_in and self.occupancy[zone] < cap:
            n = min(n, cap - self.occupancy[zone])
            self.occupancy[zone] += n
            return make_event(event_type="vehicle_in", device_id=f"{zone}_BARRIER_IN",
                              count_delta=n, **common)
        if self.occupancy[zone] > 0:
            n = min(n, self.occupancy[zone])
            self.occupancy[zone] -= n
            return make_event(event_type="vehicle_out", device_id=f"{zone}_BARRIER_OUT",
                              count_delta=n, **common)
        # empty lot and nobody arriving: just report the count
        return make_event(event_type="occupancy_sample", device_id=f"{zone}_COUNTER",
                          occupancy=self.occupancy[zone], **common)
