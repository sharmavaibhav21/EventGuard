"""Shared simulated venue clock. All data produced here is SIMULATED.

The show timeline is relative to the producer's start time:
  t < show_start            arrivals build up (mostly entries / vehicles in)
  show_start .. show_end    steady state, intermission queue peak at the midpoint
  t > show_end              departures (mostly exits / vehicles out)
"""
from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import datetime


@dataclass
class ShowClock:
    start: datetime  # producer start time (UTC)
    show_start_offset_min: float
    show_duration_min: float

    def minutes(self, now: datetime) -> float:
        return (now - self.start).total_seconds() / 60.0

    def phase(self, now: datetime) -> str:
        m = self.minutes(now)
        if m < self.show_start_offset_min:
            return "arrival"
        if m < self.show_start_offset_min + self.show_duration_min:
            return "show"
        return "departure"

    def intermission_peak(self, now: datetime) -> float:
        """0..1, peaks at the middle of the show (food-court rush)."""
        m = self.minutes(now) - self.show_start_offset_min
        mid = self.show_duration_min / 2.0
        width = max(self.show_duration_min / 6.0, 1.0)
        return math.exp(-((m - mid) ** 2) / (2 * width * width))

    def arrival_pressure(self, now: datetime) -> float:
        """0..1, rises towards show start."""
        m = self.minutes(now)
        if self.show_start_offset_min <= 0:
            return 0.0
        return max(0.0, min(1.0, m / self.show_start_offset_min))
