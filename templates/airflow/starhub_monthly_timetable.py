"""Stable Airflow plugin for the Nth day counted backwards from month end."""
from __future__ import annotations

import calendar
from datetime import timedelta

import pendulum
from airflow.plugins_manager import AirflowPlugin
from airflow.timetables.interval import CronDataIntervalTimetable


class MonthlyFromEndTimetable(CronDataIntervalTimetable):
    def __init__(self, *, nth, hour, minute, timezone):
        if type(nth) is not int or not 1 <= nth <= 27 or not 0 <= hour <= 23 or not 0 <= minute <= 59:
            raise ValueError("monthly from-end N must be 1..27 with a valid clock")
        self.nth, self.hour, self.minute = nth, hour, minute
        super().__init__(f"{minute} {hour} L * *", timezone)
        dom = "L" if nth == 1 else f"L-{nth - 1}"
        self._expression = f"{minute} {hour} {dom} * *"
        self.description = f"Monthly on the {nth}th day from month end at {hour:02d}:{minute:02d}"

    def validate(self):
        # L-N is a StarHub timetable expression, not a croniter range.
        if not 1 <= self.nth <= 27:
            raise ValueError("invalid month-end offset")

    def _boundary(self, year, month):
        day = calendar.monthrange(year, month)[1] - self.nth + 1
        return pendulum.datetime(year, month, day, self.hour, self.minute, tz=self._timezone).in_timezone("UTC")

    def _get_next(self, current):
        local = current.in_timezone(self._timezone)
        boundary = self._boundary(local.year, local.month)
        if boundary > current:
            return boundary
        month = local.month % 12 + 1
        return self._boundary(local.year + (local.month == 12), month)

    def _get_prev(self, current):
        local = current.in_timezone(self._timezone)
        boundary = self._boundary(local.year, local.month)
        if boundary < current:
            return boundary
        month = (local.month - 2) % 12 + 1
        return self._boundary(local.year - (local.month == 1), month)

    def _align_to_next(self, current):
        previous = self._get_prev(current + timedelta(microseconds=1))
        return current if previous == current else self._get_next(current)

    def _align_to_prev(self, current):
        following = self._get_next(current - timedelta(microseconds=1))
        return current if following == current else self._get_prev(current)

    def serialize(self):
        from airflow.serialization.serialized_objects import encode_timezone
        return {"nth": self.nth, "hour": self.hour, "minute": self.minute,
                "timezone": encode_timezone(self._timezone)}

    @classmethod
    def deserialize(cls, data):
        from airflow.serialization.serialized_objects import decode_timezone
        return cls(nth=data["nth"], hour=data["hour"], minute=data["minute"],
                   timezone=decode_timezone(data["timezone"]))


class StarHubMonthlyTimetablePlugin(AirflowPlugin):
    name = "starhub_monthly_timetable"
    timetables = [MonthlyFromEndTimetable]
