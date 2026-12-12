from collections.abc import Sequence
from datetime import UTC, datetime, time, timedelta
from typing import Literal
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from croniter import croniter
from pydantic import Field, field_validator, model_validator

from ..core import BaseModel

__all__ = ("Downtime", "current_downtime")

Weekday = Literal["mon", "tue", "wed", "thu", "fri", "sat", "sun"]
_WEEKDAYS: tuple[Weekday, ...] = ("mon", "tue", "wed", "thu", "fri", "sat", "sun")


class Downtime(BaseModel):
    """A recurring window during which a host is expected to be unavailable, such as a scheduled reboot.

    Set either ``cron`` and ``duration``, or ``days``, ``start``, and ``end``.
    """

    cron: str | None = Field(default=None, description="Cron expression for the window start, evaluated in `timezone`; supports `#` and `L`")
    duration: timedelta | None = Field(default=None, description="Window length after each cron fire")
    days: list[Weekday] | None = Field(default=None, description="Weekdays on which the window starts")
    start: time | None = Field(default=None, description="Local start time on each of `days`")
    end: time | None = Field(default=None, description="Local end time; earlier than `start` means the window ends the next day")
    timezone: str = Field(default="UTC", description="IANA timezone for `cron`, `start`, and `end`")

    @field_validator("days", mode="before")
    @classmethod
    def _normalize_days(cls, value):
        if isinstance(value, str):
            value = [value]
        if isinstance(value, Sequence):
            return [day[:3].lower() if isinstance(day, str) else day for day in value]
        return value

    @field_validator("timezone")
    @classmethod
    def _validate_timezone(cls, value):
        try:
            ZoneInfo(value)
        except (ZoneInfoNotFoundError, ValueError) as error:
            raise ValueError(f"Unknown timezone: {value}") from error
        return value

    @model_validator(mode="after")
    def _validate_form(self) -> "Downtime":
        if self.cron is not None:
            if self.days is not None or self.start is not None or self.end is not None:
                raise ValueError("Set either cron and duration, or days, start, and end")
            if not croniter.is_valid(self.cron):
                raise ValueError(f"Invalid cron expression: {self.cron}")
            if self.duration is None or self.duration <= timedelta(0):
                raise ValueError("A cron downtime needs a positive duration")
        elif self.days is not None:
            if self.duration is not None:
                raise ValueError("A days downtime uses start and end, not duration")
            if self.start is None or self.end is None or self.start == self.end:
                raise ValueError("A days downtime needs different start and end times")
        else:
            raise ValueError("Set either cron and duration, or days, start, and end")
        return self

    def current(self, at: datetime | None = None) -> tuple[datetime, datetime] | None:
        """Return the UTC start and end of the window containing ``at`` (default: now), or None."""
        zone = ZoneInfo(self.timezone)
        local = (at or datetime.now(UTC)).astimezone(zone)
        if self.cron is not None and self.duration is not None:
            minute = local.replace(second=0, microsecond=0)
            start: datetime = minute if croniter.match(self.cron, minute) else croniter(self.cron, local).get_prev(datetime)
            end = start + self.duration
            return (start.astimezone(UTC), end.astimezone(UTC)) if start <= local < end else None
        days, start_time, end_time = self.days or [], self.start, self.end
        if start_time is None or end_time is None:
            return None
        for offset in (0, -1):
            day = local.date() + timedelta(days=offset)
            if _WEEKDAYS[day.weekday()] not in days:
                continue
            start = datetime.combine(day, start_time, zone)
            end = datetime.combine(day if end_time > start_time else day + timedelta(days=1), end_time, zone)
            if start <= local < end:
                return start.astimezone(UTC), end.astimezone(UTC)
        return None

    def active(self, at: datetime | None = None) -> bool:
        return self.current(at) is not None


def current_downtime(downtime: Sequence[Downtime], at: datetime | None = None) -> tuple[datetime, datetime] | None:
    """Return the active window that ends last among ``downtime``, or None."""
    windows = [window for window in (entry.current(at) for entry in downtime) if window is not None]
    return max(windows, key=lambda window: window[1]) if windows else None
