import asyncio
import inspect
import sys
import traceback
from dataclasses import dataclass
from datetime import datetime, time, timedelta
from typing import Callable, Optional, Tuple

from .logger import logger

_ALLOWED_SCHEDULER_PARAMS = frozenset(("db", "cache", "app", "state"))
_SCHEDULER_HELP = (
    "scheduler functions may only declare parameters named 'db', 'cache', "
    "'app' or 'state'"
)


@dataclass(frozen=True)
class SchedulerSpec:
    fn: Callable
    mode: str
    injection: Tuple[str, ...]
    every: Optional[int] = None
    at_times: Tuple[Tuple[int, int], ...] = ()
    days_of_week: Tuple[int, ...] = ()
    days_of_month: Tuple[int, ...] = ()

    @property
    def name(self) -> str:
        module = getattr(self.fn, "__module__", None) or "<module>"
        qualname = getattr(self.fn, "__qualname__", None) or repr(self.fn)
        return f"{module}:{qualname}"


def _is_int(value) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _validate_at_times(value):
    if isinstance(value, (str, bytes, bytearray)) or not isinstance(
        value, (list, tuple)
    ):
        raise ValueError(
            "[flameo] scheduler 'at_times' must be a list or tuple of "
            "[hour, minute] pairs"
        )
    if not value:
        raise ValueError("[flameo] scheduler 'at_times' cannot be empty")
    times = []
    for index, pair in enumerate(value):
        if isinstance(pair, (str, bytes, bytearray)) or not isinstance(
            pair, (list, tuple)
        ) or len(pair) != 2:
            raise ValueError(
                f"[flameo] scheduler 'at_times[{index}]' must be a two-item "
                "list or tuple: [hour, minute]"
            )
        hour, minute = pair
        if not _is_int(hour) or not _is_int(minute):
            raise ValueError(
                f"[flameo] scheduler 'at_times[{index}]' hour and minute "
                "must be integers"
            )
        if not 0 <= hour <= 23:
            raise ValueError(
                f"[flameo] scheduler 'at_times[{index}]' hour must be "
                "between 0 and 23"
            )
        if not 0 <= minute <= 59:
            raise ValueError(
                f"[flameo] scheduler 'at_times[{index}]' minute must be "
                "between 0 and 59"
            )
        times.append((hour, minute))
    return tuple(sorted(set(times)))


def _validate_days(value, name, maximum):
    if isinstance(value, (str, bytes, bytearray)) or not isinstance(
        value, (list, tuple)
    ):
        raise ValueError(
            f"[flameo] scheduler '{name}' must be a list or tuple of integers"
        )
    if not value:
        raise ValueError(f"[flameo] scheduler '{name}' cannot be empty")
    days = []
    for index, day in enumerate(value):
        if not _is_int(day):
            raise ValueError(
                f"[flameo] scheduler '{name}[{index}]' must be an integer"
            )
        if not 1 <= day <= maximum:
            raise ValueError(
                f"[flameo] scheduler '{name}[{index}]' must be between "
                f"1 and {maximum}"
            )
        days.append(day)
    return tuple(sorted(set(days)))


def validate_scheduler_options(
    *,
    startup=None,
    every=None,
    at_times=None,
    days_of_week=None,
    days_of_month=None,
):
    if startup is not None and not isinstance(startup, bool):
        raise ValueError("[flameo] scheduler 'startup' must be a boolean")

    if every is not None:
        if not _is_int(every):
            raise ValueError("[flameo] scheduler 'every' must be an integer")
        if every <= 0:
            raise ValueError("[flameo] scheduler 'every' must be greater than 0")

    parsed_times = None
    if at_times is not None:
        parsed_times = _validate_at_times(at_times)

    weekdays = ()
    if days_of_week is not None:
        weekdays = _validate_days(days_of_week, "days_of_week", 7)

    monthdays = ()
    if days_of_month is not None:
        monthdays = _validate_days(days_of_month, "days_of_month", 31)

    selected = []
    if startup is True:
        selected.append("startup")
    if every is not None:
        selected.append("every")
    if days_of_week is not None:
        selected.append("days_of_week")
    if days_of_month is not None:
        selected.append("days_of_month")

    if len(selected) > 1:
        raise ValueError(
            "[flameo] scheduler parameters cannot co-exist: "
            + ", ".join(selected)
        )

    if startup is True or every is not None:
        if parsed_times is not None:
            raise ValueError(
                "[flameo] scheduler 'at_times' cannot be combined with "
                "'startup' or 'every'"
            )

    if days_of_week is not None or days_of_month is not None:
        if parsed_times is None:
            raise ValueError(
                "[flameo] scheduler 'days_of_week' and 'days_of_month' "
                "require 'at_times'"
            )

    if startup is True:
        return {"mode": "startup"}
    if every is not None:
        return {"mode": "every", "every": every}
    if parsed_times is not None:
        return {
            "mode": "calendar",
            "at_times": parsed_times,
            "days_of_week": weekdays,
            "days_of_month": monthdays,
        }

    raise ValueError(
        "[flameo] scheduler requires one of: startup=True, every=<seconds>, "
        "or at_times=[[hour, minute], ...]"
    )


def scheduler_meta(fn):
    if not callable(fn):
        raise TypeError("[flameo] scheduler target must be a callable")
    if not inspect.iscoroutinefunction(fn):
        raise TypeError(
            "[flameo] scheduler functions must be async functions; "
            f"{getattr(fn, '__qualname__', fn)!r} is not async"
        )
    try:
        signature = inspect.signature(fn)
    except (TypeError, ValueError) as exc:
        raise TypeError(
            f"[flameo] scheduler function {fn!r} must have an introspectable "
            "signature"
        ) from exc

    params = list(signature.parameters.values())
    injected = []
    seen = set()
    for param in params:
        if param.kind in (
            inspect.Parameter.VAR_POSITIONAL,
            inspect.Parameter.VAR_KEYWORD,
            inspect.Parameter.POSITIONAL_ONLY,
        ):
            raise TypeError(
                "[flameo] scheduler function parameters must be normal or "
                f"keyword-only parameters; got {param.name!r}"
            )
        if param.name not in _ALLOWED_SCHEDULER_PARAMS:
            raise ValueError(
                f"[flameo] {_SCHEDULER_HELP}; got {param.name!r}"
            )
        if param.name in seen:
            raise ValueError(
                f"[flameo] duplicate scheduler parameter {param.name!r} "
                "is not allowed"
            )
        seen.add(param.name)
        injected.append(param.name)

    if "app" in seen and "state" in seen:
        raise ValueError(
            "[flameo] scheduler parameters named 'app' and 'state' cannot "
            "co-exist"
        )
    return tuple(injected)


def build_scheduler_spec(fn, options):
    injection = scheduler_meta(fn)
    return SchedulerSpec(
        fn=fn,
        mode=options["mode"],
        injection=injection,
        every=options.get("every"),
        at_times=options.get("at_times", ()),
        days_of_week=options.get("days_of_week", ()),
        days_of_month=options.get("days_of_month", ()),
    )


def local_now():
    return datetime.now()


def day_matches(spec, day) -> bool:
    if spec.days_of_week:
        # Required mapping: Sunday=1, Monday=2, ..., Saturday=7.
        weekday = (day.isoweekday() % 7) + 1
        if weekday not in spec.days_of_week:
            return False
    if spec.days_of_month and day.day not in spec.days_of_month:
        return False
    return True


def next_calendar_time(spec, after):
    if not isinstance(after, datetime):
        raise TypeError("[flameo] scheduler clock must return a datetime")
    day = after.date()
    while True:
        if day_matches(spec, day):
            for hour, minute in spec.at_times:
                target = datetime.combine(day, time(hour, minute))
                if target > after:
                    return target
        day += timedelta(days=1)


def describe_scheduler(spec) -> str:
    if spec.mode == "startup":
        return "startup"
    if spec.mode == "every":
        return f"every {spec.every} second(s)"
    times = ", ".join(f"{hour:02d}:{minute:02d}" for hour, minute in spec.at_times)
    days = ""
    if spec.days_of_week:
        days = " on days_of_week=" + str(list(spec.days_of_week))
    elif spec.days_of_month:
        days = " on days_of_month=" + str(list(spec.days_of_month))
    return f"at_times={times}{days}"


def log_scheduler_failure(spec, exc):
    detail = "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))
    message = (
        f"[flameo] scheduler {spec.name} failed ({describe_scheduler(spec)})\n"
        f"{detail}"
    )
    logger.error("%s", message)
    print(message, file=sys.stderr, flush=True)


async def run_scheduler(spec, invoke, *, now=None, sleep=None):
    clock = now or local_now
    sleeper = sleep or asyncio.sleep

    if spec.mode == "startup":
        await invoke()
        return

    if spec.mode == "every":
        while True:
            await sleeper(spec.every)
            await invoke()

    last_target = None
    while True:
        current = clock()
        anchor = current
        if last_target is not None and last_target > anchor:
            anchor = last_target
        target = next_calendar_time(spec, anchor)
        while True:
            current = clock()
            delay = (target - current).total_seconds()
            if delay <= 0:
                break
            await sleeper(delay)
        await invoke()
        last_target = target
