import asyncio
from datetime import datetime, timedelta

import pytest

from flameo import Router
from flameo.schedulers import (
    build_scheduler_spec,
    day_matches,
    next_calendar_time,
    run_scheduler,
    validate_scheduler_options,
)


async def _noop_scheduler():
    return None


def _make_spec(**options):
    return build_scheduler_spec(
        _noop_scheduler, validate_scheduler_options(**options)
    )


def test_scheduler_flag_default_and_validation(app_factory):
    assert app_factory().scheduler_enabled is False
    assert app_factory(scheduler=True).scheduler_enabled is True
    with pytest.raises(ValueError, match="scheduler must be a boolean"):
        app_factory(scheduler="yes")


def test_scheduler_option_validation_and_conflicts(app_factory):
    app = app_factory()

    with pytest.raises(ValueError, match="requires one of"):
        app.scheduler()
    with pytest.raises(ValueError, match="startup.*boolean"):
        app.scheduler(startup=1)
    with pytest.raises(ValueError, match="cannot co-exist"):
        app.scheduler(startup=True, every=5)
    with pytest.raises(ValueError, match="cannot co-exist"):
        app.scheduler(startup=True, at_times=[[0, 0]], days_of_week=[1])
    with pytest.raises(ValueError, match="cannot co-exist"):
        app.scheduler(every=5, at_times=[[0, 0]], days_of_month=[1])
    with pytest.raises(ValueError, match="cannot co-exist"):
        app.scheduler(at_times=[[0, 0]], days_of_week=[1], days_of_month=[1])
    with pytest.raises(ValueError, match="cannot be combined"):
        app.scheduler(startup=True, at_times=[[0, 0]])
    with pytest.raises(ValueError, match="cannot be combined"):
        app.scheduler(every=5, at_times=[[0, 0]])
    with pytest.raises(ValueError, match="require 'at_times'"):
        app.scheduler(days_of_week=[1])
    with pytest.raises(ValueError, match="require 'at_times'"):
        app.scheduler(days_of_month=[1])

    for value in (0, -1, True, 1.5, "1"):
        with pytest.raises(ValueError, match="'every' must be"):
            app.scheduler(every=value)

    with pytest.raises(ValueError, match="cannot be empty"):
        app.scheduler(at_times=[])
    with pytest.raises(ValueError, match="two-item"):
        app.scheduler(at_times=[[1]])
    with pytest.raises(ValueError, match="hour and minute must be integers"):
        app.scheduler(at_times=[["1", 0]])
    with pytest.raises(ValueError, match="hour must be between 0 and 23"):
        app.scheduler(at_times=[[24, 0]])
    with pytest.raises(ValueError, match="minute must be between 0 and 59"):
        app.scheduler(at_times=[[0, 60]])
    with pytest.raises(ValueError, match="'at_times' must be"):
        app.scheduler(at_times="12:00")
    with pytest.raises(ValueError, match="'days_of_week' cannot be empty"):
        app.scheduler(at_times=[[0, 0]], days_of_week=[])
    with pytest.raises(ValueError, match="days_of_week.*between 1 and 7"):
        app.scheduler(at_times=[[0, 0]], days_of_week=[0])
    with pytest.raises(ValueError, match="days_of_month.*between 1 and 31"):
        app.scheduler(at_times=[[0, 0]], days_of_month=[32])
    with pytest.raises(ValueError, match="days_of_month.*must be an integer"):
        app.scheduler(at_times=[[0, 0]], days_of_month=[True])


def test_scheduler_function_signature_validation(app_factory):
    app = app_factory()

    with pytest.raises(TypeError, match="must be async"):
        @app.scheduler(startup=True)
        def sync_job():
            return None

    with pytest.raises(ValueError, match="may only declare parameters"):
        @app.scheduler(startup=True)
        async def bad_name(req):
            return None

    with pytest.raises(ValueError, match="cannot co-exist"):
        @app.scheduler(startup=True)
        async def app_and_state(app, state):
            return None

    with pytest.raises(TypeError, match="normal or keyword-only"):
        @app.scheduler(startup=True)
        async def varargs(*args):
            return None

    with pytest.raises(TypeError, match="normal or keyword-only"):
        @app.scheduler(startup=True)
        async def positional_only(db, /):
            return None

    async def keyword_only(*, cache, app):
        return None

    assert app.scheduler(startup=True)(keyword_only) is keyword_only
    assert len(app._schedulers__) == 1
    assert app._schedulers__[0].injection == ("cache", "app")


def test_scheduler_valid_modes_and_router_deduplication(app_factory):
    app = app_factory()
    router = Router()

    @app.scheduler(startup=True)
    async def one():
        return None

    @app.scheduler(every=5)
    async def two():
        return None

    @app.scheduler(at_times=((0, 0), (13, 0), (0, 0)))
    async def three():
        return None

    @router.scheduler(at_times=[[0, 0]], days_of_week=(7, 1, 7))
    async def four():
        return None

    @router.scheduler(at_times=[[13, 0]], days_of_month=(31, 1))
    async def five():
        return None

    assert len(app._schedulers__) == 3
    assert app._schedulers__[2].at_times == ((0, 0), (13, 0))
    assert router._schedulers__[0].days_of_week == (1, 7)
    assert router._schedulers__[1].days_of_month == (1, 31)

    app.add_router("/a", router)
    app.add_router("/b", router)
    assert len(app._schedulers__) == 5


def test_weekday_mapping_and_calendar_next_time():
    dow_sun = _make_spec(at_times=[[0, 0], [13, 0]], days_of_week=[1])
    assert day_matches(dow_sun, datetime(2026, 1, 4).date())  # Sunday
    assert not day_matches(dow_sun, datetime(2026, 1, 5).date())  # Monday

    dow_sat = _make_spec(at_times=[[0, 0]], days_of_week=[7])
    assert day_matches(dow_sat, datetime(2026, 1, 10).date())  # Saturday
    assert not day_matches(dow_sat, datetime(2026, 1, 11).date())

    next_sunday = next_calendar_time(dow_sun, datetime(2026, 1, 3, 12, 0))
    assert next_sunday == datetime(2026, 1, 4, 0, 0)

    daily = _make_spec(at_times=[[13, 0], [0, 0], [13, 0]])
    assert daily.at_times == ((0, 0), (13, 0))
    assert next_calendar_time(daily, datetime(2026, 1, 1, 12, 30)) == datetime(
        2026, 1, 1, 13, 0
    )
    assert next_calendar_time(daily, datetime(2026, 1, 1, 13, 0)) == datetime(
        2026, 1, 2, 0, 0
    )

    month_end = _make_spec(at_times=[[13, 0]], days_of_month=[31])
    assert next_calendar_time(
        month_end, datetime(2026, 2, 1, 0, 1)
    ) == datetime(2026, 3, 31, 13, 0)
    assert next_calendar_time(
        month_end, datetime(2026, 1, 31, 14, 0)
    ) == datetime(2026, 3, 31, 13, 0)

    day30 = _make_spec(at_times=[[0, 0]], days_of_month=[30])
    assert next_calendar_time(
        day30, datetime(2026, 1, 31, 0, 1)
    ) == datetime(2026, 3, 30, 0, 0)


class _StopRun(Exception):
    pass


@pytest.mark.asyncio
async def test_run_scheduler_startup_runs_once_and_waits_for_every():
    calls = []

    async def invoke_startup():
        calls.append("startup")

    await run_scheduler(_make_spec(startup=True), invoke_startup)
    assert calls == ["startup"]

    now = [datetime(2026, 1, 1, 0, 0)]
    sleeps = []

    def clock():
        return now[0]

    async def sleep(delay):
        sleeps.append(delay)
        now[0] += timedelta(seconds=delay)
        await asyncio.sleep(0)

    active = 0
    max_active = 0
    every_calls = []

    async def invoke_every():
        nonlocal active, max_active
        active += 1
        max_active = max(max_active, active)
        every_calls.append(now[0])
        await asyncio.sleep(0)
        active -= 1
        if len(every_calls) == 3:
            raise _StopRun

    with pytest.raises(_StopRun):
        await run_scheduler(
            _make_spec(every=5),
            invoke_every,
            now=clock,
            sleep=sleep,
        )

    assert sleeps == [5, 5, 5]
    assert every_calls == [
        datetime(2026, 1, 1, 0, 0, 5),
        datetime(2026, 1, 1, 0, 0, 10),
        datetime(2026, 1, 1, 0, 0, 15),
    ]
    assert max_active == 1


@pytest.mark.asyncio
async def test_run_scheduler_calendar_skips_missed_times():
    now = [datetime(2026, 1, 1, 11, 0)]
    sleeps = []
    calls = []

    def clock():
        return now[0]

    async def sleep(delay):
        sleeps.append(delay)
        now[0] += timedelta(seconds=delay)

    async def invoke():
        calls.append(now[0])
        if len(calls) == 1:
            now[0] += timedelta(hours=2)
            return
        raise _StopRun

    with pytest.raises(_StopRun):
        await run_scheduler(
            _make_spec(at_times=[[12, 0], [13, 0]]),
            invoke,
            now=clock,
            sleep=sleep,
        )

    assert calls == [
        datetime(2026, 1, 1, 12, 0),
        datetime(2026, 1, 2, 12, 0),
    ]
    assert sleeps == [3600.0, 79200.0]
