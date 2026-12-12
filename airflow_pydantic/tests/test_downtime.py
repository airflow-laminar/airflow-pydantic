import ast
from datetime import UTC, datetime, time, timedelta

import pytest
from pydantic import ValidationError

from airflow_pydantic import BalancerConfiguration, Downtime, Host, current_downtime
from airflow_pydantic.airflow import PoolNotFound
from airflow_pydantic.core.render.utils import _get_parts_from_value
from airflow_pydantic.testing import pools


def utc(*args):
    return datetime(*args, tzinfo=UTC)


def test_cron_window_uses_nth_weekday_and_excludes_its_end():
    # Monthly patch window: first Sunday at 01:15 UTC for two hours. December 2026 starts on a Tuesday.
    patch_window = Downtime(cron="15 1 * * 0#1", duration=timedelta(hours=2))
    assert patch_window.current(utc(2026, 12, 6, 1, 15)) == (utc(2026, 12, 6, 1, 15), utc(2026, 12, 6, 3, 15))
    assert patch_window.active(utc(2026, 12, 6, 3, 14, 59))
    assert not patch_window.active(utc(2026, 12, 6, 3, 15))
    assert not patch_window.active(utc(2026, 12, 6, 1, 14, 59))
    assert not patch_window.active(utc(2026, 12, 13, 2))


def test_cron_window_follows_local_time_across_daylight_saving():
    reboot = Downtime(cron="5 5 * * 6", duration=timedelta(minutes=30), timezone="America/New_York")
    # 05:05 New York is 10:05 UTC in winter and 09:05 UTC in summer.
    assert reboot.active(utc(2026, 3, 7, 10, 10))
    assert not reboot.active(utc(2026, 3, 7, 9, 10))
    assert reboot.active(utc(2026, 3, 14, 9, 10))
    assert not reboot.active(utc(2026, 3, 14, 10, 10))


def test_days_window_can_end_the_next_day():
    overnight = Downtime(days=["Saturday"], start=time(23), end=time(1))
    assert overnight.days == ["sat"]
    assert overnight.current(utc(2026, 12, 13, 0, 30)) == (utc(2026, 12, 12, 23), utc(2026, 12, 13, 1))
    assert not overnight.active(utc(2026, 12, 12, 22, 59))
    assert not overnight.active(utc(2026, 12, 13, 1))
    assert not overnight.active(utc(2026, 12, 13, 23, 30))


@pytest.mark.parametrize(
    "fields",
    [
        {"cron": "0 2 * * *"},
        {"cron": "0 2 * * *", "duration": timedelta(0)},
        {"cron": "not a cron", "duration": timedelta(hours=1)},
        {"cron": "0 2 * * *", "duration": timedelta(hours=1), "days": ["sun"]},
        {"days": ["sun"], "start": time(2)},
        {"days": ["sun"], "start": time(2), "end": time(2)},
        {"days": ["sun"], "start": time(2), "end": time(3), "duration": timedelta(hours=1)},
        {"days": ["funday"], "start": time(2), "end": time(3)},
        {"cron": "0 2 * * *", "duration": timedelta(hours=1), "timezone": "Mars/Olympus"},
        {},
    ],
)
def test_invalid_windows_are_rejected(fields):
    with pytest.raises(ValidationError):
        Downtime(**fields)


def test_current_downtime_returns_the_window_that_ends_last():
    short = Downtime(cron="0 5 * * *", duration=timedelta(minutes=10))
    long = Downtime(days=["sat"], start=time(4), end=time(7))
    at = utc(2026, 12, 12, 5, 5)
    assert current_downtime([short, long], at) == (utc(2026, 12, 12, 4), utc(2026, 12, 12, 7))
    assert current_downtime([short, long], utc(2026, 12, 12, 8)) is None
    assert current_downtime([], at) is None


def test_tag_windows_merge_into_matching_hosts_once():
    weekly = Downtime(cron="5 5 * * 6", duration=timedelta(minutes=30), timezone="America/New_York")
    patching = Downtime(cron="15 1 * * 0#1", duration=timedelta(hours=2))
    own = Downtime(days=["sun"], start=time(3), end=time(4))
    with pools(side_effect=PoolNotFound()):
        balancer = BalancerConfiguration(
            hosts=[
                Host(name="uat1", tags=["uat", "uat-supervisor"], downtime=[own]),
                Host(name="prd1", tags=["prod"]),
                Host(name="other", tags=["dev"]),
            ],
            downtime={"uat*": [weekly], "prod": [patching]},
        )
        again = BalancerConfiguration.model_validate(balancer.model_dump())
    hosts = {host.name: host.downtime for host in balancer.hosts}
    assert hosts == {"uat1": [own, weekly], "prd1": [patching], "other": []}
    assert {host.name: host.downtime for host in again.hosts} == hosts
    assert balancer.select_host(name="uat1").downtime == [own, weekly]


def test_rendered_host_keeps_its_downtime():
    windows = [
        Downtime(cron="15 1 * * 0#1", duration=timedelta(hours=2)),
        Downtime(days=["sat"], start=time(5), end=time(5, 30), timezone="America/New_York"),
    ]
    with pools(side_effect=PoolNotFound()):
        merged = BalancerConfiguration(hosts=[Host(name="uat1", tags=["uat"])], downtime={"uat": windows}).hosts[0]
    # Rendering emits only set fields, so merged windows must count as set.
    assert "downtime" in merged.model_fields_set
    imports, value = _get_parts_from_value("host", Host(name=merged.name, downtime=merged.downtime))
    module = ast.Module(body=[*imports, ast.Assign(targets=[ast.Name(id="host", ctx=ast.Store())], value=value)], type_ignores=[])
    namespace = {}
    exec(ast.unparse(ast.fix_missing_locations(module)), namespace)
    assert namespace["host"].downtime == windows
