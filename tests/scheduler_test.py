import calendar
import datetime
from unittest import mock

import pytest
import pytz
from croniter.croniter import CroniterBadDateError

from testifycompat import assert_equal
from testifycompat import assert_gt
from testifycompat import assert_gte
from testifycompat import assert_lte
from testifycompat import run
from testifycompat import setup
from testifycompat import TestCase
from tests import testingutils
from tron import scheduler
from tron.config import config_utils
from tron.config import schedule_parse
from tron.config.config_utils import NullConfigContext
from tron.config.schedule_parse import parse_groc_expression
from tron.utils import timeutils


class TestSchedulerFromConfig(TestCase):
    """A job without its own time_zone gets the server's zone (US/Pacific),
    as MASTER.yaml sets it and jobs inherit it.
    """

    def test_cron_scheduler(self):
        pacific = pytz.timezone("US/Pacific")
        line = "cron */5 * * 7,8 *"
        config_context = mock.Mock(path="test", job_name=None)
        config = schedule_parse.valid_schedule(line, config_context)
        sched = scheduler.scheduler_from_config(
            config=config,
            time_zone=pacific,
        )
        start_time = datetime.datetime(2012, 3, 14, 15, 9, 26)
        next_time = sched.next_run_time(start_time)
        assert_equal(
            next_time,
            pacific.localize(datetime.datetime(2012, 7, 1, 0)),
        )
        assert_equal(str(sched), "cron */5 * * 7,8 *")

    def test_predefined_cron_scheduler_preserves_fixed_midnight(self):
        config_context = config_utils.ConfigContext(
            path="test",
            nodes=(),
            command_context={},
            namespace="test",
            job_name="hello",
        )
        config = schedule_parse.valid_schedule("cron @daily", config_context)
        sched = scheduler.scheduler_from_config(config=config, time_zone=None)

        next_time = sched.next_run_time(datetime.datetime(2020, 1, 1))

        assert_equal(next_time, datetime.datetime(2020, 1, 2))
        assert_equal(str(sched), "cron @daily")

    def test_daily_scheduler(self):
        pacific = pytz.timezone("US/Pacific")
        config_context = config_utils.NullConfigContext
        line = "daily 17:32 MWF"
        config = schedule_parse.valid_schedule(line, config_context)
        sched = scheduler.scheduler_from_config(
            config=config,
            time_zone=pacific,
        )
        assert_equal(sched.time_spec.hours, [17])
        assert_equal(sched.time_spec.minutes, [32])
        start_time = datetime.datetime(2012, 3, 14, 15, 9, 26)
        for day in [14, 16, 19]:
            next_time = sched.next_run_time(start_time)
            assert_equal(
                next_time,
                pacific.localize(datetime.datetime(2012, 3, day, 17, 32)),
            )
            start_time = next_time

        assert_equal(str(sched), "daily 17:32 MWF")


class TestCronSchedulerImpossibleDate(TestCase):
    def test_impossible_date_raises_instead_of_infinite_loop(self):
        """Feb 30 can never match. Croniter must raise rather than loop forever."""
        sched = scheduler.CronScheduler(cron_expression="0 0 30 2 *")
        start_time = datetime.datetime(2024, 1, 1)
        with pytest.raises(CroniterBadDateError):
            sched.next_run_time(start_time)

    def test_hash_id_participates_in_equality(self):
        original = scheduler.CronScheduler("H * * * *", hash_id="ns.old")
        renamed = scheduler.CronScheduler("H * * * *", hash_id="ns.new")
        same = scheduler.CronScheduler("H * * * *", hash_id="ns.old")

        assert original != renamed
        assert original == same


class GeneralSchedulerTestCase(testingutils.MockTimeTestCase):

    now = datetime.datetime(2012, 3, 14, 15, 0)

    def expected_time(self, date):
        return pytz.timezone("US/Pacific").localize(
            datetime.datetime.combine(date, datetime.time(14, 30)),
        )

    @setup
    def build_scheduler(self):
        self.scheduler = scheduler.GeneralScheduler(
            timestr="14:30",
            time_zone=pytz.timezone("US/Pacific"),
        )
        one_day = datetime.timedelta(days=1)
        self.today = self.now.date()
        self.yesterday = self.now - one_day
        self.tomorrow = self.now + one_day

    def test_next_run_time(self):
        next_run = self.scheduler.next_run_time(timeutils.current_time())
        assert_equal(self.expected_time(self.tomorrow), next_run)

        next_run = self.scheduler.next_run_time(self.yesterday)
        assert_equal(self.expected_time(self.today), next_run)

    @mock.patch("tron.scheduler.get_jitter", autospec=True)
    def test_next_run_time_with_jitter(self, mock_jitter):
        mock_jitter.return_value = delta = datetime.timedelta(seconds=-300)
        self.scheduler.jitter = datetime.timedelta(seconds=400)
        expected = self.expected_time(self.tomorrow) + delta
        next_run_time = self.scheduler.next_run_time(None)
        assert_equal(next_run_time, expected)

    def test__str__(self):
        assert_equal(str(self.scheduler), "daily ")

    def test__str__with_jitter(self):
        self.scheduler.jitter = datetime.timedelta(seconds=300)
        assert_equal(str(self.scheduler), "daily  (+/- 0:05:00)")


class GeneralSchedulerTimeTestBase(testingutils.MockTimeTestCase):

    now = datetime.datetime(2012, 3, 14, 15, 9, 26)

    @setup
    def build_scheduler(self):
        self.scheduler = scheduler.GeneralScheduler(
            timestr="14:30",
            time_zone=pytz.timezone("US/Pacific"),
        )


class GeneralSchedulerTodayTest(GeneralSchedulerTimeTestBase):

    now = datetime.datetime(2012, 3, 14, 12, 0)

    def test(self):
        # If we schedule a job for later today, it should run today
        run_time = self.scheduler.next_run_time(self.now)
        next_run_date = run_time.date()

        assert_equal(next_run_date, self.now.date())
        earlier_time = pytz.timezone("US/Pacific").localize(
            datetime.datetime(
                self.now.year,
                self.now.month,
                self.now.day,
                hour=13,
            )
        )
        assert_lte(earlier_time, run_time)


class GeneralSchedulerTomorrowTest(GeneralSchedulerTimeTestBase):

    now = datetime.datetime(2012, 3, 14, 15, 0)

    def test(self):
        # If we schedule a job for later today, it should run today
        run_time = self.scheduler.next_run_time(self.now)
        next_run_date = run_time.date()
        tomorrow = self.now.date() + datetime.timedelta(days=1)

        assert_equal(next_run_date, tomorrow)
        earlier_time = pytz.timezone("US/Pacific").localize(
            datetime.datetime(
                year=tomorrow.year,
                month=tomorrow.month,
                day=tomorrow.day,
                hour=13,
            )
        )
        assert_lte(earlier_time, run_time)


class GeneralSchedulerLongJobRunTest(GeneralSchedulerTimeTestBase):

    now = datetime.datetime(2012, 3, 14, 12, 0)

    def test_long_jobs_dont_wedge_scheduler(self):
        # Advance days twice as fast as they are scheduled, demonstrating
        # that the scheduler will put things in the past if that's where
        # they belong, and run them as fast as possible

        last_run = self.scheduler.next_run_time(None)
        for i in range(10):
            next_run = self.scheduler.next_run_time(last_run)
            assert_equal(next_run, last_run + datetime.timedelta(days=1))

            self.now += datetime.timedelta(days=2)
            last_run = next_run


class SchedulerDSTTestBase:
    """DST and time zone tests that every scheduler implementation must pass,
    to ensure equivalent behavior. Subclasses implement make_scheduler().
    """

    def make_scheduler(self, time_zone, hour, minute):
        """Return a scheduler that runs daily at the given wall-clock time."""
        raise NotImplementedError()

    def test_fall_back(self):
        """This test checks the behavior of the scheduler at the daylight
        savings time 'fall back' point, when the system time zone changes
        from (e.g.) PDT to PST.
        """
        pacific = pytz.timezone("US/Pacific")
        sch = self.make_scheduler(pacific, 1, 30)

        # Exact crossover time:
        # datetime.datetime(2011, 11, 6, 9, 0, 0, tzinfo=pytz.utc)
        # This test starts before it, while Pacific time is still PDT.
        start = pacific.localize(datetime.datetime(2011, 11, 6, 0, 50))

        # The first 01:30 is in PDT. The scheduler should not run again at the
        # repeated 01:30 in PST after the clocks fall back.
        first_run = sch.next_run_time(start)
        assert_equal(
            first_run,
            pacific.localize(datetime.datetime(2011, 11, 6, 1, 30), is_dst=True),
        )
        assert_equal(first_run.isoformat(), "2011-11-06T01:30:00-07:00")

        # After the first 01:30, the next run should be 01:30 PST the next day.
        next_run = sch.next_run_time(first_run)
        assert_equal(
            next_run,
            pacific.localize(datetime.datetime(2011, 11, 7, 1, 30)),
        )
        assert_equal(next_run.isoformat(), "2011-11-07T01:30:00-08:00")

    def test_correct_time(self):
        utc = pytz.timezone("UTC")
        sch = self.make_scheduler(utc, 0, 0)
        start = utc.localize(datetime.datetime(2012, 1, 15, 22, 45))

        assert_equal(
            sch.next_run_time(start),
            utc.localize(datetime.datetime(2012, 1, 16, 0, 0, 0)),
        )

    def test_spring_forward(self):
        """This test checks the behavior of the scheduler at the daylight
        savings time 'spring forward' point, when the system time zone changes
        from (e.g.) PST to PDT.
        """
        pacific = pytz.timezone("US/Pacific")
        sch = self.make_scheduler(pacific, 2, 30)

        # Exact crossover time:
        # datetime.datetime(2011, 3, 13, 10, 0, 0, tzinfo=pytz.utc)
        # This test starts before it, while Pacific time is still PST.
        start = pacific.localize(datetime.datetime(2011, 3, 13, 1, 50))

        # 02:30 does not exist on this date, so run at 03:30 instead.
        first_run = sch.next_run_time(start)
        assert_equal(
            first_run,
            pacific.localize(datetime.datetime(2011, 3, 13, 3, 30)),
        )
        assert_equal(first_run.isoformat(), "2011-03-13T03:30:00-07:00")
        assert_equal(first_run.astimezone(pytz.utc).isoformat(), "2011-03-13T10:30:00+00:00")

        # Once Pacific time is in PDT, the next run returns to 02:30.
        assert_equal(
            sch.next_run_time(first_run),
            pacific.localize(datetime.datetime(2011, 3, 14, 2, 30)),
        )

    def test_handles_tz_specific_jobs_with_tz_specific_start_time(self):
        utc = pytz.timezone("UTC")
        sch = self.make_scheduler(utc, 1, 30)
        start = utc.localize(datetime.datetime(2012, 1, 15, 0, 45))

        assert_equal(
            sch.next_run_time(start),
            utc.localize(datetime.datetime(2012, 1, 15, 1, 30)),
        )

    def test_handles_unsetting_the_time_zone(self):
        """No configured time zone preserves naive system-local scheduling."""
        sch = self.make_scheduler(None, 1, 30)
        start = datetime.datetime(2012, 1, 15, 3, 45)

        next_run = sch.next_run_time(start)

        assert_equal(next_run, datetime.datetime(2012, 1, 16, 1, 30))
        assert next_run.tzinfo is None

    def test_defaults_to_system_local_time_when_no_time_zone_is_configured(self):
        """No configured time zone retains Tron's legacy system-local default."""
        sch = self.make_scheduler(None, 1, 30)
        assert sch.time_zone is None
        now = datetime.datetime(2012, 1, 15, 0, 45)

        with mock.patch.object(timeutils, "current_time", lambda tz=None: now):
            next_run = sch.next_run_time(None)

        assert_equal(next_run, datetime.datetime(2012, 1, 15, 1, 30))
        assert next_run.tzinfo is None

    def test_handles_changing_the_time_zone(self):
        """With a configured time zone, the schedule is interpreted against
        that zone's wall clock, regardless of the time zone of the start_time
        passed to next_run_time, and the result is returned in the configured
        time zone. So a time zone change migrates run times to the new zone
        once, rather than keeping the old zone's representation forever.
        """
        utc = pytz.timezone("UTC")
        pacific = pytz.timezone("US/Pacific")
        sch = self.make_scheduler(pacific, 1, 30)
        start = utc.localize(datetime.datetime(2012, 1, 15, 22, 45))

        # The start time is 22:45 UTC, i.e. 14:45 Pacific. The next 01:30
        # Pacific is the following morning, i.e. 09:30 UTC. The scheduler
        # must not interpret "01:30" relative to the start_time's (UTC)
        # wall clock, and must hand back a datetime in the configured zone,
        # not the start_time's.
        next_run = sch.next_run_time(start)
        assert_equal(
            next_run,
            pacific.localize(datetime.datetime(2012, 1, 16, 1, 30)),
        )
        assert_equal(next_run.tzinfo.zone, "US/Pacific")

        # Feeding the new-zone run time back in, the result stays in the
        # configured zone: the old-zone representation does not persist
        # beyond the first run scheduled after the change.
        second_run = sch.next_run_time(next_run)
        assert_equal(
            second_run,
            pacific.localize(datetime.datetime(2012, 1, 17, 1, 30)),
        )
        assert_equal(second_run.tzinfo.zone, "US/Pacific")

    def test_legacy_naive_run_time_interpreted_in_server_time_zone(self):
        """Before time zones were set in MASTER config, run times were
        stored as naive server-local wall times. When such a run time is
        restored from DynamoDB state and fed back in as start_time, it is
        interpreted in self.time_zone (inherited from MASTER), and the
        result is timezone-aware in that zone, so the job migrates off the
        naive loop for good.
        """
        pacific = pytz.timezone("US/Pacific")
        sch = self.make_scheduler(pacific, 1, 30)

        # A naive run_time from legacy state: a server-local wall time.
        start = datetime.datetime(2012, 1, 15, 2, 50)

        next_run = sch.next_run_time(start)
        assert_equal(
            next_run,
            pacific.localize(datetime.datetime(2012, 1, 16, 1, 30)),
        )
        assert_equal(next_run.tzinfo.zone, "US/Pacific")

        # Feeding the now-aware run time back in keeps it in the server zone.
        second_run = sch.next_run_time(next_run)
        assert_equal(
            second_run,
            pacific.localize(datetime.datetime(2012, 1, 17, 1, 30)),
        )
        assert_equal(second_run.tzinfo.zone, "US/Pacific")

    def test_first_run_time_is_seeded_in_server_time_zone(self):
        """A job with no runs (newly created, or re-enabled) seeds start_time
        with the current time, so its run times are timezone-aware in the
        inherited server time zone from the very first run.
        """
        pacific = pytz.timezone("US/Pacific")
        sch = self.make_scheduler(pacific, 1, 30)
        now = pacific.localize(datetime.datetime(2012, 1, 15, 2, 50))

        with mock.patch.object(timeutils, "current_time", lambda tz=None: now):
            next_run = sch.next_run_time(None)

        assert_equal(
            next_run,
            pacific.localize(datetime.datetime(2012, 1, 16, 1, 30)),
        )
        assert_equal(next_run.tzinfo.zone, "US/Pacific")


class GeneralSchedulerDSTTest(SchedulerDSTTestBase, TestCase):
    def make_scheduler(self, time_zone, hour, minute):
        return scheduler.GeneralScheduler(
            timestr="%02d:%02d" % (hour, minute),
            time_zone=time_zone,
        )


class CronSchedulerDSTTest(SchedulerDSTTestBase, TestCase):
    def make_scheduler(self, time_zone, hour, minute):
        return scheduler.CronScheduler(
            "%d %d * * *" % (minute, hour),
            time_zone=time_zone,
        )

    def test_2027_nonexistent_time_has_canonical_local_representation(self):
        pacific = pytz.timezone("US/Pacific")
        sch = scheduler.CronScheduler("30 2 * * *", time_zone=pacific)
        start = pacific.localize(datetime.datetime(2027, 3, 14, 1, 45))

        first_run = sch.next_run_time(start)
        assert_equal(first_run.isoformat(), "2027-03-14T03:30:00-07:00")
        assert_equal(first_run.astimezone(pytz.utc).isoformat(), "2027-03-14T10:30:00+00:00")

        next_run = sch.next_run_time(first_run)
        assert_equal(next_run.isoformat(), "2027-03-15T02:30:00-07:00")
        assert_equal(next_run.astimezone(pytz.utc).isoformat(), "2027-03-15T09:30:00+00:00")

    def test_2027_subhourly_runs_after_spring_gap_are_canonical(self):
        pacific = pytz.timezone("US/Pacific")
        sch = scheduler.CronScheduler("*/15 * * * *", time_zone=pacific)
        start = pacific.localize(datetime.datetime(2027, 3, 14, 1, 45))

        first_run = sch.next_run_time(start)
        assert_equal(first_run.isoformat(), "2027-03-14T03:00:00-07:00")
        assert_equal(first_run.astimezone(pytz.utc).isoformat(), "2027-03-14T10:00:00+00:00")

        next_run = sch.next_run_time(first_run)
        assert_equal(next_run.isoformat(), "2027-03-14T03:15:00-07:00")
        assert_equal(next_run.astimezone(pytz.utc).isoformat(), "2027-03-14T10:15:00+00:00")


def parse_groc(config):
    config = schedule_parse.ConfigGenericSchedule("groc daily", config, None)
    return parse_groc_expression(config, NullConfigContext)


def scheduler_from_config(config):
    return scheduler.scheduler_from_config(
        parse_groc(config),
        pytz.timezone("US/Pacific"),
    )


class ComplexParserTest(testingutils.MockTimeTestCase):

    now = datetime.datetime(2011, 6, 1)
    # June 1 is well away from DST transitions, so wall-clock arithmetic
    # in the results is stable.
    pacific = pytz.timezone("US/Pacific")

    def test_parse_all(self):
        config_string = "1st,2nd,3rd,4th monday,Tue of march,apr,September at 00:00"
        cfg = parse_groc(config_string)
        assert_equal(cfg.ordinals, {1, 2, 3, 4})
        assert_equal(cfg.monthdays, None)
        assert_equal(cfg.weekdays, {1, 2})
        assert_equal(cfg.months, {3, 4, 9})
        assert_equal(cfg.timestr, "00:00")
        assert_equal(
            scheduler_from_config(config_string),
            scheduler_from_config(config_string),
        )

    def test_parse_no_weekday(self):
        cfg = parse_groc(
            "1st,2nd,3rd,10th day of march,apr,September at 00:00",
        )
        assert_equal(cfg.ordinals, None)
        assert_equal(cfg.monthdays, {1, 2, 3, 10})
        assert_equal(cfg.weekdays, None)
        assert_equal(cfg.months, {3, 4, 9})
        assert_equal(cfg.timestr, "00:00")

    def test_parse_no_month(self):
        cfg = parse_groc("1st,2nd,3rd,10th day at 00:00")
        assert_equal(cfg.ordinals, None)
        assert_equal(cfg.monthdays, {1, 2, 3, 10})
        assert_equal(cfg.weekdays, None)
        assert_equal(cfg.months, None)
        assert_equal(cfg.timestr, "00:00")

    def test_parse_monthly(self):
        for test_str in ("1st day", "1st day of month"):
            cfg = parse_groc(test_str)
            assert_equal(cfg.ordinals, None)
            assert_equal(cfg.monthdays, {1})
            assert_equal(cfg.weekdays, None)
            assert_equal(cfg.months, None)
            assert_equal(cfg.timestr, "00:00")

    def test_wildcards(self):
        cfg = parse_groc("every day")
        assert_equal(cfg.ordinals, None)
        assert_equal(cfg.monthdays, None)
        assert_equal(cfg.weekdays, None)
        assert_equal(cfg.months, None)
        assert_equal(cfg.timestr, "00:00")

    def test_daily(self):
        sch = scheduler_from_config("every day")
        next_run_date = sch.next_run_time(None)

        assert_gte(next_run_date, pytz.timezone("US/Pacific").localize(self.now))
        assert_equal(next_run_date.month, 6)
        assert_equal(next_run_date.day, 2)
        assert_equal(next_run_date.hour, 0)

    def test_daily_with_time(self):
        sch = scheduler_from_config("every day at 02:00")
        next_run_date = sch.next_run_time(None)

        assert_gte(next_run_date, pytz.timezone("US/Pacific").localize(self.now))
        assert_equal(next_run_date.year, self.now.year)
        assert_equal(next_run_date.month, 6)
        assert_equal(next_run_date.day, 1)
        assert_equal(next_run_date.hour, 2)
        assert_equal(next_run_date.minute, 0)

    def test_weekly(self):
        sch = scheduler_from_config("every monday at 01:00")
        next_run_date = sch.next_run_time(None)

        assert_gte(next_run_date, pytz.timezone("US/Pacific").localize(self.now))
        assert_equal(
            calendar.weekday(
                next_run_date.year,
                next_run_date.month,
                next_run_date.day,
            ),
            0,
        )

    def test_weekly_in_month(self):
        sch = scheduler_from_config("every monday of January at 00:01")
        next_run_date = sch.next_run_time(None)

        assert_gte(next_run_date, pytz.timezone("US/Pacific").localize(self.now))
        assert_equal(next_run_date.year, self.now.year + 1)
        assert_equal(next_run_date.month, 1)
        assert_equal(next_run_date.hour, 0)
        assert_equal(next_run_date.minute, 1)
        assert_equal(
            calendar.weekday(
                next_run_date.year,
                next_run_date.month,
                next_run_date.day,
            ),
            0,
        )

    def test_monthly(self):
        sch = scheduler_from_config("1st day")
        next_run_date = sch.next_run_time(None)

        assert_gt(next_run_date, pytz.timezone("US/Pacific").localize(self.now))
        assert_equal(next_run_date.month, 7)


if __name__ == "__main__":
    run()
