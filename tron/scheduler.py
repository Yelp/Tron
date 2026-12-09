"""
Tron schedulers

 A scheduler has a simple interface.

 class Scheduler(object):

    schedule_on_complete = <bool>

    def next_run_time(self, last_run_time):
        <returns datetime>


 next_run_time() should return a datetime which is the time the next job run
 will be run.

 schedule_on_complete is a bool that identifies if this scheduler should have
 jobs scheduled with the start_time of the previous run (False), or the
 end time of the previous run (False).
"""
import datetime
import logging
import random

from croniter import croniter

from tron.config import schedule_parse
from tron.utils import timeutils
from tron.utils import trontimespec

log = logging.getLogger(__name__)


def scheduler_from_config(config, time_zone, job_name=None):
    """A factory for creating a scheduler from a configuration object."""
    if isinstance(config, schedule_parse.ConfigGrocScheduler):
        return GeneralScheduler(
            time_zone=time_zone,
            timestr=config.timestr or "00:00",
            ordinals=config.ordinals,
            monthdays=config.monthdays,
            months=config.months,
            weekdays=config.weekdays,
            name="groc",
            original=config.original,
            jitter=config.jitter,
        )

    if isinstance(config, schedule_parse.ConfigCronScheduler):
        return CronScheduler(
            cron_expression=config.original,
            time_zone=time_zone,
            jitter=config.jitter,
            hash_id=job_name,
        )

    if isinstance(config, schedule_parse.ConfigDailyScheduler):
        return GeneralScheduler(
            hours=[config.hour],
            time_zone=time_zone,
            minutes=[config.minute],
            seconds=[config.second],
            weekdays=config.days,
            name="daily",
            original=config.original,
            jitter=config.jitter,
        )


def get_jitter(time_delta):
    if not time_delta:
        return datetime.timedelta()
    seconds = timeutils.delta_total_seconds(time_delta)
    return datetime.timedelta(seconds=random.randint(-seconds, seconds))


def get_jitter_str(time_delta):
    if not time_delta:
        return ""
    return " (+/- %s)" % time_delta


class CronScheduler:
    """Scheduler which uses croniter for standard cron expressions."""

    schedule_on_complete = False

    def __init__(self, cron_expression, time_zone=None, jitter=None, hash_id=None):
        self.cron_expression = cron_expression
        self.expanded_cron_expression = schedule_parse.expand_predefined(cron_expression)
        self.time_zone = time_zone
        self.jitter = jitter
        self.hash_id = hash_id

    def next_run_time(self, start_time):
        """Calculate the next time the job should run after `start_time`.

        start_time will be the run_time of the most-recent non-manual JobRun (i.e. almost always the previous
        output of next_run_time() itself, or a value restored from DynamoDB after a Tron restart)

        If the job has never had a run (or this is the first run after reenabling), then start_time will be None.
        If start_time is None, then we fill in the current time.

        If self.time_zone is None, preserve Tron's legacy naive system-local scheduling. Otherwise, the schedule is
        interpreted against self.time_zone's wall clock, and the result is returned in self.time_zone.

        Corner cases:

        1. start_time.tzinfo is None
            This would only happen for a run_time restored from legacy DynamoDB state created before any time zone
            was configured.
            In this case, we interpret the naive value in self.time_zone.

        2. self.time_zone != start_time.tzinfo
            This happens exactly once, when a job's time_zone is changed in config: the start_time (in the old zone)
            is converted to self.time_zone, and every subsequent run_time is in the new zone.
        """
        if not start_time:
            start_time = timeutils.current_time(tz=self.time_zone)

        if self.time_zone is None:
            # Legacy configs without a time zone use naive system-local times,
            # including naive run times restored from DynamoDB.
            if start_time.tzinfo is not None and start_time.tzinfo.utcoffset(start_time) is not None:
                start_time = start_time.astimezone()
            start_time = start_time.replace(tzinfo=None)
            it = croniter(self.expanded_cron_expression, start_time, hash_id=self.hash_id)
            return it.get_next(datetime.datetime) + get_jitter(self.jitter)

        # Before we pass start_time to croniter, we want to make sure that it has the following properties:
        #
        # 1. It is in self.time_zone (a naive start_time is interpreted in self.time_zone; an aware one is
        #    converted).
        # 2. It is a naive datetime (i.e. tzinfo=None).
        #    This is to make sure that we handle DST shifts correctly.
        #    Essentially, we want to behave as if every day has 24 hours, regardless of if DST is starting or ending
        #    today. (The day when DST begins has 23 hours, and the day when DST ends has 25 hours.)

        if start_time.tzinfo is None or start_time.tzinfo.utcoffset(start_time) is None:
            start_time = trontimespec.naive_as_timezone(start_time, self.time_zone)
        else:
            start_time = start_time.astimezone(self.time_zone)
        # Compute in naive local time so croniter doesn't see both
        # occurrences of an ambiguous wall-clock hour during fall-back.
        start_time = trontimespec.to_timezone(start_time, self.time_zone).replace(tzinfo=None)

        it = croniter(self.expanded_cron_expression, start_time, hash_id=self.hash_id)
        result = it.get_next(datetime.datetime)

        # Re-localize with Tron's DST policy (pick first occurrence for
        # ambiguous times, skip non-existent times on spring-forward), then
        # normalize to the canonical wall-time representation at the same
        # UTC instant (for example, nonexistent 02:30 PST becomes 03:30 PDT).
        result = trontimespec.naive_as_timezone(result, self.time_zone)
        result = self.time_zone.normalize(result)

        return result + get_jitter(self.jitter)

    def __str__(self):
        return f"cron {self.cron_expression}{get_jitter_str(self.jitter)}"

    def __eq__(self, other):
        return (
            hasattr(other, "cron_expression")
            and self.expanded_cron_expression == other.expanded_cron_expression
            and self.time_zone == other.time_zone
            and self.hash_id == other.hash_id
        )

    def __ne__(self, other):
        return not self == other

    def get_jitter(self):
        return self.jitter

    def get_name(self):
        return "cron"

    def get_value(self):
        return self.cron_expression


class GeneralScheduler:
    """Scheduler which uses a TimeSpecification."""

    schedule_on_complete = False

    def __init__(
        self,
        ordinals=None,
        weekdays=None,
        months=None,
        monthdays=None,
        timestr=None,
        minutes=None,
        hours=None,
        seconds=None,
        time_zone=None,
        name=None,
        original=None,
        jitter=None,
    ):
        """Parameters:
        timestr     - the time of day to run, as 'HH:MM'
        ordinals    - first, second, third &c, as a set of integers in 1..5 to
                      be used with "1st <weekday>", etc.
        monthdays   - set of integers to be used with "<month> 3rd", etc.
        months      - the months that this should run, as a set of integers in
                      1..12
        weekdays    - the days of the week that this should run, as a set of
                      integers, 0=Sunday, 6=Saturday
        time_zone   - the pytz time zone for this schedule.
                      Defaults to naive system-local time if not specified.
        """
        self.time_zone = time_zone
        self.jitter = jitter
        self.name = name or "daily"
        self.original = original or ""
        self.time_spec = trontimespec.TimeSpecification(
            ordinals=ordinals,
            weekdays=weekdays,
            months=months,
            monthdays=monthdays,
            timestr=timestr,
            hours=hours,
            minutes=minutes,
            seconds=seconds,
            timezone=self.time_zone.zone if self.time_zone else None,
        )

    def next_run_time(self, start_time):
        """Find the next time to run."""
        if not start_time:
            start_time = timeutils.current_time(tz=self.time_zone)
        if self.time_zone:
            if (
                start_time.tzinfo is None
                or start_time.tzinfo.utcoffset(
                    start_time,
                )
                is None
            ):
                # tz-naive start times need to be localized first to the requested
                # time zone.
                start_time = trontimespec.naive_as_timezone(start_time, self.time_zone)
            else:
                start_time = start_time.astimezone(self.time_zone)

        return self.time_spec.get_match(start_time) + get_jitter(self.jitter)

    def __str__(self):
        return f"{self.name} {self.original}{get_jitter_str(self.jitter)}"

    def __eq__(self, other):
        return (
            hasattr(
                other,
                "time_spec",
            )
            and self.time_spec == other.time_spec
        )

    def __ne__(self, other):
        return not self == other

    def get_jitter(self):
        return self.jitter

    def get_name(self):
        return self.name

    def get_value(self):
        return self.original
