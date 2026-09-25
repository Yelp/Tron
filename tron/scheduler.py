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
        self.time_zone = time_zone
        self.jitter = jitter
        self.hash_id = hash_id

    def next_run_time(self, start_time):
        """Calculate the next time the job should run after `start_time`.

        start_time will be the run_time of the most-recent non-manual JobRun (i.e. almost always the previous
        output of next_run_time() itself, or a value restored from DynamoDB after a Tron restart)

        If the job has never had a run (or this is the first run after reenabling), then start_time will be None.
        If start_time is None, then we fill in the current time.

        Corner cases:

        1. Both self.time_zone and start_time.tzinfo are None:
            This _shouldn't_ happen, as all of our servers have time_zone set in MASTER config, and jobs inherit from
            MASTER if they don't have their own time_zone set.
            In this case, we do no TZ conversions at all (trontimespec.to_timezone does nothing), and return a TZ-naive
            datetime object.
            The rest of Tron (JobRun, etc) seems to interpret this in the server's time zone (America/Los_Angeles).

        2. self.time_zone is None but start_time.tzinfo is set:
            Again this _shouldn't_ happen, as all of our servers have time_zone set in MASTER config, and jobs inherit
            from MASTER if they don't have their own time_zone set.
            In this case, trontimespec.to_timezone() converts start_time to UTC and then removes its tzinfo.
            This is odd and might cause bugs?

        3. start_time.tzinfo is None
            This would only happen if self.time_zone was None when the last JobRun was started.
            It probably _shouldn't_ happen these days, since all our servers have had time_zone set since Nov 2024 and
            all jobs probably would've run since then.
            In this case, we convert start_time to self.time_zone.

        4. self.time_zone != start_time.tzinfo but neither is None
            At the moment, this happens to any job where the job was first created (or most recently enabled) with a
            different time_zone than its current configuration.
            In this case, we:
             - first convert start_time to self.time_zone
             - perform the calculation in self.time_zone
             - convert back to the original start_time.tzinfo.
            This is odd, and results in run_time for each JobRun staying in the original TZ of the job, rather than
            changing to the new time_zone.
        """
        if not start_time:
            start_time = timeutils.current_time(tz=self.time_zone)

        caller_tzinfo = start_time.tzinfo

        # Before we pass start_time to croniter, we want to make sure that it has the following properties:
        #
        # 1. It is converted to the time zone specified in self.time_zone (or the server's local TZ or UTC; see docstring).
        # 2. It is a naive time zone (i.e. tzinfo=None).
        #    This is to make sure that we handle DST shifts correctly.
        #    Essentially, we want to behave as if every day has 24 hours, regardless of if DST is starting or ending
        #    today. (The day when DST begins has 23 hours, and the day when DST ends has 25 hours.)

        if self.time_zone:
            if caller_tzinfo is None or caller_tzinfo.utcoffset(start_time) is None:
                start_time = trontimespec.naive_as_timezone(start_time, self.time_zone)
            else:
                start_time = start_time.astimezone(self.time_zone)
            # Compute in naive local time so croniter doesn't see both
            # occurrences of an ambiguous wall-clock hour during fall-back.
            start_time = trontimespec.to_timezone(start_time, self.time_zone).replace(tzinfo=None)
        else:
            # Match GeneralScheduler.next_run_time / TimeSpecification.get_match's behavior when self.time_zone is None.
            start_time = trontimespec.to_timezone(start_time, None)

        it = croniter(self.cron_expression, start_time, hash_id=self.hash_id)
        result = it.get_next(datetime.datetime)

        if self.time_zone:
            # Re-localize with Tron's DST policy (pick first occurrence for
            # ambiguous times, skip non-existent times on spring-forward).
            result = trontimespec.naive_as_timezone(result, self.time_zone)

        output_tzinfo = caller_tzinfo or self.time_zone
        result = trontimespec.to_timezone(result, output_tzinfo)

        return result + get_jitter(self.jitter)

    def __str__(self):
        return f"cron {self.cron_expression}{get_jitter_str(self.jitter)}"

    def __eq__(self, other):
        return (
            hasattr(other, "cron_expression")
            and self.cron_expression == other.cron_expression
            and self.time_zone == other.time_zone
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
        timezone    - the optional timezone as a string for this specification.
                      Defaults to UTC - valid entries are things like
                      Australia/Victoria or PST8PDT.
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
            timezone=time_zone.zone if time_zone else None,
        )

    def next_run_time(self, start_time):
        """Find the next time to run."""
        if not start_time:
            start_time = timeutils.current_time(tz=self.time_zone)
        elif self.time_zone:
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
