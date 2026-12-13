"""
Parse and validate scheduler configuration and return immutable structures.
"""
import calendar
import datetime
import re
from collections import namedtuple

from croniter import croniter
from croniter.croniter import CroniterBadDateError

from tron.config import config_utils
from tron.config import ConfigError
from tron.config import schema

ConfigGenericSchedule = schema.config_object_factory(
    "ConfigGenericSchedule",
    ["type", "value"],
    ["jitter"],
)

ConfigGrocScheduler = namedtuple(
    "ConfigGrocScheduler",
    "original ordinals weekdays monthdays months timestr jitter",
)

ConfigCronScheduler = namedtuple(
    "ConfigCronScheduler",
    "original jitter",
)

ConfigDailyScheduler = namedtuple(
    "ConfigDailyScheduler",
    "original hour minute second days jitter",
)


class ScheduleParseError(ConfigError):
    pass


def pad_sequence(seq, size, padding=None):
    """Force a sequence to size. Pad with padding if too short, and ignore
    extra pieces if too long."""
    return (list(seq) + [padding for _ in range(size)])[:size]


def schedule_config_from_string(schedule, config_context):
    """Return a scheduler config object from a string."""
    schedule = schedule.strip()
    name, schedule_config = pad_sequence(
        schedule.split(None, 1),
        2,
        padding="",
    )
    if name not in schedulers:
        config = ConfigGenericSchedule("groc daily", schedule, jitter=None)
        return parse_groc_expression(config, config_context)

    config = ConfigGenericSchedule(name, schedule_config, jitter=None)
    return validate_generic_schedule_config(config, config_context)


def validate_generic_schedule_config(config, config_context):
    return schedulers[config.type](config, config_context)


# TODO: remove in 0.7
def schedule_config_from_legacy_dict(schedule, config_context):
    """Support old style schedules as dicts."""
    if "start_time" in schedule or "days" in schedule:
        start_time = schedule.get("start_time", "00:00:00")
        days = schedule.get("days", "")
        scheduler_config = f"{start_time} {days}"
        config = ConfigGenericSchedule("daily", scheduler_config, None)
        return valid_daily_scheduler(config, config_context)

    path = config_context.path
    raise ConfigError(f"Unknown scheduler at {path}: {schedule}")


def valid_schedule(schedule, config_context):
    if isinstance(schedule, str):
        return schedule_config_from_string(schedule, config_context)

    if "type" not in schedule:
        return schedule_config_from_legacy_dict(schedule, config_context)

    schedule = ScheduleValidator().validate(schedule, config_context)
    return validate_generic_schedule_config(schedule, config_context)


def valid_daily_scheduler(config, config_context):
    """Daily scheduler, accepts a time of day and an optional list of days."""
    schedule_config = config.value
    time_string, days = pad_sequence(schedule_config.split(), 2)
    time_string = time_string or "00:00:00"
    time_spec = config_utils.valid_time(time_string, config_context)
    days = config_utils.valid_string(days or "", config_context)

    def valid_day(day):
        if day not in CONVERT_DAYS_INT:
            raise ConfigError(
                f"Unknown day {day} at {config_context.path}",
            )
        return CONVERT_DAYS_INT[day]

    original = f"{time_string} {days}"
    weekdays = {valid_day(day) for day in days or ()}
    return ConfigDailyScheduler(
        original,
        time_spec.hour,
        time_spec.minute,
        time_spec.second,
        weekdays,
        jitter=config.jitter,
    )


def normalize_weekdays(seq):
    return seq[6:7] + seq[:6]


def day_canonicalization_map():
    """Build a map of weekday synonym to int index 0-6 inclusive."""
    canon_map = dict()

    # 7-element lists with weekday names in order
    weekday_lists = [
        normalize_weekdays(calendar.day_name),
        normalize_weekdays(calendar.day_abbr),
        (
            "u",
            "m",
            "t",
            "w",
            "r",
            "f",
            "s",
        ),
        (
            "su",
            "mo",
            "tu",
            "we",
            "th",
            "fr",
            "sa",
        ),
    ]
    for day_list in weekday_lists:
        for day_name_synonym, day_index in zip(day_list, range(7)):
            canon_map[day_name_synonym] = day_index
            canon_map[day_name_synonym.lower()] = day_index
            canon_map[day_name_synonym.upper()] = day_index

    return canon_map


# Canonicalize weekday names to integer indices
CONVERT_DAYS_INT = day_canonicalization_map()  # day name/abbrev => {0123456}


def month_canonicalization_map():
    """Build a map of month synonym to int index 0-11 inclusive."""
    canon_map = dict()

    # calendar stores month data with a useless element in front. cut it off.
    monthname_lists = (calendar.month_name[1:], calendar.month_abbr[1:])
    for month_list in monthname_lists:
        for key, value in zip(month_list, range(1, 13)):
            canon_map[key] = value
            canon_map[key.lower()] = value
    return canon_map


# Canonicalize month names to integer indices
# month name/abbrev => {0 <= k <= 11}
CONVERT_MONTHS = month_canonicalization_map()


def build_groc_schedule_parser_re():
    """Build a regular expression that matches this:

        ("every"|ordinal) (day) ["of|in" (monthspec)] (["at"] HH:MM)

    ordinal   - comma-separated list of "1st" and so forth
    days      - comma-separated list of days of the week (for example,
                "mon", "tuesday", with both short and long forms being
                accepted); "every day" is equivalent to
                "every mon,tue,wed,thu,fri,sat,sun"
    monthspec - comma-separated list of month names (for example,
                "jan", "march", "sep"). If omitted, implies every month.
                You can also say "month" to mean every month, as in
                "1,8th,15,22nd of month 09:00".
    HH:MM     - time of day in 24 hour time.

    This is a slightly more permissive version of Google App Engine's schedule
    parser, documented here:
    http://code.google.com/appengine/docs/python/config/cron.html#The_Schedule_Format
    """

    # m|mon|monday|...|day
    DAY_VALUES = "|".join(list(CONVERT_DAYS_INT.keys()) + ["day"])

    # jan|january|...|month
    MONTH_VALUES = "|".join(list(CONVERT_MONTHS.keys()) + ["month"])

    DATE_SUFFIXES = "st|nd|rd|th"

    # every|1st|2nd|3rd (also would accept 3nd, 1rd, 4st)
    MONTH_DAYS_EXPR = r"(?P<month_days>every|((\d+(%s),?)+))?" % DATE_SUFFIXES
    DAYS_EXPR = r"((?P<days>((%s),?)+))?" % DAY_VALUES
    MONTHS_EXPR = r"((in|of)\s+(?P<months>((%s),?)+))?" % MONTH_VALUES

    # [at] 00:00
    TIME_EXPR = r"((at\s+)?(?P<time>\d\d:\d\d))?"

    DAILY_SCHEDULE_EXPR = "".join(
        [
            r"^",
            MONTH_DAYS_EXPR,
            r"\s*",
            DAYS_EXPR,
            r"\s*",
            MONTHS_EXPR,
            r"\s*",
            TIME_EXPR,
            r"\s*",
            r"$",
        ]
    )
    return re.compile(DAILY_SCHEDULE_EXPR)


# Matches expressions of the form
# ``("every"|ordinal) (days) ["of|in" (monthspec)] (["at"] HH:MM)``.
# See :py:func:`daily_schedule_parser_re` for details.
DAILY_SCHEDULE_RE = build_groc_schedule_parser_re()


def _parse_number(day):
    return int("".join(c for c in day if c.isdigit()))


def parse_groc_expression(config, config_context):
    """Given an expression of the form in the docstring of
    daily_schedule_parser_re(), return the parsed values in a
    ConfigGrocScheduler
    """
    expression = config.value
    m = DAILY_SCHEDULE_RE.match(expression.lower())
    if not m:
        msg = "Schedule at %s is not a valid expression: %s"
        raise ScheduleParseError(msg % (config_context.path, expression))

    if m.group("month_days") is None:
        msg = "Schedule at %s must start with 'every' or an ordinal: %s"
        raise ScheduleParseError(msg % (config_context.path, expression))

    timestr = m.group("time")
    if timestr is None:
        timestr = "00:00"
    config_utils.valid_time(timestr, config_context)

    if m.group("days") in (None, "day"):
        weekdays = None
    else:
        weekdays = {CONVERT_DAYS_INT[d] for d in m.group("days").split(",")}

    monthdays = None
    ordinals = None

    if m.group("month_days") != "every":
        values = {_parse_number(n) for n in m.group("month_days").split(",")}
        if weekdays is None:
            valid_range, kind = range(1, 32), "day of month"
            monthdays = values
        else:
            valid_range, kind = range(1, 6), "ordinal"
            ordinals = values
        for value in sorted(values):
            if value not in valid_range:
                msg = "Schedule at %s has an invalid %s %d: %s"
                raise ScheduleParseError(msg % (config_context.path, kind, value, expression))

    if m.group("months") in (None, "month"):
        months = None
    else:
        months = {CONVERT_MONTHS[mo] for mo in m.group("months").split(",")}

    return ConfigGrocScheduler(
        original=expression,
        ordinals=ordinals,
        weekdays=weekdays,
        monthdays=monthdays,
        months=months,
        timestr=timestr,
        jitter=config.jitter,
    )


RANDOM_CRON_FIELD_RE = re.compile(r"R(?:\(\d+-\d+\))?(?:/\d+)?", re.IGNORECASE)
PREDEFINED_SCHEDULE = {
    "@yearly": "0 0 1 1 *",
    "@annually": "0 0 1 1 *",
    "@monthly": "0 0 1 * *",
    "@weekly": "0 0 * * 0",
    "@daily": "0 0 * * *",
    "@midnight": "0 0 * * *",
    "@hourly": "0 * * * *",
}


def expand_predefined(expression):
    """Expand aliases to Tron's traditional fixed schedules."""
    return PREDEFINED_SCHEDULE.get(expression.lower(), expression)


def valid_cron_scheduler(config, config_context):
    """Parse a cron schedule."""
    expression = re.sub(r"\s*,\s*", ",", config.value.strip())
    expanded_expression = expand_predefined(expression)
    if len(expanded_expression.split()) != 5:
        msg = "Invalid cron scheduler %s: exactly five fields are required"
        raise ConfigError(msg % config_context.path)
    if any(RANDOM_CRON_FIELD_RE.fullmatch(field) for field in expanded_expression.split()):
        msg = "Random cron expressions are not supported: %s at %s"
        raise ConfigError(msg % (expression, config_context.path))

    hash_id = config_context.job_name or "validation_placeholder"
    if not croniter.is_valid(expanded_expression, hash_id=hash_id):
        msg = "Invalid cron scheduler %s: %s"
        raise ConfigError(msg % (config_context.path, expression))
    try:
        croniter(expanded_expression, hash_id=hash_id).get_next()
    except CroniterBadDateError:
        msg = "Cron expression %s at %s will never match a valid date"
        raise ConfigError(msg % (expression, config_context.path))
    return ConfigCronScheduler(
        original=expression,
        jitter=config.jitter,
    )


schedulers = {
    "daily": valid_daily_scheduler,
    "cron": valid_cron_scheduler,
    "groc daily": parse_groc_expression,
}


class ScheduleValidator(config_utils.Validator):
    """Validate the structure of a scheduler config."""

    config_class = ConfigGenericSchedule
    defaults = {
        "jitter": datetime.timedelta(),
    }
    validators = {
        "type": config_utils.build_enum_validator(schedulers.keys()),
        "jitter": config_utils.valid_time_delta,
    }
