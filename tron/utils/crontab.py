"""Parse a crontab entry and return a dictionary."""
import binascii
import calendar
import itertools
import re

PREDEFINED_SCHEDULE = {
    "@yearly": "0 0 1 1 *",
    "@annually": "0 0 1 1 *",
    "@monthly": "0 0 1 * *",
    "@weekly": "0 0 * * 0",
    "@daily": "0 0 * * *",
    "@midnight": "0 0 * * *",
    "@hourly": "0 * * * *",
}

# croniter uses hashed forms of predefined schedules whenever hash_id is set.
# Its aliases include a sixth (seconds) field, unlike ordinary five-field cron.
HASHED_PREDEFINED_SCHEDULE = {
    "@yearly": "H H H H * H",
    "@annually": "H H H H * H",
    "@monthly": "H H H * * H",
    "@weekly": "H H * * H H",
    "@daily": "H H * * * H",
    "@midnight": "H H(0-2) * * * H",
    "@hourly": "H * * * * H",
}


def convert_predefined(line: str, hash_id: str | None = None) -> str:
    if not line.startswith("@"):
        return line

    line = line.lower()
    if line not in PREDEFINED_SCHEDULE:
        raise ValueError("Unknown predefine: %s" % line)
    if hash_id is not None:
        return HASHED_PREDEFINED_SCHEDULE[line]
    return PREDEFINED_SCHEDULE[line]


class FieldParser:
    """Parse and validate a field in a crontab entry."""

    name: str = ""
    bounds: tuple[int, int] = (0, 0)
    field_index: int = 0
    hash_pattern = re.compile(
        r"^H(?:\((?P<range_begin>\d+)-(?P<range_end>\d+)\))?(?:/(?P<divisor>\d+))?$",
        re.IGNORECASE,
    )
    range_pattern = re.compile(
        r"""
        (?P<min>\d+|\*)         # Initial value
        (?:-(?P<max>\d+))?      # Optional max upper bound
        (?:/(?P<step>\d+))?     # Optional step increment
        $
        """,
        re.VERBOSE,
    )

    def normalize(self, source: str) -> str:
        return source.strip()

    def normalize_hashed(self, source: str) -> str:
        # WeekdayFieldParser needs a separate path for hashed expressions:
        # its legacy normalize() would also rewrite a step divisor of 7.
        return self.normalize(source)

    def get_groups(self, source: str) -> list[str]:
        return source.split(",")

    def parse(self, source: str, hash_id: str | None = None) -> list[int | str] | None:
        source = source.strip()
        if source == "*":
            return None

        # Like croniter, only hash a field when the entire field is an H
        # expression. H used as an item in a list remains invalid syntax.
        hash_match = self.hash_pattern.match(source)
        if hash_match:
            source = self.expand_hash(hash_match, hash_id)

        groups: set[int | str] = set(
            itertools.chain.from_iterable(
                self.get_values(group, hashed=bool(hash_match)) for group in self.get_groups(source)
            )
        )
        has_last = "LAST" in groups
        if has_last:
            groups.remove("LAST")
        sorted_groups: list[int | str] = sorted(groups, key=lambda x: (isinstance(x, str), x))
        if has_last:
            sorted_groups.append("LAST")

        return sorted_groups

    def get_match_groups(self, source: str) -> dict:
        match = self.range_pattern.match(source)
        if not match:
            raise ValueError("Unknown expression: %s" % source)
        return match.groupdict()

    def get_values(self, source: str, hashed: bool = False) -> list[int | str]:
        source = self.normalize_hashed(source) if hashed else self.normalize(source)
        match_groups = self.get_match_groups(source)
        step = 1
        min_value, max_value = self.get_value_range(match_groups)

        if match_groups["step"]:
            if hashed:
                step = int(match_groups["step"])
                # Croniter interprets an equal-bounds range such as 5-5/10
                # as the full field cycle. Hash expansion can produce this
                # when the selected offset equals the requested range end.
                if match_groups["max"] is not None and match_groups["min"] == match_groups["max"]:
                    min_value, max_value = self.bounds
            else:
                step = self.validate_bounds(match_groups["step"])
        values: list[int | str] = list(self.get_range(min_value, max_value, step, hashed=hashed))
        return values

    def expand_hash(self, match: re.Match, hash_id: str | None) -> str:
        """Expand one H expression using croniter's CRC32-based algorithm."""
        if hash_id is None:
            raise ValueError("Hashed definitions must include hash_id")
        if not isinstance(hash_id, str):
            raise TypeError("hash_id must be a UTF-8 string")
        hash_id_bytes = hash_id.encode("UTF-8")

        groups = match.groupdict()
        range_begin = int(groups["range_begin"]) if groups["range_begin"] is not None else None
        range_end = int(groups["range_end"]) if groups["range_end"] is not None else None
        divisor = int(groups["divisor"]) if groups["divisor"] is not None else None
        min_bound, max_bound = self.bounds
        max_bound -= 1  # bounds is exclusive; croniter's ranges are inclusive.

        if range_begin is not None and range_end is not None:
            if range_begin >= range_end:
                raise ValueError("Range end must be greater than range begin")
            if divisor is not None:
                if divisor == 0:
                    raise ValueError(f"Bad expression: {match.group(0)}")
                value = self.get_hashed_value(hash_id_bytes, range_begin, range_begin + divisor - 1)
                return f"{value}-{range_end}/{divisor}"
            return str(self.get_hashed_value(hash_id_bytes, range_begin, range_end))

        if divisor is not None:
            if divisor == 0:
                raise ValueError(f"Bad expression: {match.group(0)}")
            value = self.get_hashed_value(hash_id_bytes, min_bound, min_bound + divisor - 1)
            return f"{value}-{max_bound}/{divisor}"

        return str(self.get_hashed_value(hash_id_bytes, min_bound, max_bound))

    def get_hashed_value(self, hash_id: bytes, range_begin: int, range_end: int) -> int:
        crc = binascii.crc32(hash_id) & 0xFFFFFFFF
        return ((crc >> self.field_index) % (range_end - range_begin + 1)) + range_begin

    def get_value_range(self, match_groups: dict) -> tuple[int, int]:
        if match_groups["min"] == "*":
            return self.bounds

        min_value = self.validate_bounds(match_groups["min"])
        if match_groups["max"]:
            # Cron expressions are inclusive, range is exclusive on upper bound
            max_value = self.validate_bounds(match_groups["max"]) + 1
            return min_value, max_value

        return min_value, min_value + 1

    def get_range(self, min_value: int, max_value: int, step: int, hashed: bool = False) -> list[int]:
        if min_value < max_value:
            return list(range(min_value, max_value, step))

        min_bound, max_bound = self.bounds
        if hashed:
            # Match croniter's handling of a wrapped range. In particular,
            # preserve the step's phase when continuing at the lower bound.
            whole_field_range = list(range(min_bound, max_bound))
            values: list[int] = list(range(min_value, max_bound, step))
            to_skip = 0
            if values:
                last_value = values[-1]
                already_skipped = list(reversed(whole_field_range)).index(last_value)
                current_position = whole_field_range.index(last_value)
                if current_position + step > len(whole_field_range) and already_skipped < step:
                    to_skip = step - already_skipped
            values += list(range(min_bound + to_skip, max_value, step))
            return values

        diff = (max_bound - min_value) + (max_value - min_bound)
        return [(min_value + i) % max_bound for i in list(range(0, diff, step))]

    def validate_bounds(self, value: str) -> int:
        min_value, max_value = self.bounds
        int_value = int(value)
        if not min_value <= int_value < max_value:
            raise ValueError(f"{self.name} value out of range: {int_value}")
        return int_value


class MinuteFieldParser(FieldParser):
    name = "minutes"
    bounds = (0, 60)
    field_index = 0


class HourFieldParser(FieldParser):
    name = "hours"
    bounds = (0, 24)
    field_index = 1


class MonthdayFieldParser(FieldParser):
    name = "monthdays"
    bounds = (1, 32)
    field_index = 2

    def get_values(self, source: str, hashed: bool = False) -> list[int | str]:
        # Handle special case for last day of month
        source = self.normalize(source)
        if source == "L":
            return ["LAST"]

        return super().get_values(source, hashed=hashed)


class MonthFieldParser(FieldParser):
    name = "months"
    bounds = (1, 13)
    field_index = 3
    month_names = calendar.month_abbr[1:]

    def normalize(self, month: str) -> str:
        month = super().normalize(month)
        month = month.lower()
        for month_num, month_name in enumerate(self.month_names, start=1):
            month = month.replace(month_name.lower(), str(month_num))
        return month


class WeekdayFieldParser(FieldParser):
    name = "weekdays"
    bounds = (0, 7)
    field_index = 4
    day_names = ["sun", "mon", "tue", "wed", "thu", "fri", "sat"]

    def normalize(self, day_of_week: str) -> str:
        day_of_week = super().normalize(day_of_week)
        day_of_week = day_of_week.lower()
        for dow_num, dow_name in enumerate(self.day_names):
            day_of_week = day_of_week.replace(dow_name, str(dow_num))
        return day_of_week.replace("7", "0").replace("?", "*")

    def normalize_hashed(self, day_of_week: str) -> str:
        # Unlike legacy normalize(), do not rewrite a step of 7 as Sunday=0.
        day_of_week = super().normalize(day_of_week)
        day_of_week, step_separator, step = day_of_week.lower().partition("/")
        for dow_num, dow_name in enumerate(self.day_names):
            day_of_week = day_of_week.replace(dow_name, str(dow_num))
        day_of_week = re.sub(r"(?<!\d)7(?!\d)", "0", day_of_week).replace("?", "*")
        return day_of_week + step_separator + step


class SecondFieldParser(FieldParser):
    name = "seconds"
    bounds = (0, 60)
    field_index = 5


minute_parser = MinuteFieldParser()
hour_parser = HourFieldParser()
monthday_parser = MonthdayFieldParser()
month_parser = MonthFieldParser()
weekday_parser = WeekdayFieldParser()
second_parser = SecondFieldParser()


# TODO: support L (for dow), W, #
def parse_crontab(line: str, hash_id: str | None = None) -> dict:
    if hash_id is not None and not isinstance(hash_id, str):
        raise TypeError("hash_id must be a UTF-8 string")

    line = line.strip()
    hashed_predefined = hash_id is not None and line.lower() in HASHED_PREDEFINED_SCHEDULE
    line = convert_predefined(line, hash_id=hash_id)
    line = re.sub(r"\s*,\s*", ",", line)
    fields = line.split()
    seconds: list[int | str] | None

    if len(fields) == 5:
        minutes, hours, dom, months, dow = fields
        seconds = [0]
    elif len(fields) == 6 and hashed_predefined:
        minutes, hours, dom, months, dow, second = fields
        seconds = second_parser.parse(second, hash_id=hash_id)
    else:
        raise ValueError("Exactly 5 columns has to be specified for iterator expression.")

    return {
        "minutes": minute_parser.parse(minutes, hash_id=hash_id),
        "hours": hour_parser.parse(hours, hash_id=hash_id),
        "monthdays": monthday_parser.parse(dom, hash_id=hash_id),
        "months": month_parser.parse(months, hash_id=hash_id),
        "weekdays": weekday_parser.parse(dow, hash_id=hash_id),
        "seconds": seconds,
        "ordinals": None,
    }
