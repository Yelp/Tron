import datetime
from unittest import mock

from testifycompat import assert_equal
from testifycompat import assert_raises
from testifycompat import run
from testifycompat import TestCase
from tron.config import config_utils
from tron.config import ConfigError
from tron.config import schedule_parse


class TestPadSequence(TestCase):
    def test_pad_sequence_short(self):
        expected = [0, 1, 2, 3, None, None]
        assert_equal(schedule_parse.pad_sequence(range(4), 6), expected)

    def test_pad_sequence_long(self):
        expected = [0, 1, 2, 3]
        assert_equal(schedule_parse.pad_sequence(range(6), 4), expected)

    def test_pad_sequence_exact(self):
        expected = [0, 1, 2, 3]
        assert_equal(schedule_parse.pad_sequence(range(4), 4), expected)

    def test_pad_sequence_empty(self):
        expected = ["a", "a"]
        assert_equal(schedule_parse.pad_sequence([], 2, "a"), expected)

    def test_pad_negative_size(self):
        assert_equal(schedule_parse.pad_sequence([], -2, "a"), [])


class TestScheduleConfigFromString(TestCase):
    @mock.patch(
        "tron.config.schedule_parse.parse_groc_expression",
        autospec=True,
    )
    def test_groc_config(self, mock_parse_groc):
        schedule = "every Mon,Wed at 12:00"
        context = config_utils.NullConfigContext
        config = schedule_parse.schedule_config_from_string(schedule, context)
        assert_equal(config, mock_parse_groc.return_value)
        generic_config = schedule_parse.ConfigGenericSchedule(
            "groc daily",
            schedule,
            None,
        )
        mock_parse_groc.assert_called_with(generic_config, context)


class TestValidScheduler(TestCase):
    @mock.patch("tron.config.schedule_parse.schedulers", autospec=True)
    def assert_validation(self, schedule, expected, mock_schedulers):
        context = config_utils.NullConfigContext
        config = schedule_parse.valid_schedule(schedule, context)
        mock_schedulers.__getitem__.assert_called_with("cron")
        func = mock_schedulers.__getitem__.return_value
        assert_equal(config, func.return_value)
        func.assert_called_with(expected, context)

    def test_cron_from_dict(self):
        schedule = {"type": "cron", "value": "* * * * *"}
        config = schedule_parse.ConfigGenericSchedule(
            "cron",
            schedule["value"],
            datetime.timedelta(),
        )
        self.assert_validation(schedule, config)

    def test_cron_from_dict_with_jitter(self):
        schedule = {"type": "cron", "value": "* * * * *", "jitter": "5 min"}
        config = schedule_parse.ConfigGenericSchedule(
            "cron",
            schedule["value"],
            datetime.timedelta(minutes=5),
        )
        self.assert_validation(schedule, config)


class TestValidCronScheduler(TestCase):
    _suites = ["integration"]

    def validate(self, line):
        config = schedule_parse.ConfigGenericSchedule("cron", line, None)
        context = config_utils.NullConfigContext
        return schedule_parse.valid_cron_scheduler(config, context)

    def test_valid_config(self):
        config = self.validate("5 0 L * *")
        assert_equal(config.original, "5 0 L * *")

    def test_valid_config_with_both_dom_and_dow(self):
        config = self.validate("10 14 15-21 * 5")
        assert_equal(config.original, "10 14 15-21 * 5")

    def test_predefined_schedules_keep_fixed_expansion(self):
        expected = {
            "@yearly": "0 0 1 1 *",
            "@annually": "0 0 1 1 *",
            "@monthly": "0 0 1 * *",
            "@weekly": "0 0 * * 0",
            "@daily": "0 0 * * *",
            "@midnight": "0 0 * * *",
            "@hourly": "0 * * * *",
        }
        for alias, expanded in expected.items():
            with self.subTest(alias=alias):
                config = self.validate(alias)
                assert config.original == alias
                assert schedule_parse.expand_predefined(config.original) == expanded

    def test_six_and_seven_field_configs_rejected(self):
        for expression in ("0 0 4 * * *", "0 0 4 * * * 2027"):
            with self.subTest(expression=expression):
                assert_raises(ConfigError, self.validate, expression)

    def test_invalid_config(self):
        assert_raises(ConfigError, self.validate, "* * *")

    def test_random_config_rejected(self):
        expressions = (
            "R * * * *",
            "r * * * *",
            "R(0-59)/15 * * * *",
            "* * * * R",
        )
        for expression in expressions:
            with self.subTest(expression=expression):
                assert_raises(ConfigError, self.validate, expression)

    def test_impossible_date_rejected(self):
        assert_raises(ConfigError, self.validate, "0 0 30 2 *")

    def test_impossible_hashed_dates_rejected_for_job_name(self):
        """These job names happen to hash their H fields to February 31."""
        cases = (
            ("0 0 H 2 *", "ns.job8"),
            ("0 0 31 H *", "ns.job0"),
        )
        for expression, job_name in cases:
            config = schedule_parse.ConfigGenericSchedule("cron", expression, None)
            context = config_utils.ConfigContext(
                path=f"ns.jobs.Job.{job_name.rsplit('.', 1)[-1]}.schedule",
                nodes=(),
                command_context={},
                namespace="ns",
                job_name=job_name,
            )

            assert_raises(
                ConfigError,
                schedule_parse.valid_cron_scheduler,
                config,
                context,
            )


class TestParseGrocExpression(TestCase):
    def validate(self, line):
        config = schedule_parse.ConfigGenericSchedule("groc daily", line, None)
        context = config_utils.NullConfigContext
        return schedule_parse.parse_groc_expression(config, context)

    def test_valid_expression(self):
        config = self.validate("5th mon,fri of feb at 23:59")
        assert_equal(config.ordinals, {5})
        assert_equal(config.weekdays, {1, 5})
        assert_equal(config.months, {2})
        assert_equal(config.timestr, "23:59")

    def test_missing_ordinal_rejected(self):
        assert_raises(ConfigError, self.validate, "monday at 09:00")
        assert_raises(ConfigError, self.validate, "09:00")

    def test_ordinal_out_of_range_rejected(self):
        assert_raises(ConfigError, self.validate, "0th mon at 09:00")
        assert_raises(ConfigError, self.validate, "6th mon at 09:00")

    def test_monthday_out_of_range_rejected(self):
        assert_raises(ConfigError, self.validate, "0th day at 09:00")
        assert_raises(ConfigError, self.validate, "32nd day of month at 09:00")

    def test_invalid_time_rejected(self):
        assert_raises(ConfigError, self.validate, "every day at 24:00")
        assert_raises(ConfigError, self.validate, "every day at 12:60")


class TestValidDailyScheduler(TestCase):
    def validate(self, config):
        context = config_utils.NullConfigContext
        config = schedule_parse.ConfigGenericSchedule("daily", config, None)
        return schedule_parse.valid_daily_scheduler(config, context)

    def assert_parse(self, config, expected):
        config = self.validate(config)
        expected = schedule_parse.ConfigDailyScheduler(*expected, jitter=None)
        assert_equal(config, expected)

    def test_valid_daily_scheduler_start_time(self):
        expected = ("14:32 ", 14, 32, 0, set())
        self.assert_parse("14:32", expected)

    def test_valid_daily_scheduler_just_days(self):
        expected = ("00:00:00 MWS", 0, 0, 0, {1, 3, 6})
        self.assert_parse("00:00:00 MWS", expected)

    def test_valid_daily_scheduler_time_and_day(self):
        expected = ("17:02:44 SU", 17, 2, 44, {0, 6})
        self.assert_parse("17:02:44 SU", expected)

    def test_valid_daily_scheduler_invalid_start_time(self):
        assert_raises(ConfigError, self.validate, "5 MWF")
        assert_raises(ConfigError, self.validate, "05:30:45:45 MWF")
        assert_raises(ConfigError, self.validate, "25:30:45 MWF")

    def test_valid_daily_scheduler_invalid_days(self):
        assert_raises(ConfigError, self.validate, "SUG")
        assert_raises(ConfigError, self.validate, "3")


if __name__ == "__main__":
    run()
