from unittest import mock

from testifycompat import assert_equal
from testifycompat import assert_raises
from testifycompat import run
from testifycompat import setup
from testifycompat import TestCase
from tron.utils import crontab


class TestConvertPredefined(TestCase):
    def test_convert_predefined_valid(self):
        expected = crontab.PREDEFINED_SCHEDULE["@hourly"]
        assert_equal(crontab.convert_predefined("@hourly"), expected)

    def test_convert_predefined_invalid(self):
        assert_raises(ValueError, crontab.convert_predefined, "@bogus")

    def test_convert_predefined_none(self):
        line = "something else"
        assert_equal(crontab.convert_predefined(line), line)


class TestParseCrontab(TestCase):
    def test_parse_asterisk(self):
        line = "* * * * *"
        actual = crontab.parse_crontab(line)
        assert_equal(actual["minutes"], None)
        assert_equal(actual["hours"], None)
        assert_equal(actual["months"], None)

    @mock.patch("tron.utils.crontab.MinuteFieldParser.parse", autospec=True)
    @mock.patch("tron.utils.crontab.HourFieldParser.parse", autospec=True)
    @mock.patch("tron.utils.crontab.MonthdayFieldParser.parse", autospec=True)
    @mock.patch("tron.utils.crontab.MonthFieldParser.parse", autospec=True)
    @mock.patch("tron.utils.crontab.WeekdayFieldParser.parse", autospec=True)
    def test_parse(self, mock_dow, mock_month, mock_monthday, mock_hour, mock_min):
        line = "* * * * *"
        actual = crontab.parse_crontab(line)
        assert_equal(actual["minutes"], mock_min.return_value)
        assert_equal(actual["hours"], mock_hour.return_value)
        assert_equal(actual["monthdays"], mock_monthday.return_value)
        assert_equal(actual["months"], mock_month.return_value)
        assert_equal(actual["weekdays"], mock_dow.return_value)

    def test_full_crontab_line(self):
        line = "*/15 0 1,15 * 1-5"
        expected = {
            "minutes": [0, 15, 30, 45],
            "hours": [0],
            "monthdays": [1, 15],
            "months": None,
            "weekdays": [1, 2, 3, 4, 5],
            "seconds": [0],
            "ordinals": None,
        }
        assert_equal(crontab.parse_crontab(line), expected)

    def test_full_crontab_line_with_last(self):
        line = "0 0 L * *"
        expected = {
            "minutes": [0],
            "hours": [0],
            "monthdays": ["LAST"],
            "months": None,
            "weekdays": None,
            "seconds": [0],
            "ordinals": None,
        }
        assert_equal(crontab.parse_crontab(line), expected)

    def test_spaces_around_commas(self):
        actual = crontab.parse_crontab("0 0 1, 15 * *")
        assert_equal(actual["monthdays"], [1, 15])


class TestHashedCronExpressions(TestCase):
    def test_all_fields_match_croniter(self):
        actual = crontab.parse_crontab("H H H H H", hash_id="hello")
        expected = {
            "minutes": [10],
            "hours": [11],
            "monthdays": [1],
            "months": [9],
            "weekdays": [5],
            "seconds": [0],
            "ordinals": None,
        }
        assert_equal(actual, expected)

    def test_hash_id_changes_values(self):
        actual = crontab.parse_crontab("H H * * *", hash_id="different id")
        assert_equal(actual["minutes"], [24])
        assert_equal(actual["hours"], [0])

    def test_bytes_hash_id(self):
        actual = crontab.parse_crontab("H H * * *", hash_id=b"\x01\x02\x03\x04")
        assert_equal(actual["minutes"], [53])
        assert_equal(actual["hours"], [14])

    def test_hashed_ranges_match_croniter(self):
        actual = crontab.parse_crontab(
            "H(30-59)/10 H(0-5) H(3-5) H(1-12) H(0-6)",
            hash_id="hello",
        )
        assert_equal(actual["minutes"], [30, 40, 50])
        assert_equal(actual["hours"], [5])
        assert_equal(actual["monthdays"], [5])
        assert_equal(actual["months"], [9])
        assert_equal(actual["weekdays"], [5])

    def test_hashed_steps_match_croniter(self):
        actual = crontab.parse_crontab("H/15 H/3 * * H/7", hash_id="hello")
        assert_equal(actual["minutes"], [10, 25, 40, 55])
        assert_equal(actual["hours"], [2, 5, 8, 11, 14, 17, 20, 23])
        assert_equal(actual["weekdays"], [5])

    def test_hashed_step_with_equal_range_bounds_matches_croniter(self):
        # For ns.job2, H(58-59)/2 resolves to 59-59/2. Croniter treats an
        # equal-bounds range as the whole minute field rather than just 59.
        actual = crontab.parse_crontab("H(58-59)/2 * * * *", hash_id="ns.job2")
        assert_equal(actual["minutes"], list(range(0, 60, 2)))

    def test_wrapped_hashed_step_preserves_phase_like_croniter(self):
        actual = crontab.parse_crontab("H(48-50)/10 * * * *", hash_id="ns.job1")
        assert_equal(actual["minutes"], [2, 12, 22, 32, 42, 51])

    def test_lowercase_h(self):
        actual = crontab.parse_crontab("h h * * *", hash_id="hello")
        assert_equal(actual["minutes"], [10])
        assert_equal(actual["hours"], [11])

    def test_hash_id_required(self):
        with assert_raises(ValueError):
            crontab.parse_crontab("H H * * *")

    def test_hash_id_type_validated(self):
        with assert_raises(TypeError):
            crontab.parse_crontab("* * * * *", hash_id=123)

    def test_invalid_hashed_expressions(self):
        expressions = (
            "H(11-10) * * * *",
            "H(5-5) * * * *",
            "H/0 * * * *",
            "H(0-5)/0 * * * *",
            "H,5 * * * *",
            "H,H/10 * * * *",
            "5,H * * * *",
        )
        for expression in expressions:
            with self.subTest(expression=expression), assert_raises(ValueError):
                crontab.parse_crontab(expression, hash_id="hello")

    def test_hashed_predefined_schedules_match_croniter(self):
        # Values are croniter 6.2.2's expansion for hash_id="hello". The last
        # value is seconds, which croniter hashes for predefined schedules.
        expected = {
            "@yearly": ([10], [11], [1], [9], None, [32]),
            "@annually": ([10], [11], [1], [9], None, [32]),
            "@monthly": ([10], [11], [1], None, None, [32]),
            "@weekly": ([10], [11], None, None, [5], [32]),
            "@daily": ([10], [11], None, None, None, [32]),
            "@midnight": ([10], [2], None, None, None, [32]),
            "@hourly": ([10], None, None, None, None, [32]),
        }
        keys = ("minutes", "hours", "monthdays", "months", "weekdays", "seconds")
        for expression, expected_values in expected.items():
            with self.subTest(expression=expression):
                actual = crontab.parse_crontab(expression, hash_id="hello")
                assert_equal(tuple(actual[key] for key in keys), expected_values)

    def test_unhashed_predefined_schedule_is_unchanged(self):
        actual = crontab.parse_crontab("@daily")
        assert_equal(actual["minutes"], [0])
        assert_equal(actual["hours"], [0])
        assert_equal(actual["seconds"], [0])


class TestMinuteFieldParser(TestCase):
    @setup
    def setup_parser(self):
        self.parser = crontab.MinuteFieldParser()

    def test_validate_bounds(self):
        assert_equal(self.parser.validate_bounds(0), 0)
        assert_equal(self.parser.validate_bounds(59), 59)
        assert_raises(ValueError, self.parser.validate_bounds, 60)

    def test_get_values_asterisk(self):
        assert_equal(self.parser.get_values("*"), list(range(0, 60)))

    def test_get_values_min_only(self):
        assert_equal(self.parser.get_values("4"), [4])
        assert_equal(self.parser.get_values("33"), [33])

    def test_get_values_with_step(self):
        assert_equal(self.parser.get_values("*/10"), [0, 10, 20, 30, 40, 50])

    def test_get_values_with_step_and_range(self):
        assert_equal(self.parser.get_values("10-30/10"), [10, 20, 30])

    def test_get_values_with_step_and_overflow_range(self):
        assert_equal(self.parser.get_values("30-0/10"), [30, 40, 50, 0])

    def test_parse_with_groups(self):
        assert_equal(self.parser.parse("5,1,7,8,5"), [1, 5, 7, 8])

    def test_parse_with_groups_and_ranges(self):
        expected = [0, 1, 11, 13, 15, 17, 19, 20, 21, 40]
        assert_equal(self.parser.parse("1,11-22/2,*/20"), expected)


class TestMonthFieldParser(TestCase):
    @setup
    def setup_parser(self):
        self.parser = crontab.MonthFieldParser()

    def test_parse(self):
        expected = [1, 2, 3, 7, 12]
        assert_equal(self.parser.parse("DEC, Jan-Feb, jul, MaR"), expected)


class TestWeekdayFieldParser(TestCase):
    @setup
    def setup_parser(self):
        self.parser = crontab.WeekdayFieldParser()

    def test_parser(self):
        expected = [0, 3, 5, 6]
        assert_equal(self.parser.parse("Sun, 3, FRI, SaT-Sun"), expected)

    def test_legacy_leading_zero_sunday(self):
        assert_equal(self.parser.parse("07"), [0])


class TestMonthdayFieldParser(TestCase):
    @setup
    def setup_parser(self):
        self.parser = crontab.MonthdayFieldParser()

    def test_parse_last(self):
        expected = [5, 6, "LAST"]
        assert_equal(self.parser.parse("5, 6, L"), expected)


class TestComplexExpressions(TestCase):
    @setup
    def setup_parser(self):
        self.parser = crontab.MinuteFieldParser()

    def test_complex_expression(self):
        expected = [0, 10, 20, 30, 40, 50, 55]
        assert_equal(self.parser.parse("*/10,55"), expected)


class TestInvalidInputs(TestCase):
    @setup
    def setup_parser(self):
        self.parser = crontab.MinuteFieldParser()

    def test_invalid_expression(self):
        with assert_raises(ValueError):
            self.parser.parse("61")

    def test_trailing_garbage_rejected(self):
        with assert_raises(ValueError):
            self.parser.parse("5kevin")

    def test_trailing_text_after_range_rejected(self):
        with assert_raises(ValueError):
            self.parser.parse("5-10x")

    def test_trailing_text_after_step_rejected(self):
        with assert_raises(ValueError):
            self.parser.parse("*/10abc")


class TestInvalidCrontabLines(TestCase):
    def test_garbage_in_fields(self):
        with assert_raises(ValueError):
            crontab.parse_crontab("0 5kevin * * *")

    def test_all_fields_with_garbage(self):
        with assert_raises(ValueError):
            crontab.parse_crontab("0sdsvb 5kevin *df *jyfiuyf *")


class TestBoundaryValues(TestCase):
    @setup
    def setup_parser(self):
        self.parser = crontab.MinuteFieldParser()

    def test_boundary_values(self):
        assert_equal(self.parser.parse("0"), [0])
        assert_equal(self.parser.parse("59"), [59])


if __name__ == "__main__":
    run()
