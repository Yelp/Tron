import pytest

from tools import count_frequent_tron_jobs


@pytest.mark.parametrize(
    "expression",
    [
        "H * * * *",
        "H/15 * * * *",
        "H(0-29) * * * *",
        "0 H * * *",
    ],
)
def test_hashed_frequency_is_indeterminate(expression):
    assert count_frequent_tron_jobs.cron_frequency_minutes(expression) is None


def test_literal_frequency_is_unchanged():
    assert count_frequent_tron_jobs.cron_frequency_minutes("*/15 * * * *") == 15
    assert count_frequent_tron_jobs.cron_frequency_minutes("0 3,15 * * *") == 720
