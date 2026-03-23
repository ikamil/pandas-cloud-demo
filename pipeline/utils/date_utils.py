"""
Date and time utilities for pipeline data processing.

Provides week normalization, ISO year handling, and date alignment
functions used across all extractors and operators.
"""
from datetime import timedelta

import pandas as pd


def get_week_start_date(ad_date):
    """Normalize a date to the Monday of its week.

    Used to align daily data to weekly granularity.
    """
    ad_date = pd.to_datetime(ad_date)
    start = ad_date - timedelta(days=ad_date.weekday())
    return start


def get_week_end_date(ad_date):
    """Get the Monday after the given date's week (exclusive end)."""
    ad_date = pd.to_datetime(ad_date)
    start = ad_date - timedelta(days=ad_date.weekday())
    return start + timedelta(days=7)


def get_iso_year(ad_date):
    """Get ISO year, handling Dec dates that belong to next year's W01.

    Example: Dec 30, 2024 may be ISO week 1 of 2025.
    """
    ad_date = pd.to_datetime(ad_date)
    year = ad_date.year
    if ad_date.month == 12 and ad_date.isocalendar()[1] == 1:
        year += 1
    return year
