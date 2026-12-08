from __future__ import annotations

from datetime import date
from typing import TYPE_CHECKING

import polars as pl
import pytest
from polars.testing import assert_series_equal

import polars_xdt as xdt

if TYPE_CHECKING:
    from collections.abc import Collection


def test_eager() -> None:
    result = xdt.date_range(date(2023, 1, 1), date(2023, 1, 10), eager=True)
    expected = pl.Series(
        "literal",
        [
            date(2023, 1, 2),
            date(2023, 1, 3),
            date(2023, 1, 4),
            date(2023, 1, 5),
            date(2023, 1, 6),
            date(2023, 1, 9),
            date(2023, 1, 10),
        ],
    )
    assert_series_equal(result, expected)


def test_expr() -> None:
    expected = pl.Series(
        "literal",
        [
            date(2023, 1, 2),
            date(2023, 1, 3),
            date(2023, 1, 4),
            date(2023, 1, 5),
            date(2023, 1, 6),
            date(2023, 1, 9),
            date(2023, 1, 10),
        ],
    )
    result = pl.select(
        xdt.date_range(date(2023, 1, 1), date(2023, 1, 10), eager=True)
    )["literal"]
    assert_series_equal(result, expected)


def test_invalid() -> None:
    with pytest.raises(ValueError):
        xdt.date_range(date(2023, 1, 1), date(2023, 1, 10), "1bd1h")


def test_eager_custom_weekend() -> None:
    result = xdt.date_range(
        date(2023, 1, 1), date(2023, 1, 10), eager=True, weekend=["Fri", "Sat"]
    )
    expected = pl.Series(
        "literal",
        [
            date(2023, 1, 1),
            date(2023, 1, 2),
            date(2023, 1, 3),
            date(2023, 1, 4),
            date(2023, 1, 5),
            date(2023, 1, 8),
            date(2023, 1, 9),
            date(2023, 1, 10),
        ],
    )
    assert_series_equal(result, expected)


def test_eager_custom_holiday() -> None:
    result = xdt.date_range(
        date(2023, 1, 1),
        date(2023, 1, 10),
        eager=True,
        weekend=["Fri", "Sat"],
        holidays=[date(2023, 1, 2)],
    )
    expected = pl.Series(
        "literal",
        [
            date(2023, 1, 1),
            date(2023, 1, 3),
            date(2023, 1, 4),
            date(2023, 1, 5),
            date(2023, 1, 8),
            date(2023, 1, 9),
            date(2023, 1, 10),
        ],
    )
    assert_series_equal(result, expected)


HOLIDAY_COLLECTIONS: list[Collection[date]] = [
    [date(2023, 1, 2), date(2023, 1, 4)],
    (date(2023, 1, 2), date(2023, 1, 4)),
    {date(2023, 1, 2), date(2023, 1, 4)},
    frozenset({date(2023, 1, 2), date(2023, 1, 4)}),
]
HOLIDAY_IDS = ["list", "tuple", "set", "frozenset"]
HOLIDAY_EXPECTED = [
    date(2023, 1, 3),
    date(2023, 1, 5),
    date(2023, 1, 6),
    date(2023, 1, 9),
    date(2023, 1, 10),
]


@pytest.mark.parametrize("holidays", HOLIDAY_COLLECTIONS, ids=HOLIDAY_IDS)
def test_holidays_collection_eager(holidays: Collection[date]) -> None:
    result = xdt.date_range(
        date(2023, 1, 1), date(2023, 1, 10), eager=True, holidays=holidays
    )
    expected = pl.Series("literal", HOLIDAY_EXPECTED)
    assert_series_equal(result, expected)
    assert date(2023, 1, 2) not in result.to_list()


@pytest.mark.parametrize("holidays", HOLIDAY_COLLECTIONS, ids=HOLIDAY_IDS)
def test_holidays_collection_lazy(holidays: Collection[date]) -> None:
    expr = xdt.date_range(
        date(2023, 1, 1), date(2023, 1, 10), eager=False, holidays=holidays
    )
    assert isinstance(expr, pl.Expr)
    result = pl.select(expr).to_series()
    expected = pl.Series("literal", HOLIDAY_EXPECTED)
    assert_series_equal(result, expected)
