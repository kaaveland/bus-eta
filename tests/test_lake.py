from datetime import date, timedelta

from kollektivkart.etl.lake import day_batches


def days(first: date, last: date) -> list[date]:
    return [first + timedelta(days=i) for i in range((last - first).days + 1)]


def test_batches_are_at_most_max_days():
    batches = day_batches(days(date(2026, 11, 1), date(2026, 11, 20)), 7)
    assert batches == [
        (date(2026, 11, 1), date(2026, 11, 7)),
        (date(2026, 11, 8), date(2026, 11, 14)),
        (date(2026, 11, 15), date(2026, 11, 20)),
    ]


def test_batches_do_not_cross_months():
    batches = day_batches(days(date(2026, 10, 29), date(2026, 11, 2)), 7)
    assert batches == [
        (date(2026, 10, 29), date(2026, 10, 31)),
        (date(2026, 11, 1), date(2026, 11, 2)),
    ]


def test_gaps_split_batches():
    need = [date(2026, 11, 1), date(2026, 11, 2), date(2026, 11, 5)]
    assert day_batches(need, 7) == [
        (date(2026, 11, 1), date(2026, 11, 2)),
        (date(2026, 11, 5), date(2026, 11, 5)),
    ]


def test_single_day_batches():
    need = days(date(2026, 11, 1), date(2026, 11, 3))
    assert day_batches(need, 1) == [(d, d) for d in need]


def test_no_days():
    assert day_batches([], 7) == []
