"""Row count reconciliation: the rows read add up to where they went, or the job fails."""

import logging

import pytest

from sales_pipeline.quality.reconciliation import ReconciliationError, reconcile


def test_rows_that_add_up_are_logged(caplog):
    with caplog.at_level(logging.INFO, logger="sales_pipeline.quality.reconciliation"):
        reconcile(10, "bronze rows read", {"quarantined": 3, "valid": 7})

    assert caplog.messages == ["Reconciled 10 bronze rows read = 3 quarantined + 7 valid"]


def test_a_row_lost_fails():
    with pytest.raises(
        ReconciliationError,
        match=r"^10 bronze rows read != 3 quarantined \+ 6 valid \(= 9\): \+1 rows unaccounted",
    ):
        reconcile(10, "bronze rows read", {"quarantined": 3, "valid": 6})


def test_a_row_too_many_fails():
    with pytest.raises(ReconciliationError, match=r"\(= 11\): -1 rows unaccounted for"):
        reconcile(10, "bronze rows read", {"quarantined": 3, "valid": 8})


def test_the_dropped_rows_are_the_difference(caplog):
    with caplog.at_level(logging.INFO, logger="sales_pipeline.quality.reconciliation"):
        reconcile(7, "valid rows", {"silver events": 5}, dropped="duplicates")

    assert caplog.messages == ["Reconciled 7 valid rows = 5 silver events + 2 duplicates"]


def test_more_rows_out_than_in_fails_even_with_dropped_rows():
    with pytest.raises(
        ReconciliationError,
        match=r"^7 valid rows gave 1 rows more than read: 8 silver events \+ -1 duplicates$",
    ):
        reconcile(7, "valid rows", {"silver events": 8}, dropped="duplicates")


def test_nothing_read_nothing_written():
    reconcile(0, "landing lines read", {"bronze rows": 0})
