"""Row count reconciliation: every row a job reads is accounted for in what it writes.

A job counts the rows it reads and where each of them went: written, quarantined, or left
out for a known reason. `reconcile` checks that the numbers add up and logs them, one line
per run. If they don't add up, rows were lost or multiplied without anyone deciding it: a
filter that drops the rows whose condition is null (found in 6.4), an inner join where a
left one was meant, a join that multiplies rows on a duplicated key, a write that misses a
partition. That is a bug, not bad input, so the job fails (`ReconciliationError`), like a
duplicate key (`checks.check_unique`).

Each part is counted on its own wherever possible, so a lost row shows as a difference. A
part that can only be counted as the difference (`dropped`, e.g. the duplicates a
deduplication removes) proves less: the check is then only that it isn't negative.

The jobs count what they read with `DataFrame.observe` while their writes run (the same
pass, no second read) and what they wrote by reading it back (what is really stored).
"""

import logging

logger = logging.getLogger(__name__)


class ReconciliationError(Exception):
    """The rows a job read don't add up to where they went."""


def reconcile(
    rows_in: int, read: str, rows_out: dict[str, int], dropped: str | None = None
) -> None:
    """Check that `rows_in` (described by `read`) equals the sum of `rows_out` (label ->
    rows); log the reconciliation, or raise ReconciliationError.

    With `dropped`, the rows a step removes on purpose (named by it) are the difference: the
    check is only that it isn't negative (no step here can add rows).
    """

    parts = dict(rows_out)
    if dropped is not None:
        parts[dropped] = rows_in - sum(rows_out.values())
    balance = " + ".join(f"{rows} {label}" for label, rows in parts.items())
    if dropped is not None and parts[dropped] < 0:
        raise ReconciliationError(
            f"{rows_in} {read} gave {-parts[dropped]} rows more than read: {balance}"
        )
    unaccounted = rows_in - sum(parts.values())
    if unaccounted:
        raise ReconciliationError(
            f"{rows_in} {read} != {balance} (= {sum(parts.values())}): "
            f"{unaccounted:+} rows unaccounted for"
        )
    logger.info("Reconciled %s %s = %s", rows_in, read, balance)
