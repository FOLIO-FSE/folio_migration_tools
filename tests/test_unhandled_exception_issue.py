"""A record that fails because of an unhandled exception gets a data issue."""

from datetime import datetime, timezone
from unittest.mock import Mock

import i18n
import pytest

from folio_migration_tools.helper import Helper
from folio_migration_tools.mapper_base import MapperBase
from folio_migration_tools.report_renderer import iter_reconciliation_rows, render_issues_tsv
from folio_migration_tools.report_store import (
    ReportStore,
    capture_row,
    record_outcome,
    set_active_store,
)


@pytest.fixture
def english(report_language):
    i18n.set("locale", "en")


def mapper(threshold=10):
    fake = Mock()
    fake.num_exceptions = 0
    fake.library_configuration.generic_exception_threshold = threshold
    fake.count_unhandled_exception = lambda: MapperBase.count_unhandled_exception(fake)
    return fake


def test_logs_the_legacy_line(english, caplog):
    caplog.set_level(26)
    Helper.log_unhandled_exception("row 3", ValueError("bad\nvalue  here"))
    assert caplog.records[-1].getMessage() == (
        "RECORD FAILED\trow 3\tUnhandled ValueError: bad value here\t"
    )


def test_generic_exception_handler_logs_an_issue_and_the_outcome(english, tmp_path):
    store = ReportStore(tmp_path / "e.sqlite")
    store.start_run("transform_items", started=datetime.now(timezone.utc).isoformat())
    set_active_store(store)
    capture_row(0, "items.tsv", {"id": "i0"}, labels=["i0"])
    record_outcome("created")
    capture_row(1, "items.tsv", {"id": "i1"})
    MapperBase.handle_generic_exception(mapper(), 1, KeyError("barcode"))
    store.finalize(datetime.now(timezone.utc).isoformat())
    set_active_store(None)
    db = tmp_path / "e.sqlite"
    issues = render_issues_tsv(db, "en", ["RECORD-UNHANDLED-EXCEPTION"]).splitlines()
    assert len(issues) == 1
    assert issues[0].startswith("RECORD FAILED\t")
    assert issues[0].split("\t")[2] == "Unhandled KeyError: 'barcode'"
    rows = {row[1]: row for row in iter_reconciliation_rows(db)}
    # the failed record is no longer one without an explanation, and it has the issue attached
    assert rows[1][3] == "failed"
    assert rows[1][6:] == (1, "RECORD-UNHANDLED-EXCEPTION")
    assert rows[0][3] == "created"  # the earlier record was recorded before the failure


def test_the_threshold_still_stops_the_task(english):
    fake = mapper(threshold=0)
    with pytest.raises(SystemExit):
        MapperBase.handle_generic_exception(fake, 1, RuntimeError("boom"))
