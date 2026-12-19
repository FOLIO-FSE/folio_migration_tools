"""The failed records counter of a task is tied to every record_failed code it counted."""

import sqlite3

from folio_migration_tools.custom_exceptions import TransformationRecordFailedError
from folio_migration_tools.helper import Helper
from folio_migration_tools.migration_report import MigrationReport
from folio_migration_tools.report_store import ReportStore, set_active_store


def _run(tmp_path, body, measure="Records failed"):
    store = ReportStore(tmp_path / "r.db")
    store.start_run("test", started="2026-01-01T00:00:00+00:00")
    set_active_store(store)
    try:
        report = MigrationReport()
        report.set_failed_counter("GeneralStatistics", measure)
        body(report)
        store.finalize("2026-01-01")
    finally:
        set_active_store(None)
    return sqlite3.connect(tmp_path / "r.db")


def test_many_codes_are_tied_to_one_counter(tmp_path, report_language):
    def body(report):
        TransformationRecordFailedError("1", code="USER-LAST-NAME-MISSING").log_it()
        TransformationRecordFailedError("2", code="MARC-NO-852").log_it()
        TransformationRecordFailedError("3", code="MARC-NO-852").log_it()
        TransformationRecordFailedError("4", "no code at all").log_it()
        Helper.log_issue("HOLD-LOC-MULTIPLE", "5", "x")  # not a failure

    conn = _run(tmp_path, body)
    count = conn.execute(
        "SELECT count FROM report_stat WHERE measure_key = 'Records failed'"
    ).fetchone()[0]
    codes = {
        row[0]
        for row in conn.execute(
            "SELECT c.code FROM report_stat_code l JOIN issue_code c USING (code_id)"
            " WHERE l.measure_key = 'Records failed'"
        )
    }
    failed_issues = conn.execute(
        "SELECT count(*) FROM data_issue WHERE issue_type = 'RECORD FAILED'"
    ).fetchone()[0]
    assert codes == {"USER-LAST-NAME-MISSING", "MARC-NO-852"}
    assert count == failed_issues == 4


def test_without_a_declared_counter_nothing_is_tied(tmp_path, report_language):
    store = ReportStore(tmp_path / "r.db")
    store.start_run("test", started="2026-01-01T00:00:00+00:00")
    set_active_store(store)
    try:
        report = MigrationReport()
        TransformationRecordFailedError("1", code="MARC-NO-852").log_it()
        assert report.report == {}
        store.finalize("2026-01-01")
    finally:
        set_active_store(None)
    conn = sqlite3.connect(tmp_path / "r.db")
    assert conn.execute("SELECT count(*) FROM report_stat_code").fetchone()[0] == 0


def test_explicit_measure_is_also_tied(tmp_path, report_language):
    conn = _run(tmp_path, lambda report: Helper.log_issue("ITEM-BARCODE-DUPLICATE", "1", "b"))
    rows = conn.execute(
        "SELECT c.code, l.measure_key FROM report_stat_code l JOIN issue_code c USING (code_id)"
    ).fetchall()
    assert rows == [("ITEM-BARCODE-DUPLICATE", "Duplicate barcodes")]
