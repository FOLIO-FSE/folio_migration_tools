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


def _failed_count(conn, measure="Records failed"):
    row = conn.execute(
        "SELECT count FROM report_stat WHERE measure_key = ?", (measure,)
    ).fetchone()
    return row[0] if row else 0


def test_a_record_with_several_failures_is_counted_once(tmp_path, report_language):
    from folio_migration_tools.report_store import capture_row

    def body(report):
        capture_row(1, "requests.tsv", {"item_barcode": "I1"})
        Helper.log_issue("REQ-NO-ITEM-BARCODE", "", "{}")
        Helper.log_issue("REQ-NO-PATRON-BARCODE", "", "{}")
        TransformationRecordFailedError("1", "no code at all").log_it()
        capture_row(2, "requests.tsv", {"item_barcode": "I2"})
        Helper.log_issue("REQ-SOURCE-INVALID", "", "{}", message="a - b")
        Helper.log_issue("REQ-SOURCE-INVALID", "", "{}", message="c - d")
        # The same row again, as in a later phase of the task
        capture_row(1, "requests.tsv", {"item_barcode": "I1"})
        Helper.log_issue("REQ-CREATE-ERROR", "", "{}", message="oops")

    conn = _run(tmp_path, body)
    assert _failed_count(conn) == 2
    failed_lines = conn.execute(
        "SELECT count(*) FROM data_issue WHERE issue_type = 'RECORD FAILED'"
    ).fetchone()[0]
    assert failed_lines == 6


def test_failure_about_other_records_is_not_counted_but_is_tied(tmp_path, report_language):
    from folio_migration_tools.report_store import capture_row, without_current_record

    def body(report):
        capture_row(1, "requests.tsv", {"item_barcode": "I1"})
        with without_current_record():
            # A barcode used by three requests: each is counted by its own failure
            Helper.log_issue("CIRC-ITEM-NOT-FOUND", [1, 2, 3], "Barcode: I1")
        Helper.log_issue("REQ-NO-ITEM-BARCODE", "", "{}")

    conn = _run(tmp_path, body)
    assert _failed_count(conn) == 1
    codes = {
        row[0]
        for row in conn.execute(
            "SELECT c.code FROM report_stat_code l JOIN issue_code c USING (code_id)"
        )
    }
    assert codes == {"CIRC-ITEM-NOT-FOUND", "REQ-NO-ITEM-BARCODE"}


def test_record_failed_exception_counts_whatever_the_code_severity(tmp_path, report_language):
    from folio_migration_tools.report_store import capture_row

    def body(report):
        capture_row(1, "users.json", {"barcode": "b"})
        # A duplicate barcode is a warning, but the users task can be set to fail on it
        TransformationRecordFailedError(
            "u2", data_value="b", code="USER-BARCODE-DUPLICATE", field="barcode", other="u1"
        ).log_it()

    conn = _run(tmp_path, body)
    assert _failed_count(conn) == 1


def test_counts_without_a_report_database(report_language):
    """The migration report counts the same when the database could not be created."""
    from folio_migration_tools.i18n_cache import i18n_t
    from folio_migration_tools.report_store import capture_row, without_current_record

    set_active_store(None)
    report = MigrationReport()
    report.set_failed_counter("GeneralStatistics", "Records failed")
    capture_row(1, "items.tsv", {"barcode": "b"})
    Helper.log_issue("REQ-NO-ITEM-BARCODE", "", "{}")
    TransformationRecordFailedError("1", code="MARC-NO-852").log_it()
    with without_current_record():
        Helper.log_issue("CIRC-ITEM-NOT-FOUND", [1, 2], "Barcode: b")
    capture_row(2, "items.tsv", {"barcode": "b"})
    # A code that declares its own counter
    Helper.log_issue("ITEM-BARCODE-DUPLICATE", "2", "b")
    TransformationRecordFailedError("2", "no code at all").log_it()

    stats = report.report["GeneralStatistics"]
    assert stats["Records failed"] == 2
    assert stats[i18n_t("Duplicate barcodes")] == 1
