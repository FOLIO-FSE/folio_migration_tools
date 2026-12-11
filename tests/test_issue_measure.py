"""An issue code that declares a measure counts it when logged, and the report row keeps the code."""

import sqlite3

from folio_migration_tools import issue_codes
from folio_migration_tools.i18n_cache import i18n_t
from folio_migration_tools.helper import Helper
from folio_migration_tools.migration_report import MigrationReport
from folio_migration_tools.report_store import ReportStore, set_active_store


def test_logging_counts_the_declared_measure(tmp_path, report_language):
    store = ReportStore(tmp_path / "r.db")
    store.start_run("test", started="2026-01-01T00:00:00+00:00")
    set_active_store(store)
    try:
        report = MigrationReport()
        Helper.log_issue("ITEM-BARCODE-DUPLICATE", "1", "b")
        Helper.log_issue("ITEM-BARCODE-DUPLICATE", "2", "b")
        Helper.log_issue("HOLD-LOC-MULTIPLE", "3", "x")  # declares no measure
        assert report.report["GeneralStatistics"][i18n_t("Duplicate barcodes")] == 2
        assert list(report.report) == ["GeneralStatistics"]
        store.finalize("2026-01-01")
    finally:
        set_active_store(None)
    conn = sqlite3.connect(tmp_path / "r.db")
    row = conn.execute(
        "SELECT r.count, c.code FROM report_stat r JOIN issue_code c USING (code_id)"
    ).fetchall()
    assert row == [(2, "ITEM-BARCODE-DUPLICATE")]


def test_declared_measures_are_pairs():
    for code in issue_codes.REGISTRY.values():
        if code.measure is not None:
            assert len(code.measure) == 2 and all(isinstance(m, str) for m in code.measure)
