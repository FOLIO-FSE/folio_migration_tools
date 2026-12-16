"""The reconciliation table written to a file, and the summary it comes with."""

import csv
import json
import sqlite3
import sys
from datetime import datetime, timezone

import pytest

from folio_migration_tools.helper import Helper
from folio_migration_tools.report_cli import main as report_main
from folio_migration_tools.report_renderer import (
    RECONCILIATION_COLUMNS,
    connect_readonly,
    iter_reconciliation_rows,
    reconciliation,
    render_reconciliation,
    write_reconciliation,
)
from folio_migration_tools.report_store import ReportStore, record_outcome, set_active_store

BARCODE = "USER-BARCODE-DUPLICATE"
USERNAME = "USER-USERNAME-DUPLICATE"

EXPECTED = [
    ("f.mrc", 0, "b0", "created", "uuid0", "in0", 2, f"{BARCODE};{USERNAME}"),
    ("f.mrc", 1, "b1", "created", None, None, 1, BARCODE),  # issue logged on another record
    ("f.mrc", 2, "b2", "failed", None, None, 0, None),
    ("f.mrc", 3, "b3", "failed", None, None, 1, None),
    ("f.mrc", 4, "b4", "failed", None, None, 1, USERNAME),  # issue logged on another record
    ("f.mrc", 5, "b5", "created", None, None, 0, None),
    ("g.mrc", 0, "c0", "merged", None, None, 0, None),
]


def _record(store, legacy_id, file, index, outcome, folio_id=None, hrid=None):
    store.set_current_record(legacy_id, file, index, "marc")
    record_outcome(outcome, folio_id, hrid)


@pytest.fixture
def db(tmp_path):
    store = ReportStore(tmp_path / "recon.sqlite")
    store.start_run("transform_users", started=datetime.now(timezone.utc).isoformat())
    set_active_store(store)
    _record(store, "b0", "f.mrc", 0, "created", "uuid0", "in0")
    Helper.log_issue(BARCODE, "b0", "abc", field="barcode", other="x")
    Helper.log_issue(USERNAME, "b0", "bob", field="username", other="x")
    _record(store, "b1", "f.mrc", 1, "created")
    _record(store, "b2", "f.mrc", 2, "failed")
    _record(store, "b3", "f.mrc", 3, "failed")
    Helper.log_data_issue("b3", "free text", "v")
    _record(store, "b4", "f.mrc", 4, "failed")
    _record(store, "b5", "f.mrc", 5, "created")
    # Issues about b1 and b4 while b5 is the current record, so they are not linked to b1 or b4
    Helper.log_issue(BARCODE, "b1", "abc", field="barcode", other="x")
    Helper.log_issue(USERNAME, "b4", "bob", field="username", other="x")
    _record(store, "c0", "g.mrc", 0, "merged")
    store.finalize(datetime.now(timezone.utc).isoformat())
    set_active_store(None)
    return tmp_path / "recon.sqlite"


def test_one_row_per_record_with_issue_counts_and_codes(db):
    assert list(iter_reconciliation_rows(db)) == EXPECTED


def test_failed_without_issue_counts_issues_logged_on_another_record(db):
    conn = connect_readonly(db)
    try:
        run_id = conn.execute("SELECT max(run_id) FROM run").fetchone()[0]
        data = reconciliation(conn, run_id)
    finally:
        conn.close()
    assert data["failed_without_issue"] == [("f.mrc", 2, "b2")]


def test_csv_header_is_in_the_locale(db, tmp_path, report_language):
    target = tmp_path / "out.csv"
    assert write_reconciliation(db, target, "en") == 7
    rows = list(csv.reader(target.open(encoding="utf-8")))
    assert rows[0] == [
        "Source file",
        "Source index",
        "Legacy ID",
        "Outcome",
        "FOLIO ID",
        "HRID",
        "Issue count",
        "Issue codes",
    ]
    assert rows[1] == ["f.mrc", "0", "b0", "created", "uuid0", "in0", "2", f"{BARCODE};{USERNAME}"]
    assert rows[3] == ["f.mrc", "2", "b2", "failed", "", "", "0", ""]
    write_reconciliation(db, target, "fr")
    french = list(csv.reader(target.open(encoding="utf-8")))
    assert french[0][0] == "Fichier source"
    assert french[0] != rows[0]
    assert french[1:] == rows[1:]  # the values are the same in every language


def test_tsv(db, tmp_path, report_language):
    target = tmp_path / "out.tsv"
    write_reconciliation(db, target, "en")
    lines = target.read_text(encoding="utf-8").splitlines()
    assert lines[0].split("\t")[:2] == ["Source file", "Source index"]
    assert lines[2].split("\t") == ["f.mrc", "1", "b1", "created", "", "", "1", BARCODE]
    assert len(lines) == 8


def test_sqlite_has_fixed_column_names_and_replaces_only_its_table(db, tmp_path, report_language):
    target = tmp_path / "out.sqlite"
    conn = sqlite3.connect(target)
    conn.execute("CREATE TABLE keep (x)")
    conn.execute("CREATE TABLE reconciliation (old)")
    conn.commit()
    conn.close()
    assert write_reconciliation(db, target, "fr") == 7
    conn = sqlite3.connect(target)
    columns = [r[1] for r in conn.execute("PRAGMA table_info(reconciliation)")]
    assert columns == list(RECONCILIATION_COLUMNS)
    assert conn.execute("SELECT * FROM reconciliation ORDER BY 1, 2").fetchall() == EXPECTED
    assert conn.execute("SELECT count(*) FROM keep").fetchone()[0] == 0
    conn.close()
    write_reconciliation(db, target, "fr")  # a second write replaces the table, not appends
    conn = sqlite3.connect(target)
    assert conn.execute("SELECT count(*) FROM reconciliation").fetchone()[0] == 7
    conn.close()


def test_duckdb(db, tmp_path, report_language):
    duckdb = pytest.importorskip("duckdb")
    target = tmp_path / "out.duckdb"
    assert write_reconciliation(db, target, "en") == 7
    conn = duckdb.connect(str(target), read_only=True)
    columns = [r[0] for r in conn.execute("DESCRIBE reconciliation").fetchall()]
    rows = conn.execute("SELECT * FROM reconciliation ORDER BY source_file, source_index")
    assert columns == list(RECONCILIATION_COLUMNS)
    assert rows.fetchall() == EXPECTED
    conn.close()


def test_parquet(db, tmp_path, report_language):
    duckdb = pytest.importorskip("duckdb")
    target = tmp_path / "out.parquet"
    target.write_bytes(b"not parquet")  # a Parquet file is overwritten
    assert write_reconciliation(db, target, "fr") == 7
    conn = duckdb.connect()
    columns = [
        r[0] for r in conn.execute("DESCRIBE SELECT * FROM read_parquet(?)", [str(target)]).fetchall()
    ]
    rows = conn.execute(
        "SELECT * FROM read_parquet(?) ORDER BY source_file, source_index", [str(target)]
    ).fetchall()
    conn.close()
    assert columns == list(RECONCILIATION_COLUMNS)  # fixed names, whatever the locale
    assert rows == EXPECTED


def test_parquet_column_types(db, tmp_path):
    duckdb = pytest.importorskip("duckdb")
    target = tmp_path / "out.parquet"
    write_reconciliation(db, target)
    conn = duckdb.connect()
    types = dict(
        conn.execute("SELECT name, type FROM parquet_schema(?)", [str(target)]).fetchall()
    )
    conn.close()
    assert types["source_index"] == "INT64"
    assert types["issue_count"] == "INT64"
    assert types["legacy_id"] == "BYTE_ARRAY"


def test_parquet_is_compressed_with_zstd(db, tmp_path):
    duckdb = pytest.importorskip("duckdb")
    target = tmp_path / "out.parquet"
    write_reconciliation(db, target)
    conn = duckdb.connect()
    codecs = conn.execute(
        "SELECT DISTINCT compression FROM parquet_metadata(?)", [str(target)]
    ).fetchall()
    conn.close()
    assert codecs == [("ZSTD",)]


def test_unknown_extension_writes_nothing(db, tmp_path):
    target = tmp_path / "out.xlsx"
    with pytest.raises(ValueError, match="extension"):
        write_reconciliation(db, target)
    assert not target.exists()


@pytest.mark.parametrize(
    "name,extra", [("out.duckdb", "duckdb"), ("out.parquet", "parquet")]
)
def test_duckdb_and_parquet_need_the_package(db, tmp_path, monkeypatch, name, extra):
    monkeypatch.setitem(sys.modules, "duckdb", None)
    target = tmp_path / name
    with pytest.raises(ValueError, match=rf"folio_migration_tools\[{extra}\]"):
        write_reconciliation(db, target)
    assert not target.exists()


def test_cli_prints_the_summary_and_writes_the_file(db, tmp_path, capsys, report_language):
    target = tmp_path / "out.csv"
    assert report_main(["--db", str(db), "--locale", "en", "--reconciliation-file", str(target)]) == 0
    captured = capsys.readouterr()
    assert "Record reconciliation" in captured.out
    assert "Failed without a data issue: 1" in captured.out
    assert "Wrote 7 records" in captured.err
    assert len(target.read_text(encoding="utf-8").splitlines()) == 8


def test_cli_writes_one_parquet_file_for_several_locales(db, tmp_path, report_language):
    pytest.importorskip("duckdb")
    target = tmp_path / "out.parquet"
    assert report_main(["--db", str(db), "--locale", "en,fr", "--reconciliation-file", str(target)]) == 0
    assert target.exists()
    assert not (tmp_path / "out_en.parquet").exists()


def test_cli_writes_a_csv_per_locale_and_one_database(db, tmp_path, report_language):
    target = tmp_path / "out.csv"
    assert report_main(["--db", str(db), "--locale", "en,fr", "--reconciliation-file", str(target)]) == 0
    assert (tmp_path / "out_en.csv").exists() and (tmp_path / "out_fr.csv").exists()
    database = tmp_path / "out.sqlite"
    assert report_main(["--db", str(db), "--locale", "en,fr", "--reconciliation-file", str(database)]) == 0
    assert database.exists()
    assert not (tmp_path / "out_en.sqlite").exists()


def test_cli_rejects_an_unknown_format(db, tmp_path, capsys):
    target = tmp_path / "out.xlsx"
    assert report_main(["--db", str(db), "--reconciliation-file", str(target)]) == 1
    assert "extension" in capsys.readouterr().err
    assert not target.exists()


def test_cli_warns_when_no_outcomes_were_recorded(tmp_path, capsys, report_language):
    store = ReportStore(tmp_path / "empty.sqlite")
    store.start_run("t", started=datetime.now(timezone.utc).isoformat())
    store.finalize(datetime.now(timezone.utc).isoformat())
    target = tmp_path / "out.csv"
    args = ["--db", str(tmp_path / "empty.sqlite"), "--locale", "en", "--reconciliation-file"]
    assert report_main([*args, str(target)]) == 0
    assert "did not record" in capsys.readouterr().err
    assert len(target.read_text(encoding="utf-8").splitlines()) == 1


def test_cli_reconciliation_file_in_config_file(db, tmp_path, report_language):
    target = tmp_path / "out.tsv"
    config = tmp_path / "filters.json"
    config.write_text(json.dumps({"reconciliationFile": str(target)}))
    assert report_main(["--db", str(db), "--locale", "en", "--config", str(config)]) == 0
    assert target.exists()


def test_the_summary_says_when_the_list_of_failures_is_cut_short(tmp_path, report_language):
    store = ReportStore(tmp_path / "many.sqlite")
    store.start_run("t", started=datetime.now(timezone.utc).isoformat())
    set_active_store(store)
    for i in range(101):
        _record(store, f"b{i}", "f.mrc", i, "failed")
    store.finalize(datetime.now(timezone.utc).isoformat())
    set_active_store(None)
    text = render_reconciliation(tmp_path / "many.sqlite", "en")
    assert "Failed without a data issue: 101" in text
    assert "Showing the first 100" in text
    assert text.count("\n- ") == 100


def _multi_id_db(tmp_path, log_second_id):
    store = ReportStore(tmp_path / "multi.sqlite")
    store.start_run("transform_bibs", started=datetime.now(timezone.utc).isoformat())
    set_active_store(store)
    store.set_current_record(["b1", "b2"], "f.mrc", 0, "marc")
    record_outcome("failed")
    store.set_current_record("c1", "f.mrc", 1, "marc")
    if log_second_id:
        # Logged while another record is current, so only the id links it to record 0
        Helper.log_issue(BARCODE, "b2", "abc", field="barcode", other="x")
        if log_second_id == "both":
            Helper.log_issue(USERNAME, "b1", "bob", field="username", other="x")  # main id too
    store.finalize(datetime.now(timezone.utc).isoformat())
    set_active_store(None)
    return tmp_path / "multi.sqlite"


def test_issue_logged_with_a_second_id_counts_for_the_record(tmp_path):
    db = _multi_id_db(tmp_path, "both")
    row = next(r for r in iter_reconciliation_rows(db) if r[1] == 0)
    assert row[2] == "b1" and row[6] == 2  # one per issue, no double count
    assert set(row[7].split(";")) == {BARCODE, USERNAME}


def test_silent_multi_id_failure_is_listed_until_an_issue_names_its_second_id(tmp_path):
    for logged, expected in ((False, [("f.mrc", 0, "b1")]), (True, [])):
        db = _multi_id_db(tmp_path, logged)
        conn = connect_readonly(db)
        try:
            run_id = conn.execute("SELECT max(run_id) FROM run").fetchone()[0]
            data = reconciliation(conn, run_id)
        finally:
            conn.close()
        assert data["failed_without_issue"] == expected
        db.unlink()


def test_reconciliation_columns_are_unchanged():
    assert RECONCILIATION_COLUMNS == (
        "source_file", "source_index", "legacy_id", "outcome", "folio_id", "hrid",
        "issue_count", "issue_codes",
    )
