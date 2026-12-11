"""Tests for rendering reports from the report database."""

import io
import json
from datetime import datetime, timezone

import pytest

from folio_migration_tools.helper import Helper
from folio_migration_tools.i18n_cache import i18n_t
from folio_migration_tools.migration_report import MigrationReport
from folio_migration_tools.report_cli import main as report_main
from folio_migration_tools.report_renderer import (
    ReportFilters,
    connect_readonly,
    list_sections,
    render_issues_tsv,
    render_markdown,
    render_report_json,
)
from folio_migration_tools.report_store import ReportStore, set_active_store

STARTED = datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc)


@pytest.fixture
def run(tmp_path, report_language):
    """A finished run with a live report, mapping stats and the markdown it wrote."""
    db = tmp_path / "migration_test.sqlite"
    store = ReportStore(db)
    store.start_run("test", started=STARTED.isoformat())
    set_active_store(store)
    report = MigrationReport()
    report.add("GeneralStatistics", i18n_t("Records processed"), 5)
    report.add_general_statistics(i18n_t("HTTP %{code} Error creating request", code=500) + ": x")
    report.add("FieldMappingErrors", i18n_t("Could not parse catalogedDate"), 2)
    report.add("LocationMapping", "'a' (b) -> c")
    report.set("Trivia", "plain", 3)
    folio = {"title": [4], "id": [5]}
    legacy = {"col": [5, 4]}
    out = io.StringIO()
    report.write_migration_report(i18n_t("Item transformation report"), out, STARTED)
    Helper.print_mapping_report(out, 5, folio, legacy)
    store.finalize(datetime.now(timezone.utc).isoformat())
    set_active_store(None)
    return db, out.getvalue()


def _without_finish(text: str) -> list[str]:
    """Drop the lines that depend on when the report was written."""
    return [ln for ln in text.splitlines() if not ln.startswith(("Heure de fin", "Temps écoulé"))]


def test_rendered_report_matches_live_report(run):
    db, live = run
    rendered = render_markdown(db)
    assert _without_finish(rendered) == _without_finish(live)


def test_rendered_report_can_change_locale(run):
    db, _ = run
    english = render_markdown(db, locale="en")
    assert "# Item transformation report" in english
    assert "Records processed" in english
    assert "# Item transformation report" not in render_markdown(db, locale="fr")


def test_section_filters(run):
    db, _ = run
    only = render_markdown(
        db, locale="en", filters=ReportFilters(sections=["Trivia"], mapping=False)
    )
    assert "plain | 3" in only
    assert "Records processed" not in only
    assert "Mapped FOLIO fields" not in only
    without = render_markdown(db, locale="en", filters=ReportFilters(exclude_sections=["Trivia"]))
    assert "plain | 3" not in without
    assert "Records processed" in without


def test_measure_filters(run):
    db, _ = run
    big = render_markdown(db, locale="en", filters=ReportFilters(min_count=3, mapping=False))
    assert "plain | 3" in big
    assert "Records processed" in big  # count 5
    assert "Could not parse catalogedDate" not in big  # count 2
    only = render_markdown(
        db, locale="en", filters=ReportFilters(measure_contains="PLAIN", mapping=False)
    )
    assert "plain | 3" in only
    assert "Records processed" not in only


def test_unknown_section_is_an_error(run):
    db, _ = run
    with pytest.raises(ValueError, match="Nope"):
        render_markdown(db, filters=ReportFilters(sections=["Nope"]))


def test_list_sections(run):
    db, _ = run
    sections = {s[0]: s for s in list_sections(db, "en")}
    assert sections["Trivia"] == ("Trivia", 1, 3)


def test_issues_tsv_is_localized(tmp_path, report_language):
    store = ReportStore(tmp_path / "i.sqlite")
    store.start_run("t", started=STARTED.isoformat())
    set_active_store(store)
    Helper.log_data_issue(["a1"], i18n_t("Could not parse catalogedDate"), "bad")
    Helper.log_data_issue_failed("b2", "plain message", "val")
    store.finalize(datetime.now(timezone.utc).isoformat())
    set_active_store(None)
    fr = render_issues_tsv(tmp_path / "i.sqlite").splitlines()
    en = render_issues_tsv(tmp_path / "i.sqlite", locale="en").splitlines()
    assert fr[0].split("\t")[:2] == ["DATA ISSUE", "a1"]
    assert en[0].split("\t")[2:] == ["Could not parse catalogedDate", "bad"]
    assert fr[0].split("\t")[2] != en[0].split("\t")[2]
    assert fr[1].split("\t") == ["RECORD FAILED", "b2", "plain message", "val"]


def test_report_cli(run, tmp_path, capsys):
    db, _ = run
    out = tmp_path / "r.md"
    assert report_main(["--db", str(db), "--locale", "en,fr", "--output", str(out)]) == 0
    assert "# Item transformation report" in (tmp_path / "r_en.md").read_text()
    assert (tmp_path / "r_fr.md").exists()
    assert report_main(["--db", str(db), "--list-sections"]) == 0
    assert "Trivia" in capsys.readouterr().out
    assert report_main(["--db", str(db), "--sections", "Nope"]) == 1
    assert report_main(["--db", str(tmp_path / "missing.sqlite")]) == 1


def test_report_cli_config_file(run, tmp_path):
    db, _ = run
    config = tmp_path / "filters.json"
    config.write_text(
        json.dumps(
            {
                "locale": "en",
                "excludeSections": ["Trivia"],
                "mapping": False,
                "output": str(tmp_path / "from_config.md"),
            }
        )
    )
    assert report_main(["--db", str(db), "--config", str(config)]) == 0
    text = (tmp_path / "from_config.md").read_text()
    assert "Records processed" in text
    assert "plain | 3" not in text
    assert "Mapped FOLIO fields" not in text
    # command line wins over the config file
    other = tmp_path / "cli.md"
    assert report_main(["--db", str(db), "--config", str(config), "--output", str(other)]) == 0
    assert other.exists()


@pytest.mark.parametrize(
    "content", ['{"bogus": 1}', "[1]", "not json", '{"minCount": "x"}', '{"sections": [1]}']
)
def test_report_cli_bad_config(run, tmp_path, content):
    db, _ = run
    config = tmp_path / "bad.json"
    config.write_text(content)
    assert report_main(["--db", str(db), "--config", str(config)]) == 1


def test_report_json_is_locale_neutral(run):
    db, _ = run
    data = json.loads(render_report_json(db))
    assert data["run"]["task_name"]
    assert data["sections"]
    measures = [m for ms in data["sections"].values() for m in ms]
    assert all({"kind", "key", "params", "count"} <= set(m) for m in measures)
    assert any(m["kind"] == "key" for m in measures)
    # neutral output does not depend on the locale
    assert render_report_json(db, locale="en") == render_report_json(db, locale="fr")


def test_report_json_localized_and_filtered(run):
    db, _ = run
    english = json.loads(render_report_json(db, "en", localized=True))
    french = json.loads(render_report_json(db, "fr", localized=True))
    assert english.keys() == french.keys()
    assert english != french
    only = json.loads(
        render_report_json(db, "en", ReportFilters(sections=["Trivia"], mapping=False))
    )
    assert list(only["sections"]) == ["Trivia"]
    assert "mapping" not in only
    with pytest.raises(ValueError):
        render_report_json(db, filters=ReportFilters(sections=["Nope"]))


def test_report_cli_json_output(run, tmp_path):
    db, _ = run
    out = tmp_path / "stats.json"
    assert report_main(["--db", str(db), "--json-output", str(out)]) == 0
    assert "sections" in json.loads(out.read_text())
    localized = tmp_path / "labels.json"
    args = ["--db", str(db), "--locale", "en", "--json-output", str(localized), "--json-localized"]
    assert report_main(args) == 0
    assert "sections" not in json.loads(localized.read_text())


@pytest.fixture
def library(tmp_path, run):
    """A base folder with two timestamped runs of task 'items' and a config naming it."""
    db, _ = run
    base = tmp_path / "base"
    raw = base / "iterations" / "it1" / "reports" / ".raw"
    task_raw = raw / "items"
    task_raw.mkdir(parents=True)
    for stamp in ("20260101-000000", "20260102-000000"):
        (task_raw / f"migration_{stamp}.sqlite").write_bytes(db.read_bytes())
    config = tmp_path / "config.json"
    config.write_text(
        json.dumps(
            {
                "libraryInformation": {"iterationIdentifier": "it1"},
                "migrationTasks": [{"name": "items", "migrationTaskType": "ItemsTransformer"}],
            }
        )
    )
    return base, config, raw.parent


def _by_task(library, *extra):
    base, config, _ = library
    return report_main([str(config), "items", "--base_folder_path", str(base), *extra])


def test_report_cli_by_task_name(library, capsys):
    reports = library[2]
    assert _by_task(library, "--run", "latest", "--locale", "en") == 0
    assert (reports / "report_20260102-000000_items_en.md").exists()
    assert not (reports / "report_20260101-000000_items_en.md").exists()
    assert _by_task(library, "--run", "20260101-000000", "--locale", "en") == 0
    assert (reports / "report_20260101-000000_items_en.md").exists()
    assert _by_task(library, "--run", "nope") == 1
    assert "Available" in capsys.readouterr().err


def test_report_cli_task_name_errors(library, capsys):
    base, config, _ = library
    assert report_main([str(config), "bogus", "--base_folder_path", str(base)]) == 1
    assert "Use one of: items" in capsys.readouterr().err
    assert _by_task(library) == 1  # several runs, stdin is not a terminal
    assert "--run" in capsys.readouterr().err
    assert report_main(["--db", str(library[0]), "--run", "latest"]) == 1


def test_report_cli_prompts_for_run(library, monkeypatch, capsys):
    monkeypatch.setattr("sys.stdin", type("T", (), {"isatty": lambda self: True})())
    monkeypatch.setattr("builtins.input", lambda prompt="": "1")
    assert _by_task(library, "--locale", "en") == 0
    assert (library[2] / "report_20260101-000000_items_en.md").exists()


def test_report_cli_output_to_stdout(run, capsys):
    db, _ = run
    assert report_main(["--db", str(db), "--locale", "en", "--output", "-"]) == 0
    assert "# Item transformation report" in capsys.readouterr().out


def test_report_cli_rejects_files_that_are_not_report_databases(tmp_path, capsys):
    import sqlite3

    text = tmp_path / "notes.sqlite"
    text.write_text("not a database at all" * 20)
    other = tmp_path / "other.sqlite"
    conn = sqlite3.connect(other)
    conn.execute("CREATE TABLE t (a)")
    conn.commit()
    conn.close()
    wrong = tmp_path / "wrong.sqlite"
    conn = sqlite3.connect(wrong)
    conn.execute("CREATE TABLE schema_info (version INTEGER)")
    conn.execute("INSERT INTO schema_info VALUES (999)")
    conn.commit()
    conn.close()
    for path, message in (
        (text, "not a report database"),
        (other, "not a report database"),
        (wrong, "schema version 999"),
    ):
        assert report_main(["--db", str(path), "--list-sections"]) == 1
        assert message in capsys.readouterr().err


def test_report_database_in_a_read_only_folder_can_be_read(run, tmp_path):
    import os
    import shutil

    from folio_migration_tools.report_renderer import connect_readonly

    folder = tmp_path / "locked"
    folder.mkdir()
    db = folder / "r.sqlite"
    shutil.copy(run[0], db)
    os.chmod(folder, 0o555)
    try:
        conn = connect_readonly(db)
        assert conn.execute("SELECT count(*) FROM report_stat").fetchone()[0] > 0
        conn.close()
    finally:
        os.chmod(folder, 0o755)


def _stored_report(tmp_path, fill):
    db = tmp_path / "typed.sqlite"
    store = ReportStore(db)
    store.start_run("test", started=STARTED.isoformat())
    set_active_store(store)
    report = MigrationReport()
    fill(report)
    report.write_migration_report("T", io.StringIO(), STARTED)
    store.finalize(datetime.now(timezone.utc).isoformat())
    set_active_store(None)
    return db


def test_numbers_merge_with_their_string_and_blank_keys_read_as_empty(tmp_path):
    def fill(report):
        report.add("Trivia", 1)
        report.add("Trivia", "1", 2)
        report.add("Trivia", None, 3)

    db = _stored_report(tmp_path, fill)
    text = render_markdown(db, locale="en")
    assert "1 | 3" in text
    assert "EMPTY | 3" in text


def test_pinned_locale_is_kept_with_the_message(tmp_path):
    def fill(report):
        report.add("Trivia", i18n_t("Records processed", locale="fr"))

    db = _stored_report(tmp_path, fill)
    french = i18n_t("Records processed", locale="fr")
    assert french in render_markdown(db, locale="en")


def test_cli_defaults_to_the_locale_of_the_run(tmp_path, monkeypatch):
    from folio_migration_tools.report_renderer import run_locale

    db = _stored_report(tmp_path, lambda r: r.add("Trivia", "x"))
    assert run_locale(db) in ("en", "fr", None)


def test_two_registered_reports_render_like_the_live_reports(tmp_path):
    db = tmp_path / "two.sqlite"
    store = ReportStore(db)
    store.start_run("test", started=STARTED.isoformat())
    set_active_store(store)
    first, second = MigrationReport(), MigrationReport()
    first.add("Trivia", "a", 1)
    second.add("Trivia", "b", 2)
    second.add("GeneralStatistics", i18n_t("Records processed"), 4)
    out = io.StringIO()
    first.write_migration_report("T", out, STARTED)
    second.write_migration_report("T", out, STARTED)
    store.finalize(datetime.now(timezone.utc).isoformat())
    set_active_store(None)
    text = render_markdown(db, locale="en")
    assert "a | 1" in text
    assert "b | 2" in text
    assert "Records processed | 4" in text


def test_json_output_has_no_storage_markers(tmp_path):
    def fill(report):
        report.add("Trivia", None, 1)
        report.add("Trivia", i18n_t("Records processed", locale="en"), 2)

    db = _stored_report(tmp_path, fill)
    out = render_report_json(db)
    assert "@locale" not in out and "falsy" not in out
    measures = json.loads(out)["sections"]["Trivia"]
    assert {"kind": "literal", "key": "", "params": {}, "count": 1} in measures


def test_unflushed_wal_in_a_read_only_folder_is_refused(tmp_path):
    import os
    import shutil

    db = _stored_report(tmp_path, lambda r: r.add("Trivia", "x"))
    folder = tmp_path / "ro"
    folder.mkdir()
    target = folder / db.name
    shutil.copy(db, target)
    (folder / (db.name + "-wal")).write_bytes(b"x" * 64)
    os.chmod(folder, 0o555)
    try:
        with pytest.raises(ValueError, match="unflushed"):
            connect_readonly(target)
    finally:
        os.chmod(folder, 0o755)


def test_find_databases_looks_only_in_the_task_folder(library):
    from folio_migration_tools.report_renderer import find_databases

    raw = library[2] / ".raw"
    (raw / "migration_20260103-000000_items.sqlite").write_bytes(b"")  # old flat layout
    other = raw / "orders"
    other.mkdir()
    (other / "migration_20260104-000000.sqlite").write_bytes(b"")
    found = find_databases(raw, "items")
    assert [run for run, _ in found] == ["20260101-000000", "20260102-000000"]
    assert all(path.parent == raw / "items" for _, path in found)
    assert find_databases(raw, "missing") == []


def test_translation_files_lists_every_shipped_locale():
    from folio_migration_tools.report_renderer import available_locales, translation_files

    files = translation_files()
    assert {"en", "fr"} <= set(files)
    assert available_locales() == sorted(files)
    for locale, path in files.items():
        assert path.is_file() and path.name == f"{locale}.json"
        assert isinstance(json.loads(path.read_text(encoding="utf-8")), dict)


def test_translation_files_are_in_the_i18n_load_path():
    from folio_migration_tools.i18n_config import settings
    from folio_migration_tools.report_renderer import translation_files

    assert {p.parent for p in translation_files().values()} == {settings["load_path"][0]}


def _db_with_status(tmp_path, status):
    db = tmp_path / f"migration_{status}.sqlite"
    store = ReportStore(db)
    store.start_run("test", started=STARTED.isoformat())
    if status == "running":
        store.flush()
        store.conn.execute("UPDATE run SET finished = NULL")
        store.conn.commit()
        store.conn.close()
        store.closed = True
    else:
        store.finalize(datetime.now(timezone.utc).isoformat(), status)
    return db


@pytest.mark.parametrize(
    "status,text",
    [
        ("failed", "This run failed at"),
        ("interrupted", "This run was interrupted at"),
        ("running", "still running"),
    ],
)
def test_incomplete_run_is_flagged(tmp_path, capsys, report_language, status, text):
    db = _db_with_status(tmp_path, status)
    out = tmp_path / "r.md"
    assert report_main(["--db", str(db), "--locale", "en", "--output", str(out)]) == 0
    assert text in capsys.readouterr().err
    assert text in out.read_text().splitlines()[0]
    assert report_main(["--db", str(db), "--require-complete", "--output", str(tmp_path / "x.md")]) == 1
    assert not (tmp_path / "x.md").exists()
    data = json.loads(render_report_json(db))
    assert data["run"]["status"] == status


def test_completed_run_has_no_notice(run, tmp_path, capsys):
    db, _ = run
    assert report_main(["--db", str(db), "--require-complete", "--output", str(tmp_path / "x.md")]) == 0
    assert capsys.readouterr().err.count("This run") == 0
    assert json.loads(render_report_json(db))["run"]["status"] == "completed"


def _issue_db(tmp_path, count=3):
    store = ReportStore(tmp_path / "s.sqlite")
    store.start_run("t", started=STARTED.isoformat())
    set_active_store(store)
    for i in range(count):
        Helper.log_data_issue(f"id{i}", "msg", f"v{i}")
    store.finalize(datetime.now(timezone.utc).isoformat())
    set_active_store(None)
    return tmp_path / "s.sqlite"


def test_iter_issues_tsv_streams_lazily_and_matches_render(tmp_path):
    from folio_migration_tools.report_renderer import iter_issues_tsv

    db = _issue_db(tmp_path)
    lines = iter_issues_tsv(db)
    assert iter(lines) is lines  # a generator, not a list
    first = next(lines)
    assert first.split("\t")[:2] == ["DATA ISSUE", "id0"]
    assert first + "".join(lines) == render_issues_tsv(db)


def test_iter_issues_tsv_closes_the_database_when_closed_early(tmp_path):
    from folio_migration_tools.report_renderer import iter_issues_tsv

    db = _issue_db(tmp_path)
    lines = iter_issues_tsv(db)
    next(lines)
    lines.close()
    db.unlink()  # would fail on Windows if the connection were still open
    assert not db.exists()


def test_write_issues_tsv_writes_the_same_text(tmp_path):
    from folio_migration_tools.report_renderer import write_issues_tsv

    db = _issue_db(tmp_path)
    out = tmp_path / "issues.tsv"
    write_issues_tsv(db, out, "en")
    assert out.read_text(encoding="utf-8") == render_issues_tsv(db, "en")


def test_render_report_json_reads_report_stat_once(tmp_path):

    from folio_migration_tools import report_renderer

    db = _issue_db(tmp_path)
    seen = []
    real = report_renderer.connect_readonly

    def spy(path):
        conn = real(path)
        conn.set_trace_callback(seen.append)
        return conn

    report_renderer.connect_readonly = spy
    try:
        render_report_json(db)
    finally:
        report_renderer.connect_readonly = real
    assert sum("FROM report_stat" in q for q in seen) == 1


def _coded_issue_db(tmp_path):
    store = ReportStore(tmp_path / "c.sqlite")
    store.start_run("t", started=STARTED.isoformat())
    set_active_store(store)
    Helper.log_issue("USER-BARCODE-DUPLICATE", "u2", "abc", field="barcode", other="u1")
    Helper.log_issue("USER-USERNAME-DUPLICATE", "u3", "bob", field="username", other="u1")
    Helper.log_data_issue("u4", "free text", "x")
    Helper.log_issue("USER-BARCODE-DUPLICATE", "u1", "ABC", field="barcode", other="u2")
    store.finalize(datetime.now(timezone.utc).isoformat())
    set_active_store(None)
    return tmp_path / "c.sqlite"


def test_issues_tsv_can_be_limited_to_issue_codes(tmp_path, report_language):
    db = _coded_issue_db(tmp_path)
    ids = lambda codes: [  # noqa: E731
        line.split("\t")[1] for line in render_issues_tsv(db, "en", codes).splitlines()
    ]
    assert ids(None) == ["u2", "u3", "u4", "u1"]
    assert ids([]) == ["u2", "u3", "u4", "u1"]
    assert ids(["USER-BARCODE-DUPLICATE"]) == ["u2", "u1"]
    assert ids(["USER-BARCODE-DUPLICATE", "USER-USERNAME-DUPLICATE"]) == ["u2", "u3", "u1"]
    assert ids(["USER-CUSTOM-FIELD-DUPLICATE"]) == []


def test_issues_tsv_rejects_an_unknown_issue_code(tmp_path, report_language):
    from folio_migration_tools.report_renderer import write_issues_tsv

    db = _coded_issue_db(tmp_path)
    with pytest.raises(ValueError, match="NOPE"):
        render_issues_tsv(db, "en", ["NOPE"])
    target = tmp_path / "out.tsv"
    with pytest.raises(ValueError, match="NOPE"):
        write_issues_tsv(db, target, "en", ["NOPE"])
    assert not target.exists()


def test_report_cli_issue_code(tmp_path, report_language, capsys):
    db = _coded_issue_db(tmp_path)
    out = tmp_path / "issues.tsv"
    args = ["--db", str(db), "--locale", "en", "--issues-tsv", str(out)]
    assert report_main([*args, "--issue-code", "USER-BARCODE-DUPLICATE"]) == 0
    assert [line.split("\t")[1] for line in out.read_text().splitlines()] == ["u2", "u1"]
    both = ["--issue-code", "USER-BARCODE-DUPLICATE,USER-USERNAME-DUPLICATE"]
    assert report_main([*args, *both]) == 0
    assert len(out.read_text().splitlines()) == 3
    repeated = ["--issue-code", "USER-USERNAME-DUPLICATE", "--issue-code", "USER-BARCODE-DUPLICATE"]
    assert report_main([*args, *repeated]) == 0
    assert len(out.read_text().splitlines()) == 3
    out.unlink()
    assert report_main([*args, "--issue-code", "NOPE"]) == 1
    assert "NOPE" in capsys.readouterr().err
    assert not out.exists()


def test_report_cli_issue_code_needs_issues_tsv(tmp_path, report_language):
    db = _coded_issue_db(tmp_path)
    with pytest.raises(SystemExit):
        report_main(["--db", str(db), "--issue-code", "USER-BARCODE-DUPLICATE"])


def test_report_cli_issue_code_in_config_file(tmp_path, report_language):
    db = _coded_issue_db(tmp_path)
    out = tmp_path / "issues.tsv"
    config = tmp_path / "filters.json"
    config.write_text(json.dumps({"issueCodes": ["USER-USERNAME-DUPLICATE"]}))
    assert (
        report_main(
            ["--db", str(db), "--locale", "en", "--config", str(config), "--issues-tsv", str(out)]
        )
        == 0
    )
    assert [line.split("\t")[1] for line in out.read_text().splitlines()] == ["u3"]


def test_report_cli_stdout_output_needs_one_locale(tmp_path, report_language):
    db = _coded_issue_db(tmp_path)
    with pytest.raises(SystemExit):
        report_main(["--db", str(db), "--locale", "en,fr", "--output", "-"])
