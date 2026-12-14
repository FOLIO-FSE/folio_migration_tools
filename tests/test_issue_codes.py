import logging
import sqlite3

import i18n
import pytest

from folio_migration_tools import issue_codes
from folio_migration_tools.helper import Helper
from folio_migration_tools.issue_codes import IssueCode
from folio_migration_tools.report_renderer import connect_readonly, translation_files
from folio_migration_tools.report_store import ReportStore, set_active_store

import json


@pytest.fixture
def codes(monkeypatch, report_language):
    i18n.set("locale", "en")
    registry = issue_codes._build(
        (
            IssueCode("TST-WARN", "warning", "mapping", "%{fields_criteria} empty or not set", ("fields_criteria",)),
            IssueCode("TST-FAIL", "record_failed", "record", "%{action} error: %{message}"),
            IssueCode("TST-INFO", "info", "mapping", "see data issues log"),
            IssueCode("TST-ERR", "error", "mapping", "%{action} error. http status: %{status}"),
        )
    )
    monkeypatch.setattr(issue_codes, "REGISTRY", registry)
    yield registry
    issue_codes.set_log_codes(False)


def test_registry_has_no_duplicates():
    with pytest.raises(ValueError, match="Duplicate"):
        issue_codes._build(
            (IssueCode("A", "info", "c", "k"), IssueCode("A", "error", "c", "k2"))
        )


def test_unknown_severity_is_rejected():
    with pytest.raises(ValueError):
        IssueCode("A", "fatal", "c", "k")


def test_registered_message_keys_exist_in_all_translations():
    for locale, path in translation_files().items():
        keys = json.loads(path.read_text(encoding="utf-8"))
        for code in issue_codes.REGISTRY.values():
            assert code.message_key in keys, f"{code.code} missing from {locale}"


# Severity follows what happens to the source data (report_database_developers.md). These are
# the decisions that matter most, because captureInfoIssueRecords skips the legacy record of a
# record whose only issues are info.
SEVERITY_DECISIONS = {
    # Re-decoded or rewritten by a heuristic: review
    "MARC-8-ESCAPES-TRANSLATED": "warning",
    "MARC-PARSE-REPAIRED-MARC8": "warning",
    "MARC-PARSE-REPAIRED-DAGGER": "warning",
    "MARC-PARSE-REPAIRED-LATIN1": "warning",
    "MARC-PARSE-REPAIRED": "warning",
    "MARC-TEXT-FIDELITY-WARNING": "warning",
    # Characters lost or left wrong in the FOLIO record
    "MARC-8-DECODING-WARNING": "error",
    "MARC-8-ESCAPES-UNTRANSLATED": "error",
    "MARC-TEXT-REPLACEMENT-CHARACTER": "error",
    # The relator term is kept in contributorTypeText
    "MARC-CONTRIBUTOR-CODE-MAPPING-FAILED": "info",
    "MARC-CONTRIBUTOR-NAME-MAPPING-FAILED": "info",
    "MARC-RELATOR-4-MAPPING-FAILED": "info",
    "MARC-RELATOR-E-MAPPING-FAILED": "info",
}


@pytest.mark.parametrize("code,severity", sorted(SEVERITY_DECISIONS.items()))
def test_severity_follows_what_happens_to_the_source_data(code, severity):
    assert issue_codes.get_code(code).severity == severity


# A missing item, user, instance or holdings record is not reference data
LINKED_RECORD_CODES = {
    "CIRC-ITEM-NOT-FOUND",
    "CIRC-PATRON-NOT-FOUND",
    "CIRC-PATRON-MULTIPLE",
    "CIRC-PATRON-NO-GROUP",
    "CIRC-PATRON-NO-BARCODE",
    "CIRC-PATRON-NO-IDENTIFIER",
    "REQ-ITEM-NOT-FOUND",
    "REQ-PATRON-NOT-FOUND",
    "REQ-NO-ITEM-BARCODE",
    "REQ-NO-PATRON-BARCODE",
    "LOAN-USER-NOT-DEACTIVATED",
    "REQ-USER-NOT-DEACTIVATED",
    "ORDER-INSTANCE-NOT-FOUND",
    "ORDER-ORGANIZATION-NOT-FOUND",
    "ITEM-HOLDINGS-NOT-FOUND",
    "ITEM-BOUNDWITH-HOLDINGS-NOT-FOUND",
    "HOLD-BIB-ID-NOT-IN-MAP",
    "HOLD-BOUNDWITH-BIB-ID-NOT-IN-MAP",
    "HOLD-OLD-INSTANCE-ID-NOT-IN-MAP",
    "HOLD-INSTANCE-ID-NOT-MAPPED",
    "HOLD-MARC-INSTANCE-ID-NOT-MAPPED",
    "FEE-USER-NOT-IN-FOLIO",
}


def test_linked_record_codes():
    linked = {c.code for c in issue_codes.REGISTRY.values() if c.category == "linked-record"}
    assert linked == LINKED_RECORD_CODES


@pytest.mark.parametrize(
    "severity,label",
    [
        ("info", "DATA ISSUE"),
        ("warning", "DATA ISSUE"),
        ("error", "DATA ISSUE"),
        ("record_failed", "RECORD FAILED"),
    ],
)
def test_log_label_for_every_severity(severity, label):
    assert issue_codes.log_label(severity) == label


def test_log_line_matches_the_legacy_line(codes, caplog):
    caplog.set_level(26)
    Helper.log_data_issue("id1", "x empty or not set", "v")
    Helper.log_issue("TST-WARN", "id1", "v", fields_criteria="x")
    old, new = (r.getMessage() for r in caplog.records)
    assert old == new == "DATA ISSUE\tid1\tx empty or not set\tv"


def test_record_failed_code_logs_record_failed(codes, caplog):
    caplog.set_level(26)
    Helper.log_data_issue_failed("id1", "put error: z", "v")
    Helper.log_issue("TST-FAIL", "id1", "v", action="put", message="z")
    old, new = (r.getMessage() for r in caplog.records)
    assert old == new == "RECORD FAILED\tid1\tput error: z\tv"


def test_code_column_only_when_enabled(codes, caplog):
    caplog.set_level(26)
    Helper.log_issue("TST-INFO", "id1", "v")
    issue_codes.set_log_codes(True)
    Helper.log_issue("TST-INFO", "id1", "v")
    plain, coded = (r.getMessage() for r in caplog.records)
    assert plain == "DATA ISSUE\tid1\tsee data issues log\tv"
    assert coded == plain + "\tTST-INFO"


def test_unknown_code_raises(codes):
    with pytest.raises(ValueError, match="Unknown issue code"):
        Helper.log_issue("NOPE", "id1", "v")


def test_code_is_stored_with_the_issue(codes, tmp_path):
    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t")
    set_active_store(store)
    try:
        Helper.log_issue("TST-WARN", "a", "v", fields_criteria="x")
        Helper.log_issue("TST-WARN", "b", "v", fields_criteria="y")
        Helper.log_issue("TST-FAIL", "c", "v", action="put", message="z")
        Helper.log_data_issue("d", "old style", "v")
    finally:
        set_active_store(None)
    store.close()
    conn = sqlite3.connect(tmp_path / "r.sqlite")
    rows = conn.execute(
        "SELECT d.record_id, d.issue_type, d.message_key, c.code, c.severity, c.category"
        " FROM data_issue d LEFT JOIN issue_code c USING (code_id) ORDER BY d.id"
    ).fetchall()
    assert rows == [
        ("a", "DATA ISSUE", "%{fields_criteria} empty or not set", "TST-WARN", "warning", "mapping"),
        ("b", "DATA ISSUE", "%{fields_criteria} empty or not set", "TST-WARN", "warning", "mapping"),
        ("c", "RECORD FAILED", "%{action} error: %{message}", "TST-FAIL", "record_failed", "record"),
        ("d", "DATA ISSUE", "old style", None, None, None),
    ]
    assert conn.execute("SELECT count(*) FROM issue_code").fetchone()[0] == 2


def _groups(path):
    conn = sqlite3.connect(path)
    return conn, conn.execute(
        "SELECT g.group_id, c.code, g.message_key, g.identity_json, g.issue_count,"
        " g.record_count, g.samples_json, g.first_issue_id FROM issue_group g"
        " LEFT JOIN issue_code c USING (code_id) ORDER BY g.group_id"
    ).fetchall()


def _run_issues(path, calls):
    store = ReportStore(path)
    store.start_run("t")
    set_active_store(store)
    try:
        calls()
    finally:
        set_active_store(None)
    store.close()


def test_coded_issues_group_by_identity_params(codes, tmp_path):
    codes["TST-WARN"] = IssueCode(
        "TST-WARN", "warning", "mapping", codes["TST-WARN"].message_key, ("fields_criteria",)
    )

    def calls():
        Helper.log_issue("TST-WARN", "a", "v1", fields_criteria="x")
        Helper.log_issue("TST-WARN", "a", "v1", fields_criteria="x")
        Helper.log_issue("TST-WARN", "b", "v2", fields_criteria="x")
        Helper.log_issue("TST-WARN", "c", "v3", fields_criteria="y")

    _run_issues(tmp_path / "r.sqlite", calls)
    conn, groups = _groups(tmp_path / "r.sqlite")
    assert [(g[1], g[3], g[4], g[5], g[6], g[7]) for g in groups] == [
        ("TST-WARN", '{"fields_criteria": "x"}', 3, 2, '[["v1", 2], ["v2", 1]]', 1),
        ("TST-WARN", '{"fields_criteria": "y"}', 1, 1, '[["v3", 1]]', 4),
    ]
    assert [r[0] for r in conn.execute("SELECT group_id FROM data_issue ORDER BY id")] == [
        1,
        1,
        1,
        2,
    ]


def test_uncoded_issues_group_by_message_and_params(tmp_path):
    def calls():
        Helper.log_data_issue("a", "same", "v")
        Helper.log_data_issue("b", "same", "v")
        Helper.log_data_issue("c", "other", "v")
        Helper.log_data_issue_failed("d", "same", "v")

    _run_issues(tmp_path / "r.sqlite", calls)
    conn, groups = _groups(tmp_path / "r.sqlite")
    assert [(g[1], g[2], g[4], g[5]) for g in groups] == [
        (None, "same", 2, 2),
        (None, "other", 1, 1),
        (None, "same", 1, 1),
    ]
    assert conn.execute("SELECT count(*) FROM data_issue WHERE group_id IS NULL").fetchone()[0] == 0


def test_samples_are_limited_and_ordered(codes, tmp_path, monkeypatch):
    from folio_migration_tools import report_store

    monkeypatch.setattr(report_store, "SAMPLE_LIMIT", 2)

    def calls():
        for rec, value in enumerate(["b", "a", "c", "c", "a", "c"]):
            Helper.log_issue("TST-INFO", f"r{rec}", value)

    _run_issues(tmp_path / "r.sqlite", calls)
    _, groups = _groups(tmp_path / "r.sqlite")
    assert groups[0][6] == '[["c", 3], ["a", 2]]'


def test_same_code_and_identity_give_equal_keys_in_two_databases(codes, tmp_path):
    for name in ("one", "two"):
        _run_issues(
            tmp_path / f"{name}.sqlite",
            lambda: Helper.log_issue("TST-INFO", "a", "v"),
        )
    keys = [_groups(tmp_path / f"{n}.sqlite")[1][0][1:4:2] for n in ("one", "two")]
    assert keys[0] == keys[1]


def test_params_outside_the_identity_do_not_split_a_group(codes, tmp_path):
    codes["TST-ERR"] = IssueCode(
        "TST-ERR", "error", "mapping", codes["TST-ERR"].message_key, ("action",)
    )

    def calls():
        Helper.log_issue("TST-ERR", "a", "v", action="put", status=500)
        Helper.log_issue("TST-ERR", "b", "v", action="put", status=502)
        Helper.log_issue("TST-ERR", "c", "v", action="get", status=500)

    _run_issues(tmp_path / "r.sqlite", calls)
    _, groups = _groups(tmp_path / "r.sqlite")
    assert [(g[3], g[4]) for g in groups] == [('{"action": "put"}', 2), ('{"action": "get"}', 1)]


def _plan(conn, sql, params=()):
    return " ".join(r[-1] for r in conn.execute("EXPLAIN QUERY PLAN " + sql, params))


def test_viewer_queries_use_indexes(tmp_path):
    store = ReportStore(tmp_path / "idx.sqlite")
    run_id = store.start_run(task_name="t", task_type="T", started="2026-01-01T00:00:00")
    store.finalize("2026-01-01T00:01:00")
    store.close()
    conn = connect_readonly(tmp_path / "idx.sqlite")
    plans = {
        "by_code": _plan(
            conn,
            "SELECT DISTINCT record_pk FROM data_issue WHERE run_id=? AND code_id=?",
            (run_id, 1),
        ),
        "by_group": _plan(conn, "SELECT * FROM data_issue WHERE group_id=?", (1,)),
        "by_message": _plan(
            conn,
            "SELECT * FROM data_issue WHERE run_id=? AND issue_type=? AND message_key=?",
            (run_id, "x", "y"),
        ),
        "by_record_id": _plan(
            conn,
            "SELECT * FROM data_issue WHERE run_id=? AND record_id=?",
            (run_id, "r1"),
        ),
        "legacy_lookup": _plan(
            conn,
            "SELECT * FROM legacy_record WHERE run_id=? AND record_id=? AND record_id_kind=?",
            (run_id, "r1", "k"),
        ),
    }
    for name, plan in plans.items():
        assert "USING" in plan and "INDEX" in plan, (name, plan)
        assert "SCAN" not in plan.replace("SCAN data_issue USING", ""), (name, plan)
