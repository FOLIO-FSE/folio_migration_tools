"""Privacy defaults per task, resolved settings in run.config, nested mask paths."""

import json
import logging
import sqlite3
from datetime import datetime
from types import SimpleNamespace

import pytest

from folio_migration_tools.migration_tasks.loans_migrator import LoansMigrator
from folio_migration_tools.migration_tasks.manual_fee_fines_transformer import (
    ManualFeeFinesTransformer,
)
from folio_migration_tools.migration_tasks.migration_task_base import MigrationTaskBase
from folio_migration_tools.migration_tasks.reserves_migrator import ReservesMigrator
from folio_migration_tools.migration_tasks.requests_migrator import RequestsMigrator
from folio_migration_tools.migration_tasks.user_transformer import UserTransformer
from folio_migration_tools.report_store import ReportStore, set_active_store
from folio_migration_tools.task_configuration import ReportDatabase


def run_setup(tmp_path, cls, capture=None, mask=()):
    class Task:
        report_capture_legacy_records_default = cls.report_capture_legacy_records_default

    task = Task()
    task.folder_structure = SimpleNamespace(migration_report_db_path=tmp_path / "m.sqlite")
    privacy = ReportDatabase(capture_legacy_records=capture, mask_fields=list(mask))
    task.task_configuration = SimpleNamespace(
        name="t", report_database=privacy, log_issue_codes=False, model_dump=lambda mode: {}
    )
    task.library_configuration = SimpleNamespace(iteration_identifier="i", tenant_id="t")
    task.ecs_tenant_id = ""
    task.start_datetime = datetime.now()
    try:
        MigrationTaskBase.setup_report_store(task)
        store = task.report_store
        store.set_current_record("id1", "f.tsv", 0, "tsv", lambda: json.dumps({"a": "b"}))
        store.add_issue("DATA ISSUE", "id1", "msg", "val")
        store.flush()
        payloads = [r[0] for r in store.conn.execute("SELECT payload FROM legacy_record")]
        store.close()
    finally:
        set_active_store(None)
    return payloads


@pytest.mark.parametrize(
    "cls",
    [UserTransformer, LoansMigrator, RequestsMigrator, ManualFeeFinesTransformer, ReservesMigrator],
)
def test_personal_data_tasks_store_no_records_by_default(tmp_path, cls):
    payloads = run_setup(tmp_path, cls)
    assert all(p is None for p in payloads)


def test_other_tasks_store_records_by_default(tmp_path):
    payloads = run_setup(tmp_path, MigrationTaskBase)
    assert any(p is not None for p in payloads)


def test_explicit_true_on_users_task_stores_and_warns(tmp_path, caplog):
    with caplog.at_level(logging.WARNING):
        payloads = run_setup(tmp_path, UserTransformer, capture=True, mask=["email"])
    assert any(p is not None for p in payloads)
    assert "personal-data task" in caplog.text and "email" in caplog.text


def test_explicit_false_on_default_task_stores_none(tmp_path):
    payloads = run_setup(tmp_path, MigrationTaskBase, capture=False)
    assert all(p is None for p in payloads)


def test_legacy_value_masked_with_capture_off(tmp_path):
    store = ReportStore(tmp_path / "r.db")
    store.start_run("t")
    store.configure_privacy(False, ["barcode"])
    store.set_current_record(
        "id1", "f.tsv", 0, "tsv", lambda: json.dumps({"barcode": "SECRET123"})
    )
    store.add_issue("DATA ISSUE", "id1", "bad barcode", "SECRET123")
    store.flush()
    values = [r[0] for r in store.conn.execute("SELECT legacy_value FROM data_issue")]
    assert values and "SECRET123" not in "".join(v or "" for v in values)


def _info_store(tmp_path, capture_info):
    store = ReportStore(tmp_path / "r.db")
    store.start_run("t")
    store.capture_info_issue_records = capture_info
    store.set_current_record("b1", "f.mrc", 0, "marc", lambda: b"raw bytes of b1")
    return store


def _payloads(store):
    store.flush()
    return store.conn.execute(
        "SELECT record_id, payload, payload_hash IS NOT NULL FROM legacy_record"
    ).fetchall()


def _code(name):
    from folio_migration_tools import issue_codes

    return issue_codes.get_code(name)


def test_info_only_record_has_no_payload_when_info_capture_is_off(tmp_path):
    store = _info_store(tmp_path, capture_info=False)
    store.add_issue("DATA ISSUE", "b1", "m", "v", issue_code=_code("MARC-RELATOR-4-MAPPING-FAILED"))
    assert _payloads(store) == [("b1", None, 0)]
    # The issue still links to the record
    assert store.conn.execute("SELECT record_pk FROM data_issue").fetchone() == (1,)
    store.close()


def test_later_non_info_issue_stores_the_payload_of_an_info_record(tmp_path):
    store = _info_store(tmp_path, capture_info=False)
    store.add_issue("DATA ISSUE", "b1", "m", "v", issue_code=_code("MARC-RELATOR-4-MAPPING-FAILED"))
    store.add_issue("DATA ISSUE", "b1", "m", "v", issue_code=_code("MARC-8-DECODING-WARNING"))
    store.add_issue("DATA ISSUE", "b1", "m", "v", issue_code=_code("MARC-RELATOR-4-MAPPING-FAILED"))
    assert _payloads(store) == [("b1", b"raw bytes of b1", 1)]
    assert store.conn.execute("SELECT count(DISTINCT record_pk) FROM data_issue").fetchone() == (
        1,
    )
    store.close()


def test_repaired_record_is_captured_when_info_capture_is_off(tmp_path):
    # A re-decoded record may have had its text changed, so it is a warning, not info
    store = _info_store(tmp_path, capture_info=False)
    store.add_issue("DATA ISSUE", "b1", "m", "v", issue_code=_code("MARC-PARSE-REPAIRED"))
    assert _payloads(store) == [("b1", b"raw bytes of b1", 1)]
    store.close()


def test_uncoded_issue_stores_the_payload_when_info_capture_is_off(tmp_path):
    store = _info_store(tmp_path, capture_info=False)
    store.add_issue("DATA ISSUE", "b1", "m", "v")
    assert _payloads(store) == [("b1", b"raw bytes of b1", 1)]
    store.close()


def test_info_issue_stores_the_payload_by_default(tmp_path):
    store = ReportStore(tmp_path / "r.db")
    store.start_run("t")
    assert store.capture_info_issue_records is True
    store.set_current_record("b1", "f.mrc", 0, "marc", lambda: b"raw bytes of b1")
    store.add_issue("DATA ISSUE", "b1", "m", "v", issue_code=_code("MARC-RELATOR-4-MAPPING-FAILED"))
    assert _payloads(store) == [("b1", b"raw bytes of b1", 1)]
    store.close()


def test_second_capture_of_a_position_fills_in_the_missing_payload(tmp_path):
    store = _info_store(tmp_path, capture_info=False)
    store.add_issue("DATA ISSUE", "b1", "m", "v", issue_code=_code("MARC-RELATOR-4-MAPPING-FAILED"))
    store.set_current_record("b1", "f.mrc", 0, "marc", lambda: b"raw bytes of b1")
    store.add_issue("DATA ISSUE", "b1", "m", "v")
    assert _payloads(store) == [("b1", b"raw bytes of b1", 1)]
    store.close()


def test_setup_applies_capture_info_issue_records(tmp_path):
    class Task:
        report_capture_legacy_records_default = True

    task = Task()
    task.folder_structure = SimpleNamespace(migration_report_db_path=tmp_path / "m.sqlite")
    task.task_configuration = SimpleNamespace(
        name="t",
        report_database=ReportDatabase(capture_info_issue_records=False, search_index=True),
        log_issue_codes=False,
        model_dump=lambda mode: {},
    )
    task.library_configuration = SimpleNamespace(iteration_identifier="i", tenant_id="t")
    task.ecs_tenant_id = ""
    task.start_datetime = datetime.now()
    try:
        MigrationTaskBase.setup_report_store(task)
        assert task.report_store.capture_info_issue_records is False
        assert task.report_store.build_search_index is True
        task.report_store.close()
    finally:
        set_active_store(None)


def test_report_database_reads_camel_case_keys():
    from folio_migration_tools.task_configuration import AbstractTaskConfiguration

    config = AbstractTaskConfiguration(
        name="t",
        migrationTaskType="BibsTransformer",
        reportDatabase={"captureInfoIssueRecords": False, "maskFields": ["100"]},
    )
    assert config.report_database.capture_info_issue_records is False
    assert config.report_database.mask_fields == ["100"]
    assert AbstractTaskConfiguration(
        name="t", migrationTaskType="x"
    ).report_database.capture_info_issue_records


@pytest.mark.parametrize("key", ["reportPrivacy", "report_privacy"])
def test_old_report_privacy_key_is_refused(key):
    from pydantic import ValidationError

    from folio_migration_tools.task_configuration import AbstractTaskConfiguration

    with pytest.raises(ValidationError, match="renamed to reportDatabase"):
        AbstractTaskConfiguration(
            name="t", migrationTaskType="x", **{key: {"maskFields": ["email"]}}
        )
