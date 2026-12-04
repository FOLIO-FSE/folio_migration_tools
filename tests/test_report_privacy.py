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
from folio_migration_tools.task_configuration import ReportPrivacy


def run_setup(tmp_path, cls, capture=None, mask=()):
    class Task:
        report_capture_legacy_records_default = cls.report_capture_legacy_records_default

    task = Task()
    task.folder_structure = SimpleNamespace(migration_report_db_path=tmp_path / "m.sqlite")
    privacy = ReportPrivacy(capture_legacy_records=capture, mask_fields=list(mask))
    task.task_configuration = SimpleNamespace(
        name="t", report_privacy=privacy, log_issue_codes=False, model_dump=lambda mode: {}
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
