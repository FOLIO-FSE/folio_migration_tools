"""Unsuccessfully migrated requests counts each failed request once, whatever its issues.

The migration report must count the same whether there is a report database, none (it could
not be created), or one that was disabled during the run after its writes kept failing.
"""

from unittest.mock import AsyncMock, Mock

import pytest

from folio_migration_tools.helper import Helper
from folio_migration_tools.i18n_cache import i18n_t
from folio_migration_tools.migration_report import MigrationReport
from folio_migration_tools.migration_tasks.requests_migrator import RequestsMigrator
from folio_migration_tools.report_store import ReportStore, set_active_store

MEASURE = "Unsuccessfully migrated requests"


class _Request:
    def __init__(self, row, item_barcode="I1", patron_barcode="P1"):
        self.row = row
        self.item_barcode = item_barcode
        self.patron_barcode = patron_barcode
        self.source_file = "requests.tsv"
        self.request_date = row

    def to_source_dict(self):
        return {"item_barcode": self.item_barcode, "patron_barcode": self.patron_barcode}

    def to_dict(self):
        return self.to_source_dict()

    def serialize(self):
        return self.to_source_dict()


@pytest.fixture(params=["database", "no database", "disabled database"])
def store(request, tmp_path, report_language):
    """The report store of the run, or None when the run has no working database."""
    if request.param == "no database":
        set_active_store(None)
        yield None
        return
    store = ReportStore(tmp_path / "r.db")
    store.start_run("requests", started="2026-01-01T00:00:00+00:00")
    set_active_store(store)
    if request.param == "disabled database":
        store.disabled = True
    yield store if request.param == "database" else None
    set_active_store(None)
    store.close()


def _migrator(requests):
    m = Mock(spec=RequestsMigrator)
    m.migration_report = MigrationReport()
    m.migration_report.set_failed_counter("GeneralStatistics", i18n_t(MEASURE))
    m.semi_valid_legacy_requests = requests
    m.failed_requests = set()
    return m


def _failed(m):
    return m.migration_report.report.get("GeneralStatistics", {}).get(i18n_t(MEASURE), 0)


def _issue_counts(store):
    if store is None:
        return None
    store.flush()
    return dict(
        store.conn.execute(
            "SELECT c.code, count(*) FROM data_issue d JOIN issue_code c USING (code_id)"
            " GROUP BY c.code"
        ).fetchall()
    )


@pytest.mark.asyncio
async def test_barcode_failures_count_each_discarded_request_once(store):
    # Three requests use the same missing item; the third also has an unknown patron
    requests = [_Request(1), _Request(2), _Request(3, patron_barcode="P9")]
    m = _migrator(requests)
    m.folio_client = Mock()
    m.folio_client.folio_post.return_value = {"items": []}
    m.valid_patron_map = {"P1": "P1"}
    m.pre_validate_item_barcodes = lambda: RequestsMigrator.pre_validate_item_barcodes(m)
    m.pre_validate_patron_barcodes_async = AsyncMock()

    kept = [r async for r in RequestsMigrator.check_barcodes(m)]

    assert kept == []
    assert _failed(m) == 3
    assert m.failed_requests == set(requests)
    # One issue for the barcode, linked to all three requests, and one per request
    assert _issue_counts(store) in (
        None,
        {"CIRC-ITEM-NOT-FOUND": 1, "REQ-NO-ITEM-BARCODE": 3, "REQ-NO-PATRON-BARCODE": 1},
    )


def _do_work_migrator(requests, create):
    m = _migrator(requests)
    m.valid_legacy_requests = requests
    m.task_configuration = Mock(starting_row=1)
    m._pre_validate_barcodes = AsyncMock()
    m.prepare_legacy_request = lambda request: (True, request)
    m._create_request_with_inactive_user_retry = create
    m.t0 = 0
    return m


@pytest.mark.asyncio
async def test_failed_creation_is_counted_once_with_or_without_an_issue(store):
    def create(request):
        if request.row == 1:
            # The usual case: the failure logs its own record_failed issue
            Helper.log_issue("REQ-CREATE-ERROR", request.item_barcode, "{}", message="oops")
        return False

    requests = [_Request(1), _Request(2)]
    m = _do_work_migrator(requests, create)

    await RequestsMigrator.do_work(m)

    assert _failed(m) == 2
    assert m.failed_requests == set(requests)


@pytest.mark.asyncio
async def test_successful_requests_are_not_counted(store):
    m = _do_work_migrator([_Request(1)], lambda request: True)

    await RequestsMigrator.do_work(m)

    assert _failed(m) == 0
    assert m.failed_requests == set()


def _retry_migrator(create):
    m = _migrator([])
    m.get_user_by_barcode = Mock(return_value={"id": "u1", "expirationDate": "2020-01-01"})
    m.activate_user = Mock()
    m.deactivate_user = Mock(side_effect=RuntimeError("PUT failed"))
    m.circulation_helper = Mock()
    m.circulation_helper.create_request = create
    m.folio_client = Mock()
    m._deactivate_after_request = lambda *args: RequestsMigrator._deactivate_after_request(
        m, *args
    )
    return m


def test_created_request_is_not_failed_when_the_user_cannot_be_deactivated(store):
    m = _retry_migrator(Mock(return_value=True))

    assert RequestsMigrator._retry_request_for_inactive_user(m, _Request(1)) is True

    assert _issue_counts(store) in (None, {"REQ-USER-NOT-DEACTIVATED": 1})
    assert _failed(m) == 0


def test_retry_logs_why_when_the_user_is_gone(store):
    m = _retry_migrator(Mock(return_value=True))
    m.get_user_by_barcode = Mock(return_value=None)

    assert RequestsMigrator._retry_request_for_inactive_user(m, _Request(1)) is False

    assert _issue_counts(store) in (None, {"REQ-PATRON-NOT-FOUND": 1})


def test_report_created_before_the_store_is_counted_and_written(tmp_path, report_language):
    """The circulation tasks create their report before the task base sets up the store."""
    import sqlite3
    from datetime import datetime
    from types import SimpleNamespace

    from folio_migration_tools.migration_tasks.migration_task_base import MigrationTaskBase
    from folio_migration_tools.report_store import capture_row
    from folio_migration_tools.task_configuration import ReportDatabase

    task = SimpleNamespace(
        folder_structure=SimpleNamespace(migration_report_db_path=tmp_path / "m.sqlite"),
        task_configuration=SimpleNamespace(
            name="requests",
            report_database=ReportDatabase(),
            log_issue_codes=False,
            model_dump=lambda mode: {},
        ),
        library_configuration=SimpleNamespace(iteration_identifier="i", tenant_id="t"),
        ecs_tenant_id="",
        start_datetime=datetime.now(),
        report_capture_legacy_records_default=False,
    )
    task.migration_report = MigrationReport()
    task.migration_report.set_failed_counter("GeneralStatistics", i18n_t(MEASURE))
    try:
        MigrationTaskBase.setup_report_store(task)
        capture_row(1, "requests.tsv", {"item_barcode": "I1"})
        Helper.log_issue("REQ-CREATE-ERROR", "I1", "{}", message="oops")
        task.report_store.finalize("2026-01-01")
    finally:
        set_active_store(None)
    assert _failed(task) == 1
    stat = (
        sqlite3.connect(tmp_path / "m.sqlite")
        # Stored by translation key, whatever the report language
        .execute("SELECT count FROM report_stat WHERE measure_key = ?", (MEASURE,))
        .fetchone()
    )
    assert stat == (1,)
