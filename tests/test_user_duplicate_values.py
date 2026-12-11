"""Duplicate barcode, externalSystemId, username and custom field values of users."""

import sqlite3
from datetime import datetime, timezone
from unittest.mock import Mock

import pytest
from folio_uuid.folio_namespaces import FOLIONamespaces

from folio_migration_tools.custom_exceptions import (
    TransformationProcessError,
    TransformationRecordFailedError,
)
from folio_migration_tools.mapping_file_transformation.user_mapper import UserMapper
from folio_migration_tools.migration_tasks.user_transformer import UserTransformer
from folio_migration_tools.report_renderer import render_issues_tsv
from folio_migration_tools.report_store import (
    ReportStore,
    capture_row,
    set_active_store,
    without_current_record,
)

from .test_infrastructure import mocked_classes

BARCODE = "USER-BARCODE-DUPLICATE"


@pytest.fixture(scope="session")
def mocked_folio_client(pytestconfig):
    return mocked_classes.mocked_folio_client()


def _map_row(field, legacy_field):
    return {"folio_field": field, "legacy_field": legacy_field, "value": "", "description": ""}


def make_mapper(client, action=None, ref_ids=None, remove_username=False, custom=("studentId",)):
    user_map = {
        "data": [
            _map_row("legacyIdentifier", "id"),
            _map_row("username", "user_name"),
            _map_row("externalSystemId", "ext_id"),
            _map_row("barcode", "barcode"),
            {**_map_row("personal.lastName", ""), "value": "Last name"},
            *[_map_row(f"customFields.{ref}", ref) for ref in custom],
        ]
    }
    task_config = Mock(spec=UserTransformer.TaskConfiguration)
    task_config.remove_id_and_request_preferences = False
    task_config.remove_request_preferences = False
    task_config.remove_username = remove_username
    if action is not None:
        task_config.duplicate_value_action = action
    if ref_ids is not None:
        task_config.duplicate_check_custom_field_ref_ids = ref_ids
    library_config = mocked_classes.get_mocked_library_config()
    library_config.multi_field_delimiter = "<delimiter>"
    return UserMapper(client, task_config, library_config, user_map, None, None)


def user(n, **values):
    row = {
        "id": f"u{n}",
        "user_name": f"user{n}",
        "ext_id": f"ext{n}",
        "barcode": f"bc{n}",
        "studentId": f"s{n}",
    }
    row.update(values)
    return row


def transform(mapper, row, number):
    """Do what UserTransformer.do_work does for one row."""
    capture_row(number - 1, "users.tsv", row, labels=[str(number)])
    folio_user, index_or_id = mapper.do_map(row, str(number), FOLIONamespaces.users)
    return mapper.perform_additional_mapping(row, folio_user, index_or_id)


@pytest.fixture
def store(tmp_path):
    store = ReportStore(tmp_path / "users.sqlite")
    store.start_run("transform_users", started=datetime.now(timezone.utc).isoformat())
    set_active_store(store)
    yield store
    set_active_store(None)


def finish(store):
    store.finalize(datetime.now(timezone.utc).isoformat())
    set_active_store(None)
    return store.db_path


def flagged(db, code):
    """The record ids of the issues with a code, in log order."""
    return [
        line.split("\t")[1] for line in render_issues_tsv(db, "en", [code]).splitlines()
    ]


def test_warn_is_the_default_and_keeps_every_value(mocked_folio_client, store):
    mapper = make_mapper(mocked_folio_client)
    assert mapper.duplicate_action == "warn"
    first = transform(mapper, user(1, barcode="ABC"), 1)
    second = transform(mapper, user(2, barcode=" abc "), 2)
    assert first["barcode"] == "ABC"
    assert second["barcode"] == " abc "


def test_first_and_later_records_are_both_flagged_once_each(mocked_folio_client, store):
    mapper = make_mapper(mocked_folio_client)
    transform(mapper, user(1, barcode="ABC"), 1)
    transform(mapper, user(2, barcode="abc"), 2)
    transform(mapper, user(3, barcode="Abc "), 3)
    transform(mapper, user(4), 4)
    db = finish(store)
    # u2 and u3 when they repeat, and u1 the first time its value repeats
    assert flagged(db, BARCODE) == ["u2", "u1", "u3"]


def test_each_issue_names_the_other_record(mocked_folio_client, store):
    mapper = make_mapper(mocked_folio_client)
    transform(mapper, user(1, barcode="ABC"), 1)
    transform(mapper, user(2, barcode="abc"), 2)
    db = finish(store)
    lines = [line.split("\t") for line in render_issues_tsv(db, "en", [BARCODE]).splitlines()]
    assert lines[0][1:] == ["u2", "Duplicate barcode value, also used by record u1", "abc"]
    assert lines[1][1:] == ["u1", "Duplicate barcode value, also used by record u2", "ABC"]


def test_first_record_issue_is_not_attached_to_the_current_row(mocked_folio_client, store):
    # Row positions are synthetic ids of the current row: the first row's id "1" would match
    # the current row's zero-based index, and its issue would be taken for the current row's
    mapper = make_mapper(mocked_folio_client)
    transform(mapper, user(1, id="1", barcode="ABC"), 1)
    transform(mapper, user(2, id="2", barcode="abc"), 2)
    db = finish(store)
    conn = sqlite3.connect(db)
    rows = dict(
        conn.execute(
            "SELECT record_id, record_pk FROM data_issue WHERE record_id IN ('1', '2')"
        ).fetchall()
    )
    conn.close()
    assert rows["2"] is not None
    assert rows["1"] is None


def test_each_field_has_its_own_code(mocked_folio_client, store):
    mapper = make_mapper(mocked_folio_client, ref_ids=["studentId"])
    transform(mapper, user(1), 1)
    transform(
        mapper,
        user(2, ext_id="EXT1", user_name="USER1", studentId="S1"),
        2,
    )
    db = finish(store)
    assert flagged(db, "USER-EXTERNAL-SYSTEM-ID-DUPLICATE") == ["u2", "u1"]
    assert flagged(db, "USER-USERNAME-DUPLICATE") == ["u2", "u1"]
    assert flagged(db, "USER-CUSTOM-FIELD-DUPLICATE") == ["u2", "u1"]
    assert flagged(db, BARCODE) == []


def test_empty_values_are_not_duplicates(mocked_folio_client, store):
    mapper = make_mapper(mocked_folio_client, ref_ids=["studentId"])
    transform(mapper, user(1, barcode="", studentId=" "), 1)
    transform(mapper, user(2, barcode="", studentId=" "), 2)
    db = finish(store)
    assert flagged(db, BARCODE) == []
    assert flagged(db, "USER-CUSTOM-FIELD-DUPLICATE") == []


def test_custom_fields_are_only_checked_when_configured(mocked_folio_client, store):
    mapper = make_mapper(mocked_folio_client)
    transform(mapper, user(1, studentId="S"), 1)
    transform(mapper, user(2, studentId="S"), 2)
    assert flagged(finish(store), "USER-CUSTOM-FIELD-DUPLICATE") == []


def test_unmapped_custom_field_ref_id_stops_the_task(mocked_folio_client):
    with pytest.raises(SystemExit):
        make_mapper(mocked_folio_client, ref_ids=["studentId", "typo"])


def test_unmapped_custom_field_ref_id_message(mocked_folio_client):
    mapper = make_mapper(mocked_folio_client)
    mapper.record_map = {"data": []}
    with pytest.raises(TransformationProcessError) as error:
        mapper.setup_duplicate_checks(Mock(duplicate_check_custom_field_ref_ids=["typo"]))
    assert error.value.data_value == "typo"


def test_username_is_not_checked_when_removed(mocked_folio_client, store):
    mapper = make_mapper(mocked_folio_client, remove_username=True)
    transform(mapper, user(1, user_name="same"), 1)
    transform(mapper, user(2, user_name="same"), 2)
    assert flagged(finish(store), "USER-USERNAME-DUPLICATE") == []


def test_fail_raises_for_the_later_record_and_flags_both(mocked_folio_client, store):
    mapper = make_mapper(mocked_folio_client, action="fail")
    transform(mapper, user(1, barcode="ABC"), 1)
    with pytest.raises(TransformationRecordFailedError) as error:
        transform(mapper, user(2, barcode="abc"), 2)
    assert "also used by record u1" in error.value.message
    assert flagged(finish(store), BARCODE) == ["u2", "u1"]


def test_failed_record_does_not_claim_its_other_values(mocked_folio_client, store):
    mapper = make_mapper(mocked_folio_client, action="fail")
    transform(mapper, user(1, barcode="ABC"), 1)
    with pytest.raises(TransformationRecordFailedError):
        transform(mapper, user(2, barcode="abc", ext_id="shared"), 2)
    transform(mapper, user(3, ext_id="shared"), 3)
    assert flagged(finish(store), "USER-EXTERNAL-SYSTEM-ID-DUPLICATE") == []


def test_blank_removes_the_repeated_values_only(mocked_folio_client, store):
    mapper = make_mapper(mocked_folio_client, action="blank", ref_ids=["studentId"])
    first = transform(mapper, user(1, barcode="ABC", studentId="S"), 1)
    second = transform(mapper, user(2, barcode="abc", studentId="S"), 2)
    assert first["barcode"] == "ABC"
    assert first["customFields"]["studentId"] == "S"
    assert "barcode" not in second
    assert "customFields" not in second
    assert second["username"] == "user2"
    assert flagged(finish(store), BARCODE) == ["u2", "u1"]


def test_without_current_record_restores_the_record(store):
    capture_row(0, "users.tsv", {"id": "a"}, labels=["a"])
    assert store.has_current_record()
    with without_current_record():
        assert not store.has_current_record()
    assert store.has_current_record()


def test_without_current_record_without_a_store():
    with without_current_record():
        pass
