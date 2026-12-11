"""record_outcome: what happened to each record, buffered and written with the issues."""

import sqlite3

import pytest

from folio_migration_tools.report_store import ReportStore, record_outcome, set_active_store


@pytest.fixture
def store(tmp_path):
    store = ReportStore(tmp_path / "r.db")
    store.start_run("test", started="2026-01-01T00:00:00+00:00")
    set_active_store(store)
    yield store
    set_active_store(None)


def rows(store):
    store.flush()
    return store.conn.execute(
        "SELECT source_file, source_index, legacy_id, outcome, folio_id, hrid"
        " FROM record_outcome ORDER BY source_index"
    ).fetchall()


def test_outcomes_are_buffered_and_flushed(store):
    store.set_current_record("b1", "f.mrc", 0, "marc", synthetic_ids=["0"])
    store.record_outcome("created", "uuid1", "in1")
    store.set_current_record("b2", "f.mrc", 1, "marc")
    store.record_outcome("failed")
    store.set_current_record("b3", "f.mrc", 2, "marc")
    record_outcome("merged")
    assert store.conn.execute("SELECT count(*) FROM record_outcome").fetchone()[0] == 0
    assert rows(store) == [
        ("f.mrc", 0, "b1", "created", "uuid1", "in1"),
        ("f.mrc", 1, "b2", "failed", None, None),
        ("f.mrc", 2, "b3", "merged", None, None),
    ]


def test_second_outcome_replaces_first_and_keeps_ids(store):
    store.set_current_record("b1", "f.mrc", 0, "marc")
    store.record_outcome("created", "uuid1", "in1")
    store.flush()
    store.record_outcome("failed")
    assert rows(store) == [("f.mrc", 0, "b1", "failed", "uuid1", "in1")]


def test_unknown_outcome_and_no_current_record(store):
    store.record_outcome("created")  # no current record: nothing happens
    store.set_current_record("b1", "f.mrc", 0, "marc")
    with pytest.raises(ValueError):
        store.record_outcome("lost")
    assert rows(store) == []


def test_outcome_check_constraint(store):
    with pytest.raises(sqlite3.IntegrityError):
        store.conn.execute(
            "INSERT INTO record_outcome (run_id, source_file, source_index, outcome)"
            " VALUES (?, 'f', 0, 'bogus')",
            (store.run_id,),
        )


def test_reconciliation_counts_per_file_and_lists_silent_failures(store, tmp_path, report_language):
    from folio_migration_tools.report_renderer import connect_readonly, reconciliation

    for i, outcome in enumerate(["created", "created", "failed", "merged"]):
        store.set_current_record(f"b{i}", "f.mrc", i, "marc")
        store.record_outcome(outcome)
    store.flush()
    conn = connect_readonly(tmp_path / "r.db")
    try:
        run_id = conn.execute("SELECT max(run_id) FROM run").fetchone()[0]
        data = reconciliation(conn, run_id)
    finally:
        conn.close()
    assert data["files"] == [("f.mrc", 4, 2, 1, 1)]
    assert data["failed_without_issue"] == [("f.mrc", 2, "b2")]


def _marc_processor():
    from io import BytesIO
    from unittest.mock import Mock

    from folio_uuid.folio_namespaces import FOLIONamespaces

    from folio_migration_tools.marc_rules_transformation.marc_file_processor import (
        MarcFileProcessor,
    )
    from folio_migration_tools.marc_rules_transformation.rules_mapper_holdings import (
        RulesMapperHoldings,
    )
    from folio_migration_tools.migration_report import MigrationReport

    proc = Mock(spec=MarcFileProcessor)
    proc.legacy_ids = set()
    proc.records_count = 0
    proc.failed_records_count = 0
    mapper = Mock(spec=RulesMapperHoldings)
    mapper.id_map = {}
    mapper.get_id_map_tuple.side_effect = lambda lid, rec, ot: (lid, rec["id"])
    mapper.migration_report = MigrationReport()
    mapper.library_configuration = Mock()
    mapper.library_configuration.failed_percentage_threshold = 100
    mapper.library_configuration.failed_records_threshold = 1000
    mapper.create_source_records = False
    proc.mapper = mapper
    proc.object_type = FOLIONamespaces.holdings
    proc.created_objects_file = Mock()
    proc.failed_records_transformation_file = BytesIO()
    proc.add_legacy_ids_to_map = lambda rec, ids: MarcFileProcessor.add_legacy_ids_to_map(
        proc, rec, ids
    )
    proc.get_valid_folio_record_ids = MarcFileProcessor.get_valid_folio_record_ids
    proc.exit_on_too_many_exceptions = lambda: None
    return proc, mapper, MarcFileProcessor


def test_marc_records_each_get_one_outcome(store, tmp_path, report_language):
    from pymarc import Field, Record

    from folio_migration_tools.library_configuration import FileDefinition
    from folio_migration_tools.report_renderer import connect_readonly, reconciliation

    proc, mapper, cls = _marc_processor()
    file_def = FileDefinition(file_name="test.mrc")

    def record(legacy_id):
        rec = Record()
        rec.add_field(Field(tag="001", data=legacy_id))
        return rec

    # created, created, failed (duplicate legacy id), created
    mapper.get_legacy_ids.side_effect = [["l1"], ["l2"], ["l1"], ["l4"]]
    mapper.parse_record.side_effect = [
        [{"id": "u1", "hrid": "h1", "formerIds": ["l1"]}],
        [{"id": "u2", "hrid": "h2", "formerIds": ["l2"]}],
        [{"id": "u3", "formerIds": ["l1"]}],
        [{"id": "u4", "hrid": "h4", "formerIds": ["l4"]}],
    ]
    for i in range(4):
        try:
            cls.process_record(proc, i, record(f"l{i}"), file_def)
        except Exception:  # the duplicate fails the record
            pass
        store.clear_current_record()
    store.flush()
    conn = connect_readonly(tmp_path / "r.db")
    try:
        run_id = conn.execute("SELECT max(run_id) FROM run").fetchone()[0]
        data = reconciliation(conn, run_id)
        created = conn.execute(
            "SELECT legacy_id, folio_id, hrid FROM record_outcome WHERE outcome = 'created'"
            " ORDER BY source_index"
        ).fetchall()
    finally:
        conn.close()
    assert data["files"] == [("test.mrc", 4, 3, 1, 0)]
    assert [tuple(r) for r in created] == [("l1", "u1", "h1"), ("l2", "u2", "h2"), ("l4", "u4", "h4")]


def test_holdings_merging_counts_created_and_merged(store, tmp_path, report_language):
    from folio_migration_tools.report_renderer import connect_readonly, reconciliation
    from tests.test_holdings_csv_transformer import holdings_row, mocked_transformer

    transformer = mocked_transformer()
    for i, legacy in enumerate(["h1", "h2", "h3"]):
        store.set_current_record(legacy, "h.tsv", i, "tsv")
        transformer.merge_holding_in(holdings_row(legacy, ["inst1"]) | {"instanceId": "inst1"}, ["inst1"], legacy)
    store.flush()
    conn = connect_readonly(tmp_path / "r.db")
    try:
        run_id = conn.execute("SELECT max(run_id) FROM run").fetchone()[0]
        data = reconciliation(conn, run_id)
    finally:
        conn.close()
    # Three rows for the same instance and location become one holding
    assert data["files"] == [("h.tsv", 3, 1, 0, 2)]
