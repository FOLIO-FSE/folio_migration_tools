"""Tests for the SQLite report store and TranslatedStr."""

import json
import sqlite3

import pytest

from folio_migration_tools.i18n_cache import TranslatedStr, i18n_t
from folio_migration_tools.report_store import ReportStore, normalize_record_ref


def test_translated_str_keeps_key_and_params():
    s = i18n_t("Some key that is missing %{x}", x="1")
    assert isinstance(s, TranslatedStr)
    assert s.key == "Some key that is missing %{x}"
    assert s.params == {"x": "1"}


@pytest.mark.parametrize(
    "value,ids,kind",
    [
        (["b123"], ["b123"], "legacy_id"),
        (["a", "b"], ["a", "b"], "legacy_id"),
        ("['b123']", ["b123"], "legacy_id"),
        ("['a', 'b']", ["a", "b"], "legacy_id"),
        (12, ["12"], "row_number"),
        ([3, 8], ["3", "8"], "row_number"),
        ([3, "C1"], ["3", "C1"], "legacy_id"),
        ("", [], "none"),
        (None, [], "none"),
        ([], [], "none"),
        ("[not a list", ["[not a list"], "legacy_id"),
        ("12345", ["12345"], "legacy_id"),
    ],
)
def test_normalize_record_ref(value, ids, kind):
    ref = normalize_record_ref(value)
    assert ref.ids == ids
    assert ref.kind == kind


def test_store_replaces_existing_db(tmp_path):
    path = tmp_path / "m.sqlite"
    store = ReportStore(path)
    store.start_run("t")
    store.add_issue("DATA ISSUE", "x", "m", "v")
    store.close()
    store = ReportStore(path)
    store.start_run("t")
    store.close()
    conn = sqlite3.connect(path)
    assert conn.execute("SELECT count(*) FROM data_issue").fetchone()[0] == 0


def test_issues_and_stats_round_trip(tmp_path):
    store = ReportStore(tmp_path / "m.sqlite")
    store.start_run("task")
    msg = i18n_t("Dup %{n}", n="1")
    store.add_issue("DATA ISSUE", ["b1"], msg, "val")
    store.add_issue("RECORD FAILED", 7, "plain", None)
    store.write_report_stats({"Sec": {"blurb_id": "Sec", msg: 3, "lit": 2}})
    store.finish_run("now")
    store.close()
    conn = sqlite3.connect(tmp_path / "m.sqlite")
    rows = conn.execute(
        "SELECT record_id, record_id_kind, message_key, translated FROM data_issue ORDER BY id"
    ).fetchall()
    assert rows == [("b1", "legacy_id", "Dup %{n}", 1), ("7", "row_number", "plain", 0)]
    stats = {
        r[0]: (r[1], r[2])
        for r in conn.execute("SELECT measure_key, translated, count FROM report_stat")
    }
    assert stats == {"Dup %{n}": (1, 3), "lit": (0, 2)}


def test_active_store_collects_reports_and_issues(tmp_path):
    from folio_migration_tools.helper import Helper
    from folio_migration_tools.migration_report import MigrationReport
    from folio_migration_tools.report_store import get_active_store, set_active_store

    store = ReportStore(tmp_path / "m.sqlite")
    store.start_run("task")
    set_active_store(store)
    try:
        report = MigrationReport()
        report.add_general_statistics(i18n_t("Number of records processed"))
        report.add_general_statistics(i18n_t("Number of records processed"))
        Helper.log_data_issue(["b1"], i18n_t("Some issue"), "val")
        Helper.log_data_issue_failed("", "plain failure", "x")
        store.finalize("done")
    finally:
        set_active_store(None)
    assert get_active_store() is None
    conn = sqlite3.connect(tmp_path / "m.sqlite")
    assert conn.execute("SELECT section_id, measure_key, count FROM report_stat").fetchall() == [
        ("GeneralStatistics", "Number of records processed", 2)
    ]
    assert conn.execute(
        "SELECT issue_type, record_id, record_id_kind FROM data_issue ORDER BY id"
    ).fetchall() == [("DATA ISSUE", "b1", "legacy_id"), ("RECORD FAILED", "", "none")]
    assert conn.execute("SELECT finished FROM run").fetchone()[0] == "done"


def test_helper_without_active_store_does_not_fail():
    from folio_migration_tools.helper import Helper

    Helper.log_data_issue("x", "m", "v")


def test_store_requires_existing_folder(tmp_path):
    with pytest.raises(FileNotFoundError):
        ReportStore(tmp_path / "missing" / "m.sqlite")


def test_composed_text_round_trip(tmp_path):
    store = ReportStore(tmp_path / "m.sqlite")
    store.start_run("t")
    composed = i18n_t("Unmapped code") + ": 'x'"
    store.write_report_stats({"S": {composed: 3, "plain": 1}})
    store.add_issue("WARNING", "id1", composed, "v")
    store.finish_run("now")
    stat = store.conn.execute(
        "SELECT translated, params_json, count FROM report_stat WHERE measure_key = ?",
        ("Unmapped code",),
    ).fetchone()
    assert stat[0] == 2 and stat[2] == 3
    parts = json.loads(stat[1])["parts"]
    assert parts[0]["key"] == "Unmapped code" and parts[1] == {"text": ": 'x'"}
    issue = store.conn.execute("SELECT translated, params_json FROM data_issue").fetchone()
    assert issue[0] == 2 and json.loads(issue[1])["parts"] == parts
    store.close()


def test_current_record_captured_lazily_once(tmp_path):
    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t")
    calls = []
    store.set_current_record(["b2", "a1"], "f.mrc", 3, "marc", lambda: calls.append(1) or b"raw")
    assert store.conn.execute("SELECT count(*) FROM legacy_record").fetchone()[0] == 0
    store.add_issue("warning", ["b2", "a1"], "one", "v")
    store.add_issue("warning", "a1", "two", "v")
    store.add_issue("warning", "other", "three", "v")
    store.flush()
    assert calls == [1]
    rec = store.conn.execute("SELECT record_id, payload FROM legacy_record").fetchone()
    assert rec == ("b2", b"raw")
    assert store.conn.execute("SELECT count(*) FROM record_legacy_id").fetchone()[0] == 0
    store.record_outcome("failed")
    store.flush()
    assert store.conn.execute("SELECT count(*) FROM record_legacy_id").fetchone()[0] == 2
    pks = [r[0] for r in store.conn.execute("SELECT record_pk FROM data_issue ORDER BY id")]
    assert pks[0] == pks[1] and pks[2] is None
    store.close()


def test_marc_processor_sets_current_record(tmp_path):
    from unittest.mock import Mock

    from pymarc import Field, Record, Subfield

    from folio_migration_tools.marc_rules_transformation.marc_file_processor import (
        MarcFileProcessor,
    )
    from folio_migration_tools.report_store import set_active_store

    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t")
    set_active_store(store)
    try:
        record = Record()
        record.add_field(Field(tag="001", data="x1"))
        record.add_field(Field(tag="245", indicators=[" ", " "], subfields=[Subfield("a", "t")]))
        proc = MarcFileProcessor.__new__(MarcFileProcessor)
        proc.records_count = 0
        proc.mapper = Mock()
        proc.mapper.get_legacy_ids.return_value = ["x1"]
        proc.mapper.parse_record.return_value = []
        proc.legacy_ids = set()
        proc.failed_records_count = 0
        proc.exit_on_too_many_exceptions = Mock()
        file_def = Mock(file_name="f.mrc")
        proc.process_record(4, record, file_def)
        store.add_issue("warning", ["x1"], "msg", "v")
        store.flush()
        row = store.conn.execute(
            "SELECT record_id, source_file, source_index, format FROM legacy_record"
        ).fetchone()
        assert row == ("x1", "f.mrc", 4, "marc")
    finally:
        set_active_store(None)
        store.close()


def test_issue_location_and_helpers(tmp_path):
    from folio_migration_tools.helper import Helper
    from folio_migration_tools.report_store import (
        column_location,
        marc_location,
        set_active_store,
    )

    assert marc_location("245") == ("marc", "245")
    assert marc_location("245", "a", 0) == ("marc", "245[0]$a")
    assert marc_location("LDR", span=5) == ("marc", "LDR/5")
    assert marc_location("008", span=(35, 37)) == ("marc", "008/35-37")
    assert marc_location("245", "a", 0, (3, 5)) == ("marc", "245[0]$a/3-5")
    assert column_location("barcode") == ("column", "barcode")
    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t")
    set_active_store(store)
    try:
        Helper.log_data_issue("id1", "bad", "v", marc_location("700", "e"))
        Helper.log_data_issue("id2", "no location", "v")
        store.flush()
        rows = store.conn.execute(
            "SELECT location_kind, location_path FROM data_issue ORDER BY id"
        ).fetchall()
        assert rows == [("marc", "700$e"), (None, None)]
    finally:
        set_active_store(None)
        store.close()


def test_marc_location_uses_occurrence_of_current_field(tmp_path):
    from pymarc import Field, Record, Subfield

    from folio_migration_tools.report_store import iter_fields, marc_location, set_active_store

    record = Record()
    for name in ("a", "b", "c"):
        record.add_field(Field("700", [" ", " "], [Subfield("a", name), Subfield("e", name)]))
    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t")
    set_active_store(store)
    try:
        paths = []
        for field in iter_fields(record):
            if field["a"] == "b":
                paths.append(marc_location(field.tag, "e")[1])
        assert paths == ["700[1]$e"]
        assert store.current_field is None
        assert marc_location("700", "e")[1] == "700$e"
        assert marc_location("700", "e", 2)[1] == "700[2]$e"
    finally:
        set_active_store(None)
        store.close()


def test_print_mapping_report_stores_mapping_stats(tmp_path):
    import io

    from folio_migration_tools.helper import Helper
    from folio_migration_tools.report_store import set_active_store

    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t")
    set_active_store(store)
    try:
        Helper.print_mapping_report(
            io.StringIO(), 10, {"barcode": [8], "title": [10]}, {"BARCODE": [9, 8]}
        )
        rows = store.conn.execute(
            "SELECT side, field_name, present, mapped FROM mapping_stat ORDER BY side, field_name"
        ).fetchall()
        assert rows == [
            ("folio", "barcode", None, 8),
            ("folio", "title", None, 10),
            ("legacy", "BARCODE", 9, 8),
        ]
        total = store.conn.execute("SELECT mapping_total_records FROM run").fetchone()[0]
        assert total == 10
    finally:
        set_active_store(None)
        store.close()


def test_reference_files_are_snapshotted_and_deduplicated(tmp_path):
    import csv
    import zlib

    from folio_migration_tools.migration_tasks.migration_task_base import MigrationTaskBase
    from folio_migration_tools.report_store import set_active_store

    csv.register_dialect("tsv", delimiter="\t")
    tsv = tmp_path / "locations.tsv"
    tsv.write_text("legacy_code\tfolio_code\nmain\tMAIN\nbranch\tBR\n")
    mapping = tmp_path / "item_mapping.json"
    mapping.write_text('{"data": []}')
    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t")
    set_active_store(store)
    try:
        rows = MigrationTaskBase.load_ref_data_mapping_file("permanentLocationId", tsv, [])
        MigrationTaskBase.load_ref_data_mapping_file("temporaryLocationId", tsv, [], True)
        store.capture_reference_file("mapping", mapping)
        files = store.conn.execute(
            "SELECT role, format, header_json, size FROM reference_file ORDER BY role"
        ).fetchall()
        assert files == [
            ("mapping", "json", None, len(b'{"data": []}')),
            ("permanentLocationId", "tsv", '["legacy_code", "folio_code"]', tsv.stat().st_size),
            ("temporaryLocationId", "tsv", '["legacy_code", "folio_code"]', tsv.stat().st_size),
        ]
        assert store.conn.execute("SELECT COUNT(*) FROM reference_content").fetchone()[0] == 2
        content = store.conn.execute(
            "SELECT content FROM reference_content WHERE sha256 = (SELECT sha256 FROM"
            " reference_file WHERE role = 'permanentLocationId')"
        ).fetchone()[0]
        assert zlib.decompress(content) == tsv.read_bytes()
        stored = store.conn.execute(
            "SELECT row_json FROM reference_row r JOIN reference_file f USING (ref_pk)"
            " WHERE f.role = 'permanentLocationId' ORDER BY row_index"
        ).fetchall()
        assert [json.loads(r[0]) for r in stored] == rows
    finally:
        set_active_store(None)
        store.close()


def test_scrub_secrets_masks_nested_secret_keys():
    from folio_migration_tools.report_store import MASK_TOKEN, scrub_secrets

    cfg = {"name": "x", "folioPassword": "pw", "nested": [{"apiKey": "k", "ok": 1}]}
    assert scrub_secrets(cfg) == {
        "name": "x",
        "folioPassword": MASK_TOKEN,
        "nested": [{"apiKey": MASK_TOKEN, "ok": 1}],
    }


def test_task_configurations_declare_no_secret_fields():
    import importlib
    import pkgutil

    import folio_migration_tools.migration_tasks as pkg
    from folio_migration_tools.report_store import _SECRET_KEY
    from folio_migration_tools.task_configuration import AbstractTaskConfiguration

    for mod in pkgutil.iter_modules(pkg.__path__):
        importlib.import_module(f"{pkg.__name__}.{mod.name}")

    def subclasses(cls):
        for sub in cls.__subclasses__():
            yield sub
            yield from subclasses(sub)

    for model in subclasses(AbstractTaskConfiguration):
        for name in model.model_fields:
            assert not _SECRET_KEY.search(name), f"{model.__name__}.{name}"


def _marc_bytes():
    import pymarc

    rec = pymarc.Record()
    rec.add_field(pymarc.Field("001", data="b1"))
    rec.add_field(
        pymarc.Field(
            "100",
            indicators=[" ", " "],
            subfields=[pymarc.Subfield("a", "Secret, Person"), pymarc.Subfield("d", "1900")],
        )
    )
    return rec.as_marc()


def test_masked_marc_and_json_never_reach_db(tmp_path):
    from folio_migration_tools.report_store import MASK_TOKEN

    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t")
    store.configure_privacy(True, ["100$a", "ssn"])
    store.set_current_record("b1", "f.mrc", 0, "marc", _marc_bytes)
    store.add_issue("DATA ISSUE", "b1", "m", "Secret, Person", "marc", "100[0]$a")
    store.set_current_record(
        "r2", "p.tsv", 1, "json", lambda: json.dumps({"ssn": "123", "n": "x"})
    )
    store.add_issue("DATA ISSUE", "r2", "m", "123", "column", "ssn")
    store.flush()
    rows = store.conn.execute("SELECT payload, masked, mask_note FROM legacy_record").fetchall()
    assert all(r[1] == 1 and "f.mrc" in (r[2] or "") + "f.mrc" for r in rows)
    blob = b"".join(r[0] for r in rows)
    assert b"Secret" not in blob and b"123" not in blob and b"1900" in blob
    assert MASK_TOKEN.encode() in blob
    legacy = [r[0] for r in store.conn.execute("SELECT legacy_value FROM data_issue")]
    assert legacy == [MASK_TOKEN, MASK_TOKEN]
    store.close()


def test_capture_can_be_disabled_and_default_is_unmasked(tmp_path):
    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t")
    store.set_current_record("b1", "f", 0, "json", lambda: '{"a": 1}')
    store.add_issue("DATA ISSUE", "b1", "m", "v")
    store.configure_privacy(False)
    store.set_current_record("b2", "f", 1, "json", lambda: '{"a": 2}')
    store.add_issue("DATA ISSUE", "b2", "m", "v")
    rows = store.conn.execute(
        "SELECT record_id, payload, masked FROM legacy_record ORDER BY record_id"
    ).fetchall()
    assert rows == [("b1", b'{"a": 1}', 0), ("b2", None, 0)]
    store.close()


def test_file_index_record_collects_parse_issues(tmp_path):
    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t")
    store.set_current_record("f.mrc:3", "f.mrc", 3, "marc", lambda: b"rawbytes", kind="file_index")
    store.add_issue("DATA ISSUE", "some legacy label", "bad record", "ctx")
    store.flush()
    row = store.conn.execute(
        "SELECT l.record_id_kind, l.payload FROM data_issue d JOIN legacy_record l"
        " ON d.record_pk = l.record_pk"
    ).fetchone()
    assert row == ("file_index", b"rawbytes")
    store.close()


def test_clear_current_record_stops_adoption_by_blank_ids(tmp_path):
    from folio_migration_tools.report_store import clear_current_record, set_active_store

    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t")
    set_active_store(store)
    try:
        store.set_current_record("12", "f", 12, "json", lambda: "{}")
        clear_current_record()
        store.add_issue("DATA ISSUE", "", "m", "v")
        store.flush()
        assert store.conn.execute("SELECT record_pk FROM data_issue").fetchone() == (None,)
    finally:
        set_active_store(None)
        store.close()


def test_capture_row_file_index_links_barcode_issues(tmp_path):
    from folio_migration_tools.report_store import capture_row, set_active_store

    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t")
    set_active_store(store)
    try:
        capture_row(4, "loans file", {"item_barcode": "i1"}, kind="file_index")
        store.add_issue("DATA ISSUE", "i1-barcode", "m", "v")
        capture_row(4, "loans file", {"item_barcode": "i1"}, kind="file_index")
        store.add_issue("DATA ISSUE", "p1-barcode", "m", "v")
        store.flush()
        pks = {r[0] for r in store.conn.execute("SELECT record_pk FROM data_issue")}
        assert len(pks) == 1 and None not in pks
        assert store.conn.execute("SELECT count(*) FROM legacy_record").fetchone() == (1,)
    finally:
        set_active_store(None)
        store.close()


def test_same_row_index_in_different_files_is_not_merged(tmp_path):
    from folio_migration_tools.report_store import capture_row, set_active_store

    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t")
    set_active_store(store)
    try:
        for name in ("a.tsv", "b.tsv"):
            capture_row(3, name, {"item_barcode": name}, kind="file_index")
            store.add_issue("DATA ISSUE", "", "m", "v")
        store.flush()
        rows = store.conn.execute(
            "SELECT source_file, payload FROM legacy_record ORDER BY source_file"
        ).fetchall()
        assert rows == [
            ("a.tsv", b'{"item_barcode": "a.tsv"}'),
            ("b.tsv", b'{"item_barcode": "b.tsv"}'),
        ]
    finally:
        set_active_store(None)
        store.close()


def test_debug_logging_flags_untranslated_measures(tmp_path, caplog):
    import logging

    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t")
    with caplog.at_level(logging.DEBUG, logger="folio_migration_tools.report_store"):
        store.write_report_stats(
            {"GeneralStatistics": {i18n_t("Records processed"): 1, "plain text": 2}}
        )
        store.add_issue("DATA ISSUE", "r1", "plain issue", "v")
        store.flush()
    assert "Untranslated report measure in GeneralStatistics: 'plain text'" in caplog.text
    assert "Records processed" not in caplog.text
    assert "Untranslated data issue message: 'plain issue'" in caplog.text
    store.close()


def test_holdings_csv_transformer_snapshots_its_reference_files(tmp_path):
    import csv
    from functools import partial
    from unittest.mock import Mock

    from folio_migration_tools.migration_tasks.holdings_csv_transformer import (
        HoldingsCsvTransformer,
    )
    from folio_migration_tools.report_store import set_active_store

    csv.register_dialect("tsv", delimiter="\t")
    (tmp_path / "locations.tsv").write_text("legacy_code\tfolio_code\nmain\tMAIN\n")
    (tmp_path / "callnumbers.tsv").write_text("legacy_code\tfolio_code\nlc\tLC\n")
    (tmp_path / "holdings_mapping.json").write_text('{"data": []}')
    transformer = Mock(spec=HoldingsCsvTransformer)
    transformer.folder_structure = Mock()
    transformer.task_configuration = Mock()
    transformer.folder_structure.mapping_files_folder = tmp_path
    transformer.task_configuration.location_map_file_name = "locations.tsv"
    transformer.task_configuration.call_number_type_map_file_name = "callnumbers.tsv"
    transformer.task_configuration.holdings_map_file_name = "holdings_mapping.json"
    transformer.load_ref_data_map_from_file = partial(
        HoldingsCsvTransformer.load_ref_data_map_from_file, transformer
    )
    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t")
    set_active_store(store)
    try:
        locations = HoldingsCsvTransformer.load_location_map(transformer)
        HoldingsCsvTransformer.load_call_number_type_map(transformer)
        HoldingsCsvTransformer.load_mapped_fields(transformer)
        roles = store.conn.execute(
            "SELECT role, format FROM reference_file ORDER BY role"
        ).fetchall()
        assert roles == [("callNumberTypeId", "tsv"), ("locationMap", "tsv"), ("mapping", "json")]
        assert locations == [{"legacy_code": "main", "folio_code": "MAIN"}]
    finally:
        set_active_store(None)
        store.close()


def _link_run(tmp_path, maps):
    """Run mapped-value lookups against `maps` ({role: (rows, lookups)}) and finalize a run DB.

    An empty role gives a plain list (no reference role). Returns the db path, the rendered
    markdown, the neutral JSON and the markdown the live report wrote.
    """
    import io
    from datetime import datetime, timezone
    from types import SimpleNamespace

    from folio_migration_tools.mapper_base import MapperBase
    from folio_migration_tools.mapping_file_transformation.ref_data_mapping import RefDataMapping
    from folio_migration_tools.migration_report import MigrationReport
    from folio_migration_tools.report_renderer import render_markdown, render_report_json
    from folio_migration_tools.report_store import ReferenceRows, set_active_store

    from .test_infrastructure import mocked_classes

    db = tmp_path / "r.sqlite"
    store = ReportStore(db)
    store.start_run("t", started=datetime.now(timezone.utc).isoformat())
    set_active_store(store)
    report = MigrationReport()
    fake = SimpleNamespace(migration_report=report)
    out = io.StringIO()
    try:
        for role, (rows, lookups) in maps.items():
            mapping = RefDataMapping(
                mocked_classes.mocked_folio_client(),
                "/material-types",
                "mtypes",
                ReferenceRows(rows, role) if role else rows,
                "name",
                "MaterialTypeMapping",
            )
            for legacy in lookups:
                MapperBase.get_mapped_ref_data_value(fake, mapping, legacy, "id")
        report.write_migration_report("Test report", out, datetime.now(timezone.utc))
        store.finalize(datetime.now(timezone.utc).isoformat())
    finally:
        set_active_store(None)
        store.close()
    return db, render_markdown(db), render_report_json(db), out.getvalue()


def _stat_rows(db):
    conn = sqlite3.connect(db)
    try:
        return conn.execute(
            "SELECT measure_key, params_json, count FROM report_stat"
            " WHERE section_id = 'MaterialTypeMapping' ORDER BY params_json"
        ).fetchall()
    finally:
        conn.close()


def _label_lines(text):
    return [ln for ln in text.splitlines() if "-> Book" in ln]


def test_same_legacy_key_in_two_files_links_separately_but_renders_as_one(tmp_path):
    one = [{"mt": "book", "folio_name": "Book"}, {"mt": "*", "folio_name": "Book"}]
    two = [{"mt": "book", "folio_name": "Book"}, {"mt": "*", "folio_name": "Book"}]
    book = {"mt": "book"}
    db, md, js, live = _link_run(
        tmp_path,
        {"materialTypeId": (one, [book, book]), "otherMaterialTypeId": (two, [book])},
    )
    stats = [(k, json.loads(p), c) for k, p, c in _stat_rows(db)]
    assert stats == [
        (
            "book -> Book",
            {"mapping_ref": {"key": ["book"], "role": "materialTypeId", "row": 0}},
            2,
        ),
        (
            "book -> Book",
            {"mapping_ref": {"key": ["book"], "role": "otherMaterialTypeId", "row": 0}},
            1,
        ),
    ]
    assert _label_lines(md) and _label_lines(md) == _label_lines(live)
    assert "3" in _label_lines(md)[0]
    measures = json.loads(js)["sections"]["MaterialTypeMapping"]
    assert [(m["key"], m["params"], m["count"]) for m in measures] == [("book -> Book", {}, 3)]


def test_link_key_with_spaces_and_wildcard_row(tmp_path):
    rows = [
        {"mt": "Rare Book", "folio_name": "Book"},
        {"mt": "*", "folio_name": "Book"},
    ]
    db, md, js, live = _link_run(
        tmp_path, {"materialTypeId": (rows, [{"mt": "Rare Book"}, {"mt": "zzz"}])}
    )
    stats = {k: json.loads(p) for k, p, c in _stat_rows(db)}
    assert stats["Rare Book -> Book"] == {
        "mapping_ref": {"key": ["Rare Book"], "role": "materialTypeId", "row": 0}
    }
    # A value that falls back to the "*" row is reported as unmapped: no map row produced it
    unmapped = [p for p in stats.values() if "zzz" in json.dumps(p)]
    assert unmapped and all("mapping_ref" not in p for p in unmapped)
    assert _label_lines(md) == _label_lines(live)


def test_multi_key_link_is_in_file_column_order():
    from folio_migration_tools.mapping_file_transformation.ref_data_mapping import RefDataMapping
    from folio_migration_tools.report_store import ReferenceRows

    from .test_infrastructure import mocked_classes

    rows = [
        {"branch": "Main Library", "type": "Book Club", "folio_name": "Book"},
        {"branch": "*", "type": "*", "folio_name": "Book"},
    ]
    mapping = RefDataMapping(
        mocked_classes.mocked_folio_client(),
        "/material-types",
        "mtypes",
        ReferenceRows(rows, "materialTypeId"),
        "name",
        "MaterialTypeMapping",
    )
    assert mapping.mapped_legacy_keys == ["branch", "type"]
    assert json.loads(mapping.link_json(rows[0])) == {
        "mapping_ref": {"key": ["Main Library", "Book Club"], "role": "materialTypeId", "row": 0}
    }
    assert json.loads(mapping.link_json(rows[1]))["mapping_ref"]["key"] == ["*", "*"]


def test_plain_list_map_has_no_link(tmp_path):
    rows = [{"mt": "book", "folio_name": "Book"}, {"mt": "*", "folio_name": "Book"}]
    db, md, js, live = _link_run(tmp_path, {"": (rows, [{"mt": "book"}])})
    assert _stat_rows(db) == [("book -> Book", "{}", 1)]


@pytest.mark.parametrize("secret", ["e", ":", ",", '"', "{", "field"])
def test_masking_keeps_key_and_params_valid(tmp_path, secret):
    from folio_migration_tools.report_store import MASK_TOKEN

    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t")
    store.configure_privacy(True, ["ssn"])
    store.set_current_record("r1", "p.tsv", 0, "json", lambda: json.dumps({"ssn": secret}))
    message = i18n_t(
        "Unmapped value %{value}", field="ssn", value=secret, other=f"a{secret}b"
    )
    store.add_issue("DATA ISSUE", "r1", message, secret, "column", "ssn")
    store.flush()
    text, params_json, translated = store.conn.execute(
        "SELECT message_key, params_json, translated FROM data_issue"
    ).fetchone()
    assert text == "Unmapped value %{value}"
    assert translated == 1
    params = json.loads(params_json)
    assert set(params) == {"field", "value", "other"}
    assert params["value"] == MASK_TOKEN
    # Only whole values are masked; a longer value that merely contains the secret is kept
    assert params["other"] == f"a{secret}b"
    assert params["field"] == "ssn"
    store.close()


def test_masking_composed_message_keeps_parts_valid(tmp_path):
    from folio_migration_tools.report_store import MASK_TOKEN

    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t")
    store.configure_privacy(True, ["ssn"])
    store.set_current_record("r1", "p.tsv", 0, "json", lambda: json.dumps({"ssn": "x"}))
    message = i18n_t("Failed") + ': "secret"'
    store.add_issue("DATA ISSUE", "r1", message, "secret", "column", "ssn")
    store.flush()
    text, params_json = store.conn.execute(
        "SELECT message_key, params_json FROM data_issue"
    ).fetchone()
    assert "secret" not in text and "secret" not in params_json
    parts = json.loads(params_json)["parts"]
    assert parts[0]["key"] == "Failed"
    assert MASK_TOKEN in parts[1]["text"]
    store.close()


def _records(store):
    return store.conn.execute(
        "SELECT record_id, record_id_kind, format FROM legacy_record ORDER BY record_pk"
    ).fetchall()


def test_row_without_legacy_id_is_a_row_number_not_an_id(tmp_path):
    from folio_migration_tools.report_store import capture_row, set_active_store

    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t")
    set_active_store(store)
    try:
        capture_row(7, "users.csv", {"a": "1"})
        store.add_issue("DATA ISSUE", "7", "m", "v")
        store.add_issue("DATA ISSUE", "", "m", "v")
        store.flush()
        assert _records(store) == [("row 7", "row_number", "csv")]
        assert store.conn.execute("SELECT count(*) FROM record_legacy_id").fetchone() == (0,)
        kinds = {r[0] for r in store.conn.execute("SELECT record_id_kind FROM data_issue")}
        assert kinds == {"row_number"}
    finally:
        set_active_store(None)
        store.close()


def test_legacy_id_added_after_an_issue_is_recorded(tmp_path):
    from folio_migration_tools.report_store import capture_row, set_active_store

    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t")
    set_active_store(store)
    try:
        capture_row(2, "items.tsv", {"a": "1"})
        store.add_issue("DATA ISSUE", "2", "before", "v")
        store.add_current_ids(["L1", "L2"])
        store.add_current_ids(["L1"])
        store.add_issue("DATA ISSUE", "L2", "after", "v")
        store.flush()
        assert _records(store) == [("L1", "legacy_id", "tsv")]
        ids = store.conn.execute(
            "SELECT position, legacy_id FROM record_legacy_id ORDER BY position"
        ).fetchall()
        assert ids == [(0, "L1"), (1, "L2")]
        pks = {r[0] for r in store.conn.execute("SELECT record_pk FROM data_issue")}
        assert len(pks) == 1 and None not in pks
    finally:
        set_active_store(None)
        store.close()


def test_record_id_found_late_does_not_overwrite_a_later_write_of_the_row(tmp_path):
    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t")
    # The id found after the first issue waits for the next flush
    store.set_current_record("f.mrc:0", "f.mrc", 0, "marc", None, kind="file_index",
                             synthetic_ids=["f.mrc:0"])
    store.add_issue("DATA ISSUE", "f.mrc:0", "m", "v")
    store.add_current_ids(["ocm1"])
    assert _records(store) == [("f.mrc:0", "file_index", "marc")]
    # The same position is processed again under another id before that flush
    store.set_current_record("B2", "f.mrc", 0, "marc", None)
    store.add_issue("DATA ISSUE", "B2", "m", "v")
    store.flush()
    assert _records(store) == [("B2", "legacy_id", "marc")]
    store.close()


def test_record_id_found_late_is_written_by_flush(tmp_path):
    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t")
    store.set_current_record("f.mrc:0", "f.mrc", 0, "marc", None, kind="file_index",
                             synthetic_ids=["f.mrc:0"])
    store.add_issue("DATA ISSUE", "f.mrc:0", "m", "v")
    store.add_current_ids(["ocm1"])
    store.flush()
    assert _records(store) == [("ocm1", "legacy_id", "marc")]
    store.close()


def test_record_legacy_id_position_is_unique(tmp_path):
    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t")
    store.set_current_record(["a", "b"], "f.mrc", 1, "marc", lambda: b"x")
    store.record_outcome("failed")
    store.flush()
    with pytest.raises(sqlite3.IntegrityError):
        store.conn.execute(
            "INSERT INTO record_legacy_id VALUES (?, 'f.mrc', 1, 0, 'zz')", (store.run_id,)
        )
    store.close()


@pytest.mark.parametrize(
    "source,fmt", [("users.csv", "csv"), ("items.tsv", "tsv"), ("orders.json", "json")]
)
def test_capture_row_format_follows_the_source_file(tmp_path, source, fmt):
    from folio_migration_tools.report_store import capture_row, set_active_store

    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t")
    set_active_store(store)
    try:
        capture_row(0, source, {"a": "1"})
        store.add_current_ids(["L9"])
        store.add_issue("DATA ISSUE", "L9", "m", "v")
        store.flush()
        assert store.conn.execute("SELECT format, source_file FROM legacy_record").fetchall() == [
            (fmt, source)
        ]
    finally:
        set_active_store(None)
        store.close()


def test_masking_a_value_that_appears_in_a_key_leaves_the_key_alone(tmp_path):
    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t")
    store.configure_privacy(True, ["ssn"])
    store.set_current_record("r1", "p.tsv", 0, "json", lambda: json.dumps({"ssn": "x"}))
    message = i18n_t("Unmapped value", locale="en") + ": e"
    store.add_issue("DATA ISSUE", "r1", message, "e", "column", "ssn")
    store.flush()
    (params_json,) = store.conn.execute("SELECT params_json FROM data_issue").fetchone()
    part = json.loads(params_json)["parts"][0]
    assert part["key"] == "Unmapped value"
    assert part["params"] == {"@locale": "en"}
    store.close()


@pytest.mark.parametrize(
    "task_label", ["1", "row # 0", "Row 1"], ids=["users", "holdings-csv", "fee-fines"]
)
def test_issue_under_a_tasks_own_row_label_links_to_its_record(tmp_path, task_label):
    from folio_migration_tools.report_store import capture_row, set_active_store

    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t")
    set_active_store(store)
    try:
        capture_row(0, "f.tsv", {"a": "1"}, labels=[task_label])
        store.add_issue("RECORD FAILED", task_label, "no legacy id", "")
        store.flush()
        assert store.conn.execute("SELECT record_pk FROM data_issue").fetchone()[0] is not None
    finally:
        set_active_store(None)
        store.close()


def test_legacy_id_equal_to_the_row_index_is_a_legacy_id(tmp_path):
    from folio_migration_tools.report_store import capture_row, set_active_store

    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t")
    set_active_store(store)
    try:
        capture_row(5, "items.tsv", {"a": "1"})
        store.add_current_ids("5")
        store.add_issue("DATA ISSUE", "5", "m", "v")
        store.flush()
        assert _records(store) == [("5", "legacy_id", "tsv")]
        assert store.conn.execute(
            "SELECT record_id, record_id_kind FROM data_issue"
        ).fetchall() == [("5", "legacy_id")]
    finally:
        set_active_store(None)
        store.close()


def test_users_row_is_recorded_under_the_tasks_own_label(tmp_path):
    from folio_migration_tools.report_store import capture_row, set_active_store

    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t")
    set_active_store(store)
    try:
        capture_row(0, "u.tsv", {"a": "1"}, labels=["1"])
        store.add_issue("RECORD FAILED", "1", "no legacy id", "")
        store.flush()
        assert store.conn.execute("SELECT record_id FROM data_issue").fetchall() == [("1",)]
        assert store.conn.execute("SELECT record_id FROM legacy_record").fetchall() == [("1",)]
    finally:
        set_active_store(None)
        store.close()


def test_composed_message_is_stored_as_its_keys_only(tmp_path):
    from folio_migration_tools.report_store import MASK_TOKEN

    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t")
    store.configure_privacy(True, ["ssn"])
    store.set_current_record("r1", "p.tsv", 0, "json", lambda: json.dumps({"ssn": "x"}))
    store.add_issue("DATA ISSUE", "r1", i18n_t("Unmapped value") + ": e", "e", "column", "ssn")
    store.flush()
    (text,) = store.conn.execute("SELECT message_key FROM data_issue").fetchone()
    assert text == "Unmapped value"
    assert MASK_TOKEN not in text
    store.close()


def test_run_row_always_has_started_finished_and_tool_version(tmp_path):
    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t")
    store.close()
    row = (
        sqlite3.connect(store.db_path)
        .execute("SELECT started, finished, tool_version FROM run")
        .fetchone()
    )
    assert all(row)


def test_finish_run_with_empty_time_still_fills_finished(tmp_path):
    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t", "ItemsTransformer", "2026-01-01T00:00:00+00:00", "9.9")
    store.finish_run("")
    store.close()
    row = (
        sqlite3.connect(store.db_path)
        .execute("SELECT task_type, started, finished, tool_version FROM run")
        .fetchone()
    )
    assert row[0] == "ItemsTransformer" and row[1].startswith("2026-01-01") and row[3] == "9.9"
    assert row[2]


def test_installed_tool_version_is_never_empty(monkeypatch):
    import importlib.metadata

    from folio_migration_tools import report_store

    def missing(_name):
        raise importlib.metadata.PackageNotFoundError

    monkeypatch.setattr(report_store.importlib.metadata, "version", missing)
    assert report_store.installed_tool_version() == report_store.UNKNOWN_VERSION


def test_run_row_records_iteration_and_tenants(tmp_path):
    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run(
        "t",
        iteration_identifier="cs00000001_iteration_3",
        tenant_id="central",
        ecs_tenant_id="cs00000001",
    )
    store.close()
    row = (
        sqlite3.connect(store.db_path)
        .execute("SELECT iteration_identifier, tenant_id, ecs_tenant_id FROM run")
        .fetchone()
    )
    assert row == ("cs00000001_iteration_3", "central", "cs00000001")


def test_setup_report_store_writes_iteration_and_tenants(tmp_path):
    from datetime import datetime
    from types import SimpleNamespace

    from folio_migration_tools.migration_tasks.migration_task_base import MigrationTaskBase
    from folio_migration_tools.report_store import set_active_store

    class Task:
        pass

    from folio_migration_tools.task_configuration import ReportDatabase

    privacy = ReportDatabase(capture_legacy_records=False, mask_fields=[])
    task = Task()
    task.folder_structure = SimpleNamespace(migration_report_db_path=tmp_path / "m.sqlite")
    task.task_configuration = SimpleNamespace(
        name="items", report_database=privacy, log_issue_codes=False, model_dump=lambda mode: {}
    )
    task.library_configuration = SimpleNamespace(
        iteration_identifier="iteration_3", tenant_id="central"
    )
    task.ecs_tenant_id = "data1"
    task.start_datetime = datetime.now()
    try:
        MigrationTaskBase.setup_report_store(task)
        task.report_store.close()
    finally:
        set_active_store(None)
    row = (
        sqlite3.connect(tmp_path / "m.sqlite")
        .execute("SELECT task_name, iteration_identifier, tenant_id, ecs_tenant_id FROM run")
        .fetchone()
    )
    assert row == ("items", "iteration_3", "central", "data1")


def test_failed_bib_record_links_to_its_legacy_record(tmp_path):
    from unittest.mock import Mock

    from pymarc import Field, Record, Subfield

    from folio_migration_tools.custom_exceptions import TransformationRecordFailedError
    from folio_migration_tools.marc_rules_transformation.marc_file_processor import (
        MarcFileProcessor,
    )
    from folio_migration_tools.report_store import set_active_store

    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t")
    set_active_store(store)
    try:
        record = Record()
        record.add_field(Field(tag="001", data="x1"))
        record.add_field(Field(tag="245", indicators=[" ", " "], subfields=[Subfield("a", "t")]))
        proc = MarcFileProcessor.__new__(MarcFileProcessor)
        proc.records_count = 0
        proc.mapper = Mock()
        proc.mapper.get_legacy_ids.return_value = ["x1"]
        proc.mapper.parse_record.side_effect = TransformationRecordFailedError(
            ["x1"], "mapping failed", "v", ("marc", "245$a")
        )
        proc.failed_records_count = 0
        proc.failed_records_transformation_file = Mock()
        file_def = Mock(file_name="f.mrc")
        with pytest.raises(TransformationRecordFailedError) as exc:
            proc.process_record(4, record, file_def)
        exc.value.log_it()
        store.flush()
        row = store.conn.execute(
            "SELECT d.issue_type, d.location_path, l.record_id, l.payload FROM data_issue d"
            " JOIN legacy_record l ON d.record_pk = l.record_pk"
        ).fetchone()
        assert row == ("RECORD FAILED", "245$a", "x1", record.as_marc())
    finally:
        set_active_store(None)
        store.close()


@pytest.mark.parametrize("code", [None, "BIB-NO-245"])
def test_failed_bib_record_logs_its_file_and_links_by_its_id(tmp_path, caplog, code):
    """The data issues log names the file, as on main; the store links by the bare id."""
    from unittest.mock import Mock

    from pymarc import Field, Record

    from folio_migration_tools.custom_exceptions import TransformationRecordFailedError
    from folio_migration_tools.marc_rules_transformation.marc_file_processor import (
        MarcFileProcessor,
    )
    from folio_migration_tools.report_store import set_active_store

    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t")
    set_active_store(store)
    try:
        record = Record()
        record.add_field(Field(tag="001", data="x1"))
        proc = MarcFileProcessor.__new__(MarcFileProcessor)
        proc.records_count = 0
        proc.mapper = Mock()
        proc.mapper.get_legacy_ids.return_value = ["x1"]
        proc.mapper.parse_record.side_effect = TransformationRecordFailedError(
            ["x1"], "" if code else "mapping failed", "", code=code
        )
        proc.failed_records_count = 0
        proc.failed_records_transformation_file = Mock()
        with pytest.raises(TransformationRecordFailedError) as exc:
            proc.process_record(4, record, Mock(file_name="f.mrc"))
        with caplog.at_level(26):
            exc.value.log_it()
        store.flush()
        logged = [r.getMessage() for r in caplog.records if r.levelno == 26]
        assert logged and logged[0].split("\t")[1] == "['x1'] in f.mrc"
        record_id = store.conn.execute(
            "SELECT l.record_id FROM data_issue d JOIN legacy_record l USING (record_pk)"
        ).fetchone()
        assert record_id == ("x1",)
    finally:
        set_active_store(None)
        store.close()


def test_failed_parsing_error_links_to_the_raw_chunk(tmp_path):
    from unittest.mock import Mock

    from folio_migration_tools.custom_exceptions import TransformationRecordFailedError
    from folio_migration_tools.marc_rules_transformation.marc_reader_wrapper import (
        report_failed_parsing,
    )

    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t")
    from folio_migration_tools.report_store import set_active_store

    set_active_store(store)
    try:
        store.set_current_record(
            "f.mrc:3", "f.mrc", 3, "marc", lambda: b"rawbytes", kind="file_index"
        )
        reader = Mock(current_chunk=b"rawbytes", current_exception="boom")
        with pytest.raises(TransformationRecordFailedError) as exc:
            report_failed_parsing(reader, Mock(file_name="f.mrc"), Mock(), 3, Mock())
        exc.value.log_it()
        store.flush()
        row = store.conn.execute(
            "SELECT d.issue_type, l.payload FROM data_issue d"
            " JOIN legacy_record l ON d.record_pk = l.record_pk"
        ).fetchone()
        assert row == ("RECORD FAILED", b"rawbytes")
    finally:
        set_active_store(None)
        store.close()


def test_tsv_payload_is_masked_like_json(tmp_path):
    from folio_migration_tools.report_store import MASK_TOKEN

    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t")
    store.configure_privacy(True, ["email"])
    payload = json.dumps({"id": "u1", "email": "a@b.org"})
    store.set_current_record("u1", "u.tsv", 0, "tsv", lambda: payload)
    store.add_issue("DATA ISSUE", "u1", "Bad", "x", "column", "id")
    store.flush()
    (stored,) = store.conn.execute("SELECT payload FROM legacy_record").fetchone()
    data = json.loads(stored)
    assert data["email"] == MASK_TOKEN
    assert data["id"] == "u1"
    store.close()


def test_legacy_value_masked_by_value_without_location(tmp_path):
    from folio_migration_tools.report_store import MASK_TOKEN

    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t")
    store.configure_privacy(True, ["barcode"])
    store.set_current_record(
        "r1", "p.tsv", 0, "json", lambda: json.dumps({"id": "r1", "barcode": "123456789"})
    )
    store.add_issue("DATA ISSUE", "r1", "Bad barcode", "123456789", None, None)
    store.add_issue("DATA ISSUE", "r1", "Other", "r1", None, None)
    store.flush()
    rows = dict(store.conn.execute("SELECT message_key, legacy_value FROM data_issue"))
    assert rows["Bad barcode"] == MASK_TOKEN
    assert rows["Other"] == "r1"
    store.close()


def test_short_values_are_not_masked_inside_text(tmp_path):
    from folio_migration_tools.report_store import MASK_TOKEN, _mask_text

    assert _mask_text("Item 12 in box 1", "1") == "Item 12 in box 1"
    assert _mask_text("1", "1") == MASK_TOKEN
    assert _mask_text("Barcode 12345 bad", "12345") == f"Barcode {MASK_TOKEN} bad"
    assert _mask_text("Barcode 123456 bad", "12345") == "Barcode 123456 bad"


def test_close_leaves_no_wal_and_builds_indexes(tmp_path):
    path = tmp_path / "r.sqlite"
    store = ReportStore(path)
    store.start_run("t")
    store.add_issue("DATA ISSUE", "r1", "Bad", "x", None, None)
    store.close()
    assert not (tmp_path / "r.sqlite-wal").exists()
    assert not (tmp_path / "r.sqlite-shm").exists()
    import sqlite3

    conn = sqlite3.connect(path)
    names = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='index'")}
    conn.close()
    assert {"ix_data_issue_msg", "ix_data_issue_type", "ix_data_issue_record"} <= names


def test_record_after_loop_has_no_current_record(tmp_path):
    from folio_migration_tools import report_store as rs

    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t")
    rs.set_active_store(store)
    try:
        for _ in rs.clear_after(range(2)):
            rs.capture_row(0, "f.tsv", {"a": 1})
        store.add_issue("DATA ISSUE", None, "After loop", "", None, None)
        store.flush()
        (pk,) = store.conn.execute(
            "SELECT record_pk FROM data_issue WHERE message_key = 'After loop'"
        ).fetchone()
        assert pk is None
    finally:
        rs.set_active_store(None)
        store.close()


def test_marc_original_bytes_kept_when_ids_are_added(tmp_path):
    from pymarc import Field, Record, Subfield

    original = Record()
    original.add_field(Field("245", ["1", "0"], [Subfield("a", "Title")]))
    raw = original.as_marc()
    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t")
    store.set_current_record("f.mrc:0", "f.mrc", 0, "marc", lambda: raw, kind="file_index",
                             synthetic_ids=["f.mrc:0"])
    store.add_current_ids(["b1"])
    store.add_issue("DATA ISSUE", ["b1"], "Bad", "x", None, None)
    store.flush()
    (payload,) = store.conn.execute("SELECT payload FROM legacy_record").fetchone()
    assert bytes(payload) == raw
    assert store.conn.execute("SELECT record_id FROM legacy_record").fetchone()[0] == "b1"
    store.close()


def test_failed_task_still_writes_stats_and_finished(tmp_path):
    """close_report_store, called from a finally, leaves a readable database after a crash."""
    from types import SimpleNamespace

    from folio_migration_tools.migration_report import MigrationReport
    from folio_migration_tools.migration_tasks.migration_task_base import MigrationTaskBase
    from folio_migration_tools.report_store import set_active_store

    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t")
    set_active_store(store)
    report = MigrationReport()
    report.add("GeneralStatistics", "Seen")
    task = SimpleNamespace(report_store=store)
    try:
        MigrationTaskBase.close_report_store(task)
        MigrationTaskBase.close_report_store(task)  # idempotent
    finally:
        set_active_store(None)
    import sqlite3

    conn = sqlite3.connect(tmp_path / "r.sqlite")
    assert conn.execute("SELECT finished FROM run").fetchone()[0]
    assert dict(conn.execute("SELECT measure_key, count FROM report_stat")) == {"Seen": 1}


from folio_migration_tools.report_store import read_run  # noqa: E402


def _run_status_after(tmp_path, name, call):
    from types import SimpleNamespace

    from folio_migration_tools.migration_tasks.migration_task_base import MigrationTaskBase

    path = tmp_path / name
    store = ReportStore(path)
    store.start_run("t")
    assert store.conn.execute("SELECT status FROM run").fetchone()[0] == "running"
    call(MigrationTaskBase.close_report_store, SimpleNamespace(report_store=store))
    return read_run(sqlite3.connect(path))


def test_run_status_completed_failed_interrupted(tmp_path):
    assert _run_status_after(tmp_path, "a.sqlite", lambda f, t: f(t))["status"] == "completed"
    assert _run_status_after(tmp_path, "b.sqlite", lambda f, t: f(t, "failed"))["status"] == "failed"
    run = _run_status_after(tmp_path, "c.sqlite", lambda f, t: f(t, "interrupted"))
    assert run["status"] == "interrupted" and run["finished"]


def test_unfinalized_close_marks_run_failed(tmp_path):
    store = ReportStore(tmp_path / "d.sqlite")
    store.start_run("t")
    store.close()
    run = read_run(sqlite3.connect(tmp_path / "d.sqlite"))
    assert run["status"] == "failed" and run["finished"]


def test_read_run_returns_the_single_run(tmp_path):
    from folio_migration_tools.report_store import read_run

    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("items", task_type="ItemsTransformer")
    run = read_run(store.conn)
    assert run["task_name"] == "items"
    assert run["run_id"] == store.run_id
    assert "status" in run
    store.close()


def test_read_run_rejects_zero_or_several_runs(tmp_path):
    from folio_migration_tools.report_store import read_run

    store = ReportStore(tmp_path / "r.sqlite")
    with pytest.raises(ValueError, match="No run"):
        read_run(store.conn)
    store.start_run("a")
    store.start_run("b")
    with pytest.raises(ValueError, match="2 runs"):
        read_run(store.conn)
    store.close()


def test_large_payload_is_compressed_and_decodes(tmp_path):
    from folio_migration_tools.report_store import decode_payload

    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t")
    big = json.dumps({"id": "b1", "note": "x" * 5000})
    store.set_current_record("b1", "f.tsv", 0, "tsv", lambda: big)
    store.add_issue("DATA ISSUE", ["b1"], "Bad", "x", None, None)
    store.set_current_record("b2", "f.tsv", 1, "tsv", lambda: '{"id": "b2"}')
    store.add_issue("DATA ISSUE", ["b2"], "Bad", "x", None, None)
    store.flush()
    rows = store.conn.execute(
        "SELECT record_id, payload, payload_encoding, payload_hash FROM legacy_record"
        " ORDER BY record_id"
    ).fetchall()
    assert [r[2] for r in rows] == ["zlib", "raw"]
    assert len(rows[0][1]) < len(big)
    assert decode_payload(rows[0][1], rows[0][2]).decode() == big
    assert decode_payload(rows[1][1], rows[1][2]) == b'{"id": "b2"}'
    # the hash is of the original bytes, so it is comparable across encodings
    import hashlib

    assert rows[0][3] == hashlib.sha256(big.encode()).hexdigest()
    store.close()


def test_issue_ts_is_milliseconds_since_run_start(tmp_path):
    from datetime import datetime, timedelta, timezone

    from folio_migration_tools.report_store import issue_time

    started = (datetime.now(timezone.utc) - timedelta(seconds=5)).isoformat()
    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t", started=started)
    store.add_issue("DATA ISSUE", ["b1"], "Bad", "x", None, None)
    store.flush()
    (ts,) = store.conn.execute("SELECT ts FROM data_issue").fetchone()
    assert isinstance(ts, int) and 5000 <= ts < 15000
    logged = datetime.fromisoformat(issue_time(started, ts))
    assert abs((logged - datetime.now(timezone.utc)).total_seconds()) < 5
    assert issue_time("not a time", ts) is None
    store.close()


def test_current_record_is_local_to_the_thread_and_task(tmp_path):
    import asyncio
    import threading

    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t")
    store.set_current_record("main", "f.tsv", 0, "tsv")

    seen = {}
    thread = threading.Thread(target=lambda: seen.setdefault("thread", store.has_current_record()))
    thread.start()
    thread.join()
    assert seen["thread"] is False

    async def other():
        store.set_current_record("task", "f.tsv", 1, "tsv")
        await asyncio.sleep(0)
        return store._current["raw_id"]

    async def run():
        return await asyncio.gather(other(), asyncio.create_task(other()))

    assert asyncio.run(run()) == ["task", "task"]
    assert store._current["raw_id"] == "main"
    store.clear_current_record()
    assert not store.has_current_record()
    store.close()


def _broken_store(tmp_path):
    from folio_migration_tools.report_store import set_active_store

    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t")
    set_active_store(store)

    def boom(*args, **kwargs):
        raise sqlite3.OperationalError("disk I/O error")

    store.add_issue = boom
    return store


def test_store_warns_once_and_is_disabled_after_repeated_failures(tmp_path, caplog):
    from folio_migration_tools.helper import Helper
    from folio_migration_tools.report_store import (
        MAX_CONSECUTIVE_FAILURES,
        get_active_store,
        set_active_store,
    )

    store = _broken_store(tmp_path)
    try:
        with caplog.at_level("WARNING", logger="folio_migration_tools.report_store"):
            for i in range(MAX_CONSECUTIVE_FAILURES + 3):
                Helper.log_data_issue(f"id{i}", "Bad", "x")
        warnings = [r.getMessage() for r in caplog.records if r.levelname == "WARNING"]
        errors = [r.getMessage() for r in caplog.records if r.levelname == "ERROR"]
        assert len(warnings) == 1 and "disk I/O error" in warnings[0]
        assert len(errors) == 1 and "disabled" in errors[0]
        assert store.disabled and get_active_store() is None
    finally:
        set_active_store(None)
        store.close()


def test_a_success_resets_the_failure_count(tmp_path):
    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t")
    for _ in range(4):
        store.note_failure("data issue", RuntimeError("x"))
    store.note_success()
    for _ in range(4):
        store.note_failure("data issue", RuntimeError("x"))
    assert not store.disabled
    store.note_failure("data issue", RuntimeError("x"))
    assert store.disabled
    store.close()


def test_custom_exceptions_do_not_import_helper():
    import ast
    import inspect

    from folio_migration_tools import custom_exceptions

    tree = ast.parse(inspect.getsource(custom_exceptions))
    modules = {
        n.module for n in ast.walk(tree) if isinstance(n, ast.ImportFrom) and n.module
    }
    assert "folio_migration_tools.helper" not in modules


def test_module_level_issue_logging_matches_helper_and_stores(tmp_path, caplog):
    from folio_migration_tools.helper import Helper
    from folio_migration_tools.report_store import (
        log_coded_issue,
        set_active_store,
        store_issue,
    )

    caplog.set_level(26)
    store = ReportStore(tmp_path / "m.sqlite")
    store.start_run("task")
    set_active_store(store)
    try:
        code = "USER-ADDRESS-TYPE-DUPLICATE"
        direct = log_coded_issue("RECORD FAILED", code, "id1", "v")
        via_helper = Helper.log_coded_issue("RECORD FAILED", code, "id2", "v")
        store_issue("DATA ISSUE", "id3", "plain", "x")
        store.finalize("done")
    finally:
        set_active_store(None)
    assert direct == via_helper
    assert caplog.records[0].getMessage().startswith("RECORD FAILED\tid1\t")
    conn = sqlite3.connect(tmp_path / "m.sqlite")
    rows = conn.execute("SELECT issue_type, record_id FROM data_issue ORDER BY id").fetchall()
    assert rows == [("RECORD FAILED", "id1"), ("RECORD FAILED", "id2"), ("DATA ISSUE", "id3")]


def test_module_level_issue_logging_without_store_and_unknown_code():
    from folio_migration_tools.report_store import log_coded_issue, store_issue

    store_issue("DATA ISSUE", "id", "m", "v")  # no active store: no error
    with pytest.raises(ValueError):
        log_coded_issue(None, "NO-SUCH-CODE", "id", "v")


def _fts_store(tmp_path, enabled=True, monkeypatch=None):
    if monkeypatch:  # a two-row database grows by whole pages, so the size limit would decide
        monkeypatch.setattr("folio_migration_tools.report_store.FTS_MAX_GROWTH", 10.0)
    store = ReportStore(tmp_path / "m.sqlite")
    store.start_run("task")
    store.build_search_index = enabled
    store._current = None
    store.add_issue("DATA ISSUE", "rec-42", "Some problem", "needle value")
    store.add_issue("DATA ISSUE", "rec-43", "Other problem", "hay")
    store.finalize("done")
    return store


def test_search_index_is_off_by_default(tmp_path):
    _fts_store(tmp_path, enabled=False)
    conn = sqlite3.connect(tmp_path / "m.sqlite")
    assert not conn.execute("SELECT 1 FROM sqlite_master WHERE name = 'issue_fts'").fetchone()


def test_search_index_finds_issues(tmp_path, monkeypatch):
    _fts_store(tmp_path, monkeypatch=monkeypatch)
    conn = sqlite3.connect(tmp_path / "m.sqlite")
    hits = conn.execute(
        "SELECT d.record_id FROM issue_fts f JOIN data_issue d ON d.id = f.issue_id"
        " WHERE issue_fts MATCH ?",
        ("needle",),
    ).fetchall()
    assert hits == [("rec-42",)]
    assert conn.execute("SELECT count(*) FROM issue_fts WHERE issue_fts MATCH 'problem'").fetchone()[0] == 2


def test_search_index_dropped_when_it_grows_too_much(tmp_path):
    store = ReportStore(tmp_path / "m.sqlite")
    store.start_run("task")
    store.add_issue("DATA ISSUE", "rec-42", "Some problem", "needle value")
    store.flush()
    assert store.build_issue_fts(max_growth=-1.0) is False
    store.finalize("done")
    conn = sqlite3.connect(tmp_path / "m.sqlite")
    assert not conn.execute("SELECT 1 FROM sqlite_master WHERE name = 'issue_fts'").fetchone()


def test_status_file_follows_the_run(tmp_path):
    import json as _json

    store = ReportStore(tmp_path / "migration_x.sqlite")
    store.start_run("my_task")
    status = tmp_path / "migration_x.status.json"
    started = _json.loads(status.read_text())
    assert started["status"] == "running"
    assert started["finished"] is None
    assert started["task_name"] == "my_task"
    assert started["database"] == "migration_x.sqlite"
    store.finalize("2030-01-01T00:00:00", "completed")
    done = _json.loads(status.read_text())
    assert done["status"] == "completed"
    assert done["finished"]


def test_status_file_says_failed_when_closed_without_finalize(tmp_path):
    import json as _json

    store = ReportStore(tmp_path / "migration_y.sqlite")
    store.start_run("my_task")
    store.close()
    assert _json.loads((tmp_path / "migration_y.status.json").read_text())["status"] == "failed"


def test_load_i18n_lives_in_the_renderer_and_the_cli_reexports_it():
    from folio_migration_tools import report_cli, report_renderer

    assert report_cli.load_i18n is report_renderer.load_i18n


# The columns of schema version 1 that readers may rely on (see the stability promise in
# docs/source/report_database_developers.md). Adding a column or table is allowed; removing
# or renaming one needs a SCHEMA_VERSION bump, so this test must keep passing within version 1.
SCHEMA_V1_COLUMNS = {
    "data_issue": "id run_id record_pk record_id record_id_kind record_id_raw issue_type "
    "message_key params_json translated legacy_value location_kind location_path ts code_id "
    "group_id",
    "issue_code": "code_id code category severity message_key",
    "issue_group": "group_id run_id code_id issue_type message_key identity_json issue_count "
    "record_count samples_json first_issue_id",
    "legacy_record": "record_pk run_id record_id record_id_kind source_file source_index format "
    "payload payload_encoding payload_hash masked mask_note",
    "mapping_stat": "run_id side field_name present mapped",
    "record_legacy_id": "run_id source_file source_index position legacy_id",
    "record_outcome": "run_id source_file source_index legacy_id outcome folio_id hrid",
    "reference_content": "sha256 content",
    "reference_file": "ref_pk run_id role path sha256 size format header_json captured_at",
    "reference_row": "ref_pk row_index row_json",
    "report_stat": "run_id section_id measure_key params_json translated count code_id",
    "report_stat_code": "run_id section_id measure_key params_json code_id",
    "run": "run_id task_name task_type started finished tool_version locale_at_run config_json "
    "mapping_total_records report_title_json iteration_identifier tenant_id ecs_tenant_id status",
    "schema_info": "version",
}


def test_schema_version_1_keeps_promised_tables_and_columns(tmp_path):
    from folio_migration_tools.report_store import SCHEMA_VERSION

    assert SCHEMA_VERSION == 1
    path = tmp_path / "m.sqlite"
    store = ReportStore(path)
    store.start_run("t")
    store.close()
    conn = sqlite3.connect(path)
    for table, columns in SCHEMA_V1_COLUMNS.items():
        actual = {r[1] for r in conn.execute(f"PRAGMA table_info({table})")}
        missing = set(columns.split()) - actual
        assert actual, f"table {table} is gone"
        assert not missing, f"{table} lost columns {missing}: bump SCHEMA_VERSION"


def test_connect_readonly_opens_a_path_with_uri_characters(tmp_path):
    from folio_migration_tools.report_renderer import connect_readonly

    folder = tmp_path / "run #1 what?x=y%20z"
    folder.mkdir()
    path = folder / "m.sqlite"
    store = ReportStore(path)
    store.start_run("t")
    store.close()
    conn = connect_readonly(path)
    try:
        assert conn.execute("SELECT version FROM schema_info").fetchone()[0] == 1
    finally:
        conn.close()


def test_normalize_record_ref_bool_is_a_legacy_id():
    ref = normalize_record_ref(True)
    assert (ref.ids, ref.kind) == (["True"], "legacy_id")


def test_normalize_record_ref_unparseable_list_text_is_kept_whole():
    ref = normalize_record_ref("[not a list]")
    assert ref.ids == ["[not a list]"]
    assert ref.kind == "legacy_id"


def test_mask_message_with_params_that_are_not_json():
    from folio_migration_tools.report_store import MASK_TOKEN, _mask_message

    text, params = _mask_message("barcode secret not found", "{not json", 0, "secret")
    assert "secret" not in text
    assert params == MASK_TOKEN
    # A translated message keeps its text (the key) and only the params are replaced
    text, params = _mask_message("some.key", "{not json", 1, "secret")
    assert text == "some.key"
    assert params == MASK_TOKEN


def test_issues_are_flushed_when_the_buffer_is_full(tmp_path, monkeypatch):
    monkeypatch.setattr("folio_migration_tools.report_store.ISSUE_FLUSH_SIZE", 2)
    store = ReportStore(tmp_path / "m.sqlite")
    store.start_run("t")
    store.add_issue("DATA ISSUE", "a", "m", "v")
    assert len(store._issue_buffer) == 1
    store.add_issue("DATA ISSUE", "b", "m", "v")
    assert store._issue_buffer == []
    assert store.conn.execute("SELECT count(*) FROM data_issue").fetchone()[0] == 2
    store.close()


def test_build_issue_groups_does_nothing_when_groups_exist(tmp_path):
    store = ReportStore(tmp_path / "m.sqlite")
    store.start_run("t")
    store.add_issue("DATA ISSUE", "a", "m", "v")
    store.flush()
    store.build_issue_groups()
    groups = store.conn.execute("SELECT group_id, issue_count FROM issue_group").fetchall()
    assert groups
    store.build_issue_groups()
    assert store.conn.execute("SELECT group_id, issue_count FROM issue_group").fetchall() == groups
    store.close()


def test_issue_groups_count_records_and_rank_samples(tmp_path):
    store = ReportStore(tmp_path / "m.sqlite")
    store.start_run("t")
    # Group "m": twelve values, so only ten samples are kept. "b" and "a" tie at two issues
    # each and sort by value; the values seen once fill the rest in value order.
    for value in ["b", "a", "b", "a", "c", None, *[f"v{i:02}" for i in range(10)]]:
        store.add_issue("DATA ISSUE", "r1", "m", value)
    # The same record id again, and issues tied to legacy_record rows
    store.add_issue("DATA ISSUE", "r2", "m", "c")
    for idx in (1, 2):
        store.set_current_record(f"f.csv:{idx}", "f.csv", idx, "csv", None, kind="file_index")
        store.add_issue("DATA ISSUE", f"f.csv:{idx}", "m", "c")
    store.clear_current_record()
    # Another group, logged in between, keeps its own tallies
    store.add_issue("DATA ISSUE", "r1", "other", "x")
    store.close()
    conn = sqlite3.connect(tmp_path / "m.sqlite")
    rows = conn.execute(
        "SELECT message_key, issue_count, record_count, samples_json, first_issue_id"
        " FROM issue_group ORDER BY group_id"
    ).fetchall()
    assert [r[0] for r in rows] == ["m", "other"]
    key, issue_count, record_count, samples, first_id = rows[0]
    assert issue_count == 19
    assert record_count == 4  # r1, r2 and two legacy_record rows
    assert json.loads(samples) == [
        ["c", 4],
        ["a", 2],
        ["b", 2],
        *[[f"v{i:02}", 1] for i in range(7)],
    ]
    assert first_id == conn.execute("SELECT min(id) FROM data_issue").fetchone()[0]
    assert rows[1][1:4] == (1, 1, '[["x", 1]]')
    ungrouped = conn.execute("SELECT count(*) FROM data_issue WHERE group_id IS NULL")
    assert ungrouped.fetchone()[0] == 0


def _write_stats_scenario(tmp_path):
    """Write a rich set of measures twice and return the stored stat and code link rows."""
    from folio_migration_tools import issue_codes
    from folio_migration_tools.report_store import ReportStore

    store = ReportStore(tmp_path / "m.sqlite")
    store.start_run("t")
    codes = list(issue_codes.REGISTRY)[:3]
    for code in codes:
        store._code_id_by_name(code)
    key = i18n_t("Some key %{x}", x="1")
    composed = i18n_t("A") + " plain " + i18n_t("B %{y}", y="2")
    report = {
        "Sec": {
            "blurb_id": "Sec",
            key: 3,
            "plain": 4,
            "": 2,
            None: 1,
            "linked": 5,
            "over": 2,
            composed: 1,
        },
        "Other": {"blurb_id": "Other", "all linked": 2, "x": 1},
    }
    links = {
        "Sec": {
            "linked": {'{"mapping_ref": 1}': 2, '{"mapping_ref": 2}': 1},
            "over": {'{"mapping_ref": 9}': 5},
        },
        "Other": {"all linked": {'{"mapping_ref": 3}': 2}},
    }
    code_map = {("Sec", "plain"): codes[0], ("Sec", key): codes[1]}
    code_links = {
        ("Sec", "plain"): {codes[0], codes[2]},
        ("Other", "x"): {codes[1]},
        ("Sec", "linked"): {codes[2]},
    }
    store.write_report_stats(report, links, code_map, code_links)
    store.write_report_stats(
        {"Sec": {"blurb_id": "Sec", "plain": 1}}, None, {("Sec", "plain"): codes[1]}, None
    )
    stat = store.conn.execute(
        "SELECT section_id, measure_key, params_json, translated, count, code_id"
        " FROM report_stat ORDER BY 1, 2, 3, 4"
    ).fetchall()
    code_rows = store.conn.execute(
        "SELECT section_id, measure_key, params_json, code_id FROM report_stat_code"
        " ORDER BY 1, 2, 3, 4"
    ).fetchall()
    store.close()
    return [tuple(r) for r in stat], [tuple(r) for r in code_rows]


def test_write_report_stats_rows_are_unchanged(tmp_path):
    """Characterization test: the exact rows written for links, blanks, codes and upserts."""
    stat, code_rows = _write_stats_scenario(tmp_path)
    composed_params = (
        '{"parts": [{"key": "A", "params": {}}, {"text": " plain "},'
        ' {"key": "B %{y}", "params": {"y": "2"}}]}'
    )
    assert stat == [
        ("Other", "all linked", '{"mapping_ref": 3}', 0, 2, None),
        ("Other", "x", "{}", 0, 1, None),
        ("Sec", "", '{"falsy": true}', 0, 2, None),
        ("Sec", "A + B %{y}", composed_params, 2, 1, None),
        ("Sec", "None", '{"falsy": true}', 0, 1, None),
        ("Sec", "Some key %{x}", '{"x": "1"}', 1, 3, 2),
        ("Sec", "linked", '{"mapping_ref": 1}', 0, 2, None),
        ("Sec", "linked", '{"mapping_ref": 2}', 0, 1, None),
        ("Sec", "linked", "{}", 0, 2, None),
        ("Sec", "over", "{}", 0, 2, None),
        ("Sec", "plain", "{}", 0, 5, 2),
    ]
    assert code_rows == [
        ("Other", "x", "{}", 2),
        ("Sec", "linked", '{"mapping_ref": 1}', 3),
        ("Sec", "linked", '{"mapping_ref": 2}', 3),
        ("Sec", "linked", "{}", 3),
        ("Sec", "plain", "{}", 1),
        ("Sec", "plain", "{}", 3),
    ]


def test_normalize_record_ref_list_text_with_nested_members_is_kept_whole():
    ref = normalize_record_ref("[[1, 2]]")
    assert ref.ids == ["[[1, 2]]"]
    assert ref.kind == "legacy_id"


def test_marc_location_finds_occurrence_lazily_and_restores_outer_loop(tmp_path):
    from pymarc import Field, Record, Subfield

    from folio_migration_tools.report_store import iter_fields, marc_location, set_active_store

    record = Record()
    record.add_field(Field("650", [" ", "0"], [Subfield("a", "x")]))
    record.add_field(Field("700", [" ", " "], [Subfield("a", "p")]))
    record.add_field(Field("650", [" ", "0"], [Subfield("a", "y")]))
    record.add_field(Field("650", [" ", "0"], [Subfield("a", "z")]))
    inner = Record()
    inner.add_field(Field("650", [" ", "0"], [Subfield("a", "i")]))
    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t")
    set_active_store(store)
    try:
        paths = []
        for field in iter_fields(record):
            if field["a"] == "y":
                for _ in iter_fields(inner):
                    paths.append(marc_location("650", "a")[1])
                assert store.current_field == ("650", 1)
                paths.append(marc_location("650", "a")[1])
                # Another tag than the current field's gets no occurrence
                paths.append(marc_location("245", "a")[1])
            if field["a"] == "z":
                paths.append(marc_location("650")[1])
        assert paths == ["650[0]$a", "650[1]$a", "245$a", "650[2]"]
        assert store.current_field is None
    finally:
        set_active_store(None)
        store.close()


def test_iter_fields_without_a_store_yields_every_field():
    from pymarc import Field, Record

    from folio_migration_tools.report_store import iter_fields, set_active_store

    set_active_store(None)
    record = Record()
    record.add_field(Field("001", data="a"), Field("003", data="b"))
    assert [f.tag for f in iter_fields(record)] == ["001", "003"]


def test_record_outcome_index_is_built_at_close(tmp_path):
    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t")
    query = "SELECT 1 FROM sqlite_master WHERE name = 'ix_record_outcome_legacy_id'"
    assert store.conn.execute(query).fetchone() is None
    store.close()
    conn = sqlite3.connect(tmp_path / "r.sqlite")
    try:
        assert conn.execute(query).fetchone() == (1,)
    finally:
        conn.close()


def test_large_payload_is_compressed_and_decodes(tmp_path):
    from folio_migration_tools.report_store import decode_payload

    raw = b"01234cam  2200301 a 4500" + bytes(range(32, 127)) * 20
    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t")
    store.set_current_record("b1", "b.mrc", 0, "marc", lambda: raw)
    store.add_issue("DATA ISSUE", "b1", "m", "v")
    store.flush()
    payload, encoding = store.conn.execute(
        "SELECT payload, payload_encoding FROM legacy_record"
    ).fetchone()
    assert encoding == "zlib" and len(payload) < len(raw)
    assert decode_payload(payload, encoding) == raw
    store.close()


def _legacy_ids(store, file="f.mrc", index=0):
    return store.conn.execute(
        "SELECT position, legacy_id FROM record_legacy_id"
        " WHERE source_file = ? AND source_index = ? ORDER BY position",
        (file, index),
    ).fetchall()


def test_multi_id_record_without_an_issue_gets_its_ids_in_source_order(tmp_path):
    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t")
    store.set_current_record(["b", "a"], "f.mrc", 0, "marc")
    store.record_outcome("failed")
    store.flush()
    assert _legacy_ids(store) == [(0, "b"), (1, "a")]
    assert store.conn.execute("SELECT legacy_id FROM record_outcome").fetchone() == ("b",)
    store.close()


def test_single_id_record_writes_no_legacy_id_rows(tmp_path):
    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t")
    store.set_current_record("a", "f.mrc", 0, "marc")
    store.add_issue("DATA ISSUE", "a", "m", "v")
    store.record_outcome("failed")
    store.flush()
    assert store.conn.execute("SELECT count(*) FROM record_legacy_id").fetchone() == (0,)
    store.close()


def test_ids_added_late_are_written_once_and_refresh_the_outcome(tmp_path):
    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t")
    store.set_current_record("f.mrc:0", "f.mrc", 0, "marc", None, kind="file_index",
                             synthetic_ids=["f.mrc:0"])
    store.add_issue("DATA ISSUE", "f.mrc:0", "m", "v")
    store.flush()
    store.record_outcome("failed")
    store.add_current_ids(["z", "y"])
    store.flush()
    store.flush()
    assert _legacy_ids(store) == [(0, "z"), (1, "y")]
    assert store.conn.execute("SELECT legacy_id FROM record_outcome").fetchone() == ("z",)
    assert store.conn.execute("SELECT record_id FROM legacy_record").fetchone() == ("z",)
    store.close()


def test_failed_record_whose_ids_never_arrive_stores_nothing(tmp_path):
    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t")
    store.set_current_record("f.mrc:0", "f.mrc", 0, "marc", None, kind="file_index",
                             synthetic_ids=["f.mrc:0"])
    store.record_outcome("failed")
    store.flush()
    assert store.conn.execute("SELECT count(*) FROM record_legacy_id").fetchone() == (0,)
    assert store.conn.execute("SELECT legacy_id FROM record_outcome").fetchone() == (None,)
    store.close()


def test_synthetic_ids_are_not_stored_but_a_promoted_one_is(tmp_path):
    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t")
    store.set_current_record(["row 3", "3"], "u.csv", 3, "csv", synthetic_ids=["row 3", "3"])
    store.record_outcome("failed")
    store.add_current_ids(["x1"])
    store.flush()
    assert _legacy_ids(store, "u.csv", 3) == []
    store.add_current_ids(["3"])  # a real id that equals the row position
    store.record_outcome("failed")
    store.flush()
    assert _legacy_ids(store, "u.csv", 3) == [(0, "x1"), (1, "3")]
    store.close()


def test_legacy_ids_are_written_in_one_batch_by_flush(tmp_path):
    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t")
    statements = []
    store.conn.set_trace_callback(statements.append)
    for i in range(3):
        store.set_current_record(["a%s" % i, "b%s" % i], "f.mrc", i, "marc")
        store.record_outcome("created")
    assert not [s for s in statements if "record_legacy_id" in s]
    assert len(store._legacy_id_buffer) == 3
    store.flush()
    assert store._legacy_id_buffer == {}
    assert len(_legacy_ids(store, index=2)) == 2
    store.close()


def test_a_record_seen_again_with_fewer_ids_keeps_no_stale_rows(tmp_path):
    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t")
    store.set_current_record(["a", "b", "c"], "f.mrc", 0, "marc")
    store.record_outcome("failed")
    store.flush()
    store.set_current_record(["a", "b"], "f.mrc", 0, "marc")
    store.record_outcome("failed")
    store.flush()
    assert _legacy_ids(store) == [(0, "a"), (1, "b")]
    store.close()


def test_main_id_is_the_first_in_source_order_for_a_ref_logged_for_another_record(tmp_path):
    store = ReportStore(tmp_path / "r.sqlite")
    store.start_run("t")
    store.add_issue("DATA ISSUE", ["z", "a"], "m", "v")
    store.flush()
    assert store.conn.execute("SELECT record_id FROM data_issue").fetchone() == ("z",)
    store.close()


def test_legacy_id_lookup_index_exists_after_close(tmp_path):
    db = tmp_path / "r.sqlite"
    store = ReportStore(db)
    store.start_run("t")
    store.close()
    conn = sqlite3.connect(db)
    names = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'index'")}
    conn.close()
    assert "ix_record_legacy_id" in names
