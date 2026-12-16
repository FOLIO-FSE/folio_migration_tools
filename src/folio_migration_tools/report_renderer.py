"""Render migration reports from a report database.

Reads the SQLite database written by ``report_store`` and produces the same markdown
report a task writes at wrap-up, optionally in another locale or limited to some
sections. The layout comes from the same functions the tasks use, so the default
output is identical.
"""

import csv
import json
import re
from os import environ
import sqlite3
import tempfile
from contextlib import contextmanager
from datetime import datetime
from itertools import islice
from pathlib import Path
from collections.abc import Generator, Iterator, Mapping, Sequence
from typing import Annotated, Any

import humps
import i18n
from pydantic import BaseModel, ConfigDict, Field, StrictBool, field_validator

from folio_migration_tools import issue_codes as issue_code_registry
from folio_migration_tools.helper import Helper
from folio_migration_tools.i18n_config import settings as i18n_settings
from folio_migration_tools.i18n_cache import i18n_t
from folio_migration_tools.migration_report import render_report_markdown
from folio_migration_tools.report_store import MAPPING_REF, PINNED_LOCALE, SCHEMA_VERSION, read_run


def translation_files() -> dict[str, Path]:
    """The shipped translation files, as {locale: path}, sorted by locale.

    The folder is the one the i18n configuration loads from, so this lists exactly the
    locales a report can be rendered in. The files are package data of this distribution.
    """
    folder = Path(i18n_settings["load_path"][0])
    return {path.stem: path for path in sorted(folder.glob("*.json"))}


def available_locales() -> list[str]:
    """The locales that have a translation file."""
    return list(translation_files())


def load_i18n():
    """Load the i18n configuration and set the locale from the environment.

    Uses the config under FOLIO_MIGRATION_TOOLS_I18N_CONFIG_BASE_PATH if set, else the
    shipped one. The locale is FOLIO_MIGRATION_TOOLS_REPORT_LANGUAGE, default en.
    """
    base = environ.get("FOLIO_MIGRATION_TOOLS_I18N_CONFIG_BASE_PATH")
    try:
        if not base:
            raise i18n.I18nFileLoadError("no base path")
        i18n.load_config(Path(base) / "i18n_config.py")
    except i18n.I18nFileLoadError:
        i18n.load_config(Path(__file__).parent / "i18n_config.py")
    i18n.set("locale", environ.get("FOLIO_MIGRATION_TOOLS_REPORT_LANGUAGE", "en"))


def ensure_i18n():
    """Load the i18n configuration if nothing has loaded it yet (a library caller)."""
    if not i18n.get("load_path"):
        load_i18n()


@contextmanager
def locale_context(locale: str | None):
    """Switch the i18n locale for the duration of a render."""
    ensure_i18n()
    original = i18n.get("locale")
    if locale:
        i18n.set("locale", locale)
    try:
        yield
    finally:
        i18n.set("locale", original)


def _refuse_unflushed_wal(path: Path, error: Exception):
    """Raise ValueError if the database has WAL changes that a read-only folder cannot apply."""
    wal = path.with_name(path.name + "-wal")
    if wal.is_file() and wal.stat().st_size > 0:
        raise ValueError(
            f"{path} has unflushed changes ({wal.name}) and its folder is read-only."
            " Copy the database and its -wal and -shm files to a writable folder."
        ) from error


def _check_schema_version(
    conn: sqlite3.Connection | None, version: Any, path: Path
) -> sqlite3.Connection:
    """Return the connection if the schema version is the one we read, else close and raise."""
    if conn is not None and version is not None and version[0] == SCHEMA_VERSION:
        return conn
    if conn is not None:
        conn.close()
    found = version[0] if version else "none"
    raise ValueError(
        f"{path} has report database schema version {found}, but this version of the"
        f" tool reads version {SCHEMA_VERSION}"
    )


def connect_readonly(db_path: Path) -> sqlite3.Connection:
    """Open a report database for reading only.

    A database in a read-only folder cannot be opened normally, because reading a WAL
    database needs to write its shared-memory file. It is then opened as immutable, which
    is safe because a finished run's database is no longer being written to.

    Raises:
        FileNotFoundError: If there is no such file.
        ValueError: If the file is not a report database, or one of an unsupported version.
    """
    path = Path(db_path)
    if not path.is_file():
        raise FileNotFoundError(f"Report database not found: {path}")
    conn = None
    version = None
    for mode in ("mode=ro", "immutable=1"):
        # as_uri percent-encodes the path, so a "?" or "#" in a folder name stays part of it
        conn = sqlite3.connect(f"{path.resolve().as_uri()}?{mode}", uri=True)
        try:
            version = conn.execute("SELECT version FROM schema_info").fetchone()
            break
        except sqlite3.OperationalError as ex:
            conn.close()
            if mode == "mode=ro":
                _refuse_unflushed_wal(path, ex)
                continue  # may only be a folder that cannot take the WAL files: retry
            raise ValueError(f"{path} is not a report database ({ex})") from ex
        except sqlite3.DatabaseError as ex:
            conn.close()
            raise ValueError(f"{path} is not a report database ({ex})") from ex
    conn = _check_schema_version(conn, version, path)
    conn.row_factory = sqlite3.Row
    return conn


def render_text(translated: int, key: str, params_json: str | None) -> str:
    """Turn a stored measure or message back into text in the active locale."""
    ensure_i18n()
    params = json.loads(params_json) if params_json else {}
    if translated == 1:
        return _translate(key, params)
    if translated == 2:
        return "".join(
            _translate(part["key"], part.get("params") or {}) if "key" in part else part["text"]
            for part in params.get("parts", [])
        )
    if params.get("falsy"):
        return ""  # a blank key, shown as EMPTY like the live report does
    return key


def _translate(key: str, params: dict) -> str:
    """Translate a key, in the locale its original call pinned if it pinned one."""
    params = dict(params)
    pinned = params.pop(PINNED_LOCALE, None)
    if pinned:
        return i18n_t(key, locale=pinned, **params)
    return i18n_t(key, **params)


def report_title(row: Mapping[str, Any], title: str | None) -> str:
    if title is not None:
        return title
    data = json.loads(row["report_title_json"]) if row["report_title_json"] else {}
    if "key" in data:
        return i18n_t(data["key"], **data.get("params", {}))
    return data.get("text") or row["task_name"] or ""


def fetch_stat_rows(conn: sqlite3.Connection, run_id: int) -> list:
    """Return the report_stat rows of a run in the order they were written."""
    return conn.execute(
        "SELECT section_id, measure_key, params_json, translated, count FROM report_stat"
        " WHERE run_id = ? ORDER BY rowid",
        (run_id,),
    ).fetchall()


def sections_from_rows(rows: list) -> list:
    """Return [(section_id, [(label, count), ...])] from report_stat rows, in the active locale."""
    sections: dict = {}
    for r in rows:
        label = render_text(r["translated"], r["measure_key"], r["params_json"])
        measures = sections.setdefault(r["section_id"], {})
        # Measures that read the same in this locale are one line, so 1 and "1" merge
        measures[label] = measures.get(label, 0) + r["count"]
    return [(section_id, list(measures.items())) for section_id, measures in sections.items()]


def load_sections(conn: sqlite3.Connection, run_id: int) -> list:
    """Return [(section_id, [(label, count), ...])] in the order they were written."""
    return sections_from_rows(fetch_stat_rows(conn, run_id))


def mapping_fields(conn: sqlite3.Connection, run_id: int) -> tuple:
    folio = {}
    legacy = {}
    for r in conn.execute(
        "SELECT side, field_name, present, mapped FROM mapping_stat WHERE run_id = ?", (run_id,)
    ):
        if r["side"] == "folio":
            folio[r["field_name"]] = [r["mapped"]]
        else:
            legacy[r["field_name"]] = [r["present"], r["mapped"]]
    return folio, legacy


def split_csv(value: str) -> list[str]:
    return [item.strip() for item in value.split(",") if item.strip()]


class ReportFilters(BaseModel):
    """Which parts of a report to render.

    Keys can be written in snake_case or camelCase. Unknown keys are rejected.
    """

    model_config = ConfigDict(
        extra="forbid", alias_generator=humps.camelize, populate_by_name=True
    )

    sections: list[str] | None = None
    exclude_sections: list[str] | None = None
    mapping: StrictBool = True
    min_count: Annotated[int, Field(ge=0, strict=True)] = 0
    measure_contains: str | None = None

    @field_validator("sections", "exclude_sections", mode="before")
    @classmethod
    def _split_csv(cls, value):
        return split_csv(value) if isinstance(value, str) else value


def filter_sections(sections: list, filters: ReportFilters) -> list:
    """Apply the section and measure filters to [(section_id, [(label, count)])].

    Raises:
        ValueError: If a section id is not in the run.
    """
    known = [section_id for section_id, _ in sections]
    requested = (filters.sections or []) + (filters.exclude_sections or [])
    unknown = [s for s in requested if s not in known]
    if unknown:
        raise ValueError(
            f"Unknown section(s): {', '.join(unknown)}. Available: {', '.join(known)}"
        )
    wanted = sections
    if filters.sections is not None:
        wanted = [s for s in wanted if s[0] in filters.sections]
    if filters.exclude_sections:
        wanted = [s for s in wanted if s[0] not in filters.exclude_sections]
    if filters.min_count or filters.measure_contains:
        needle = (filters.measure_contains or "").lower()
        wanted = [
            (section_id, kept)
            for section_id, measures in wanted
            if (
                kept := [
                    (label, count)
                    for label, count in measures
                    if count >= filters.min_count and needle in str(label).lower()
                ]
            )
        ]
    return wanted


def render_markdown(
    db_path: Path,
    locale: str | None = None,
    filters: ReportFilters | None = None,
    title: str | None = None,
) -> str:
    """Render the markdown report of a run.

    Args:
        db_path: The report database of a task run.
        locale: Render in this locale. Defaults to the active locale.
        filters: Which sections and measures to include. Defaults to everything,
            including the mapped FOLIO and legacy field tables if the task recorded them.
        title: Override the report title. Defaults to the stored one.

    Raises:
        ValueError: If there is no run, or a section id is not in the run.
    """
    filters = filters or ReportFilters()
    conn = connect_readonly(db_path)
    try:
        run = read_run(conn)
        started = datetime.fromisoformat(run["started"])
        finished = datetime.fromisoformat(run["finished"] or run["started"])
        folio, legacy = mapping_fields(conn, run["run_id"])
        with locale_context(locale):
            wanted = filter_sections(load_sections(conn, run["run_id"]), filters)
            text = render_report_markdown(report_title(run, title), started, finished, wanted)
            notice = run_notice(run)
            if notice:
                text = f"> **{notice}**\n\n{text}"
            if filters.mapping and (folio or legacy):
                text += Helper.render_mapping_report(
                    run["mapping_total_records"] or 0, folio, legacy
                )
        return text
    finally:
        conn.close()


def _measure_json(row: Mapping[str, Any]) -> dict:
    params = json.loads(row["params_json"]) if row["params_json"] else {}
    kind = {0: "literal", 1: "key", 2: "composed"}[row["translated"]]
    key = row["measure_key"]
    if kind == "literal" and params.get("falsy"):
        key = ""  # a blank measure
    # Storage details: a link to a mapping file row, a blank flag and pinned locales
    params = _strip_storage_params(params)
    return {"kind": kind, "key": key, "params": params, "count": row["count"]}


def _strip_storage_params(value: Any) -> Any:
    if isinstance(value, dict):
        return {
            k: _strip_storage_params(v)
            for k, v in value.items()
            if k not in (MAPPING_REF, PINNED_LOCALE, "falsy")
        }
    if isinstance(value, list):
        return [_strip_storage_params(v) for v in value]
    return value


def render_report_json(
    db_path: Path,
    locale: str | None = None,
    filters: ReportFilters | None = None,
    localized: bool = False,
) -> str:
    """Render the statistics of the latest run as JSON.

    By default the output is locale-neutral: every measure is a ``{kind, key, params,
    count}`` object, where ``kind`` is ``key`` (a translation key with its params),
    ``literal`` (text that was never translated) or ``composed`` (``params.parts`` hold
    keys and text to join). With ``localized`` the output has the shape of the JSON a
    task writes, ``{section: {label: count}}``, with labels in ``locale``. The filters
    apply to both. The mapping field tables are included unless ``filters.mapping`` is
    false.

    Raises:
        ValueError: If there is no run, or a section id is not in the run.
    """
    filters = filters or ReportFilters()
    conn = connect_readonly(db_path)
    try:
        run = read_run(conn)
        with locale_context(locale):
            rows = fetch_stat_rows(conn, run["run_id"])
            wanted = filter_sections(sections_from_rows(rows), filters)
            if localized:
                data = {section_id: dict(measures) for section_id, measures in wanted}
                return json.dumps(data, indent=2, ensure_ascii=False)
            kept = {
                section_id: {label for label, _ in measures} for section_id, measures in wanted
            }
            sections: dict = {section_id: [] for section_id in kept}
            merged: dict = {section_id: {} for section_id in kept}
            for r in rows:
                label = render_text(r["translated"], r["measure_key"], r["params_json"])
                if r["section_id"] in kept and label in kept[r["section_id"]]:
                    entry = _measure_json(r)
                    # Rows that differ only in their mapping file link are one measure
                    ident = (
                        entry["kind"],
                        entry["key"],
                        json.dumps(entry["params"], sort_keys=True),
                    )
                    if ident in merged[r["section_id"]]:
                        merged[r["section_id"]][ident]["count"] += entry["count"]
                    else:
                        merged[r["section_id"]][ident] = entry
                        sections[r["section_id"]].append(entry)
        data = {
            "run": {
                "task_name": run["task_name"],
                "task_type": run["task_type"],
                "started": run["started"],
                "finished": run["finished"],
                "status": run["status"],
                "tool_version": run["tool_version"],
                "total_records": run["mapping_total_records"],
            },
            "sections": sections,
        }
        if filters.mapping:
            folio, legacy = mapping_fields(conn, run["run_id"])
            if folio or legacy:
                data["mapping"] = {"folio": folio, "legacy": legacy}
        return json.dumps(data, indent=2, ensure_ascii=False)
    finally:
        conn.close()


def run_notice(run: dict) -> str | None:
    """Text warning that a run did not complete, in the active locale, or None if it did.

    A run with no ``finished`` time also counts as not finished.
    """
    status = run.get("status")
    finished = run.get("finished")
    if status == "completed" and finished:
        return None
    if status == "failed":
        return i18n_t(
            "This run failed at %{finished}. Counts and issues may be incomplete.",
            finished=finished or "?",
        )
    if status == "interrupted":
        return i18n_t(
            "This run was interrupted at %{finished}. Counts and issues may be incomplete.",
            finished=finished or "?",
        )
    if status == "running":
        return i18n_t(
            "This run is still running, or stopped without finalizing."
            " Counts and issues may be incomplete."
        )
    return i18n_t("This run did not finish. Counts and issues may be incomplete.")


def run_notice_for_db(db_path: Path, locale: str | None = None) -> str | None:
    """The :func:`run_notice` of the run in a report database."""
    conn = connect_readonly(db_path)
    try:
        run = read_run(conn)
        with locale_context(locale):
            return run_notice(run)
    finally:
        conn.close()


def run_locale(db_path: Path) -> str | None:
    """The locale the latest run was made in, if it recorded one."""
    conn = connect_readonly(db_path)
    try:
        return read_run(conn)["locale_at_run"] or None
    finally:
        conn.close()


def list_sections(db_path: Path, locale: str | None = None) -> list[tuple[str, int, int]]:
    """Return [(section_id, number of measures, total count)] of the latest run."""
    conn = connect_readonly(db_path)
    try:
        run = read_run(conn)
        with locale_context(locale):
            sections = load_sections(conn, run["run_id"])
        return [
            (section_id, len(measures), sum(count for _, count in measures))
            for section_id, measures in sections
        ]
    finally:
        conn.close()


def _check_issue_codes(codes: list[str] | None) -> list[str]:
    """The issue codes to filter on, checked against the registry.

    Raises:
        ValueError: If a code is not in the registry.
    """
    codes = list(codes or [])
    for code in codes:
        issue_code_registry.get_code(code)
    return codes


def iter_issues_tsv(
    db_path: Path, locale: str | None = None, issue_codes: list[str] | None = None
) -> Iterator[str]:
    """Yield the data issues of the latest run as lines of the tab separated log.

    Columns: issue type, record id, message, offending value. The message is in the
    requested locale. Record ids are the normalized ids, not list representations. If
    issue_codes is given, only issues logged with one of those codes are yielded. Rows are
    read one at a time, so a run with millions of issues is never held in memory. The
    database stays open until the generator is exhausted or closed, and the locale applies
    only while it runs, so consume one generator before starting another.

    Raises:
        ValueError: If an issue code is not in the registry.
    """
    codes = _check_issue_codes(issue_codes)
    conn = connect_readonly(db_path)
    try:
        run = read_run(conn)
        query = (
            "SELECT issue_type, record_id, record_id_raw, message_key, params_json,"
            " translated, legacy_value FROM data_issue WHERE run_id = ?"
        )
        params: list = [run["run_id"]]
        if codes:
            marks = ", ".join("?" * len(codes))
            # Only the "?" placeholders are formatted in, the codes are bound as parameters
            query += f" AND code_id IN (SELECT code_id FROM issue_code WHERE code IN ({marks}))"  # noqa: S608
            params += codes
        with locale_context(locale):
            for r in conn.execute(query + " ORDER BY id", params):
                message = render_text(r["translated"], r["message_key"] or "", r["params_json"])
                record_id = r["record_id"] or r["record_id_raw"] or ""
                yield f"{r['issue_type']}\t{record_id}\t{message}\t{r['legacy_value'] or ''}\n"
    finally:
        conn.close()


def write_issues_tsv(
    db_path: Path,
    target: Path,
    locale: str | None = None,
    issue_codes: list[str] | None = None,
) -> None:
    """Stream the data issues of the latest run to a file, see :func:`iter_issues_tsv`."""
    _check_issue_codes(issue_codes)  # before the file is opened, so a bad code leaves no file
    lines = iter_issues_tsv(db_path, locale, issue_codes)
    with open(target, "w", encoding="utf-8") as out:
        out.writelines(lines)


def render_issues_tsv(
    db_path: Path, locale: str | None = None, issue_codes: list[str] | None = None
) -> str:
    """Render the data issues of the latest run as one string, see :func:`iter_issues_tsv`."""
    return "".join(iter_issues_tsv(db_path, locale, issue_codes))


# The issues of each record of a run, as the reconciliation reads them. An issue belongs to a
# record if it is linked to the captured legacy record, or else if it was logged with the
# record's legacy id, the main one or any other of a record with several (an issue about
# another record than the one being processed has no link).
_RECORD_ISSUES_CTE = """
WITH linked AS (
    SELECT lr.source_file AS source_file, lr.source_index AS source_index,
           d.id AS issue_id, d.code_id AS code_id
    FROM data_issue d JOIN legacy_record lr ON lr.record_pk = d.record_pk
    WHERE d.run_id = :run
    UNION
    SELECT o.source_file, o.source_index, d.id, d.code_id
    FROM data_issue d JOIN record_outcome o
      ON o.run_id = d.run_id AND o.legacy_id = d.record_id
    WHERE d.run_id = :run AND d.record_pk IS NULL
    UNION
    SELECT a.source_file, a.source_index, d.id, d.code_id
    FROM data_issue d JOIN record_legacy_id a
      ON a.run_id = d.run_id AND a.legacy_id = d.record_id
    WHERE d.run_id = :run AND d.record_pk IS NULL
), per_record AS (
    SELECT l.source_file AS source_file, l.source_index AS source_index,
           count(*) AS issue_count, group_concat(DISTINCT c.code) AS codes
    FROM linked l LEFT JOIN issue_code c ON c.code_id = l.code_id
    GROUP BY l.source_file, l.source_index
)
"""

RECONCILIATION_COLUMNS = (
    "source_file",
    "source_index",
    "legacy_id",
    "outcome",
    "folio_id",
    "hrid",
    "issue_count",
    "issue_codes",
)
# The translation key of the header of each column in a CSV or TSV file
_RECONCILIATION_HEADER_KEYS = (
    "Source file",
    "Source index",
    "Legacy ID",
    "Outcome",
    "FOLIO ID",
    "HRID",
    "Issue count",
    "Issue codes",
)
RECONCILIATION_FORMATS = {
    ".csv": "csv",
    ".tsv": "tsv",
    ".sqlite": "sqlite",
    ".sqlite3": "sqlite",
    ".db": "sqlite",
    ".duckdb": "duckdb",
    ".parquet": "parquet",
}
_RECONCILIATION_TABLE = "reconciliation"


def reconciliation(conn: sqlite3.Connection, run_id: int) -> dict:
    """Per source file counts of record outcomes, and the records that need a second look.

    Returns {"files": [(source_file, total, created, failed, merged)],
    "failed_without_issue": [(source_file, source_index, legacy_id)]}. A failed record with
    no data issue was dropped without a reason in the issue log.
    """
    files = [
        tuple(r)
        for r in conn.execute(
            "SELECT source_file, count(*),"
            " sum(outcome = 'created'), sum(outcome = 'failed'),"
            " sum(outcome = 'merged')"
            " FROM record_outcome WHERE run_id = ? GROUP BY source_file ORDER BY source_file",
            (run_id,),
        )
    ]
    silent = [
        tuple(r)
        for r in conn.execute(
            # The query is built from constants only, no input is formatted in
            _RECORD_ISSUES_CTE  # noqa: S608
            + "SELECT o.source_file, o.source_index, o.legacy_id FROM record_outcome o"
            " LEFT JOIN per_record p"
            "  ON p.source_file = o.source_file AND p.source_index = o.source_index"
            " WHERE o.run_id = :run AND o.outcome = 'failed' AND p.source_file IS NULL"
            " ORDER BY o.source_file, o.source_index",
            {"run": run_id},
        )
    ]
    return {"files": files, "failed_without_issue": silent}


def iter_reconciliation_rows(db_path: Path) -> Generator[tuple, None, None]:
    """Yield one row per record of the latest run, in the order of RECONCILIATION_COLUMNS.

    The rows are the record outcomes, with the number of data issues of the record and their
    codes, joined with ``;``. Rows are read one at a time. The database stays open until the
    generator is exhausted or closed.
    """
    conn = connect_readonly(db_path)
    try:
        run = read_run(conn)
        for r in conn.execute(
            # The query is built from constants only, no input is formatted in
            _RECORD_ISSUES_CTE  # noqa: S608
            + "SELECT o.source_file, o.source_index, o.legacy_id, o.outcome, o.folio_id,"
            " o.hrid, coalesce(p.issue_count, 0), p.codes FROM record_outcome o"
            " LEFT JOIN per_record p"
            "  ON p.source_file = o.source_file AND p.source_index = o.source_index"
            " WHERE o.run_id = :run ORDER BY o.source_file, o.source_index",
            {"run": run["run_id"]},
        ):
            codes = ";".join(sorted(r[7].split(","))) if r[7] else None
            yield (*tuple(r)[:7], codes)
    finally:
        conn.close()


def _reconciliation_format(target: Path) -> str:
    """The output format for a file name, from its extension.

    Raises:
        ValueError: If the extension is not a known format, or the format needs a package
            that is not installed.
    """
    fmt = RECONCILIATION_FORMATS.get(Path(target).suffix.lower())
    if fmt is None:
        raise ValueError(
            f"Cannot tell the format of {target} from its extension. Use one of:"
            f" {', '.join(RECONCILIATION_FORMATS)}"
        )
    if fmt in ("duckdb", "parquet"):
        try:
            import duckdb  # noqa: F401
        except ImportError:
            raise ValueError(
                f"Writing a {'DuckDB' if fmt == 'duckdb' else 'Parquet'} file needs the duckdb"
                f" package. Install it with pip install 'folio_migration_tools[{fmt}]'"
            ) from None
    return fmt


def _write_delimited(
    rows: Iterator[tuple], target: Path, delimiter: str, header: Sequence[str]
) -> int:
    count = 0
    with open(target, "w", encoding="utf-8", newline="") as out:
        writer = csv.writer(out, delimiter=delimiter, lineterminator="\n")
        writer.writerow(header)
        for row in rows:
            writer.writerow(["" if value is None else value for value in row])
            count += 1
    return count


def _write_sqlite(rows: Iterator[tuple], target: Path) -> int:
    count = 0
    conn = sqlite3.connect(target)
    try:
        conn.execute(f"DROP TABLE IF EXISTS {_RECONCILIATION_TABLE}")
        conn.execute(
            f"CREATE TABLE {_RECONCILIATION_TABLE} (source_file TEXT, source_index INTEGER,"
            " legacy_id TEXT, outcome TEXT, folio_id TEXT, hrid TEXT, issue_count INTEGER,"
            " issue_codes TEXT)"
        )
        insert = "INSERT INTO reconciliation VALUES (?, ?, ?, ?, ?, ?, ?, ?)"
        while batch := list(islice(rows, 5000)):
            conn.executemany(insert, batch)
            count += len(batch)
        conn.commit()
    finally:
        conn.close()
    return count


def _write_with_duckdb(rows: Iterator[tuple], target: Path, fmt: str) -> int:
    """Write a DuckDB table or a Parquet file, with DuckDB reading a temporary CSV."""
    import duckdb

    # DuckDB loads a CSV far faster than it takes inserted rows, so go through a temporary one
    with tempfile.TemporaryDirectory() as folder:
        staging = Path(folder) / "reconciliation.csv"
        count = _write_delimited(rows, staging, ",", RECONCILIATION_COLUMNS)
        conn = duckdb.connect(str(target) if fmt == "duckdb" else ":memory:")
        try:
            conn.execute(
                f"CREATE OR REPLACE TABLE {_RECONCILIATION_TABLE} AS"  # noqa: S608
                " SELECT * FROM read_csv(?, header = true, nullstr = '', columns = {"
                "'source_file': 'VARCHAR', 'source_index': 'BIGINT', 'legacy_id': 'VARCHAR',"
                " 'outcome': 'VARCHAR', 'folio_id': 'VARCHAR', 'hrid': 'VARCHAR',"
                " 'issue_count': 'BIGINT', 'issue_codes': 'VARCHAR'})",
                [str(staging)],
            )
            if fmt == "parquet":
                conn.table(_RECONCILIATION_TABLE).write_parquet(str(target), compression="zstd")
        finally:
            conn.close()
    return count


def write_reconciliation(db_path: Path, target: Path, locale: str | None = None) -> int:
    """Write the record outcomes of the latest run, one row per record, and return the count.

    The format follows the extension of target: ``.csv``, ``.tsv``, ``.sqlite``, ``.sqlite3``,
    ``.db``, ``.duckdb`` or ``.parquet``. The columns are those of RECONCILIATION_COLUMNS. The
    header of a CSV or TSV file is in the requested locale. In the other formats the columns are
    named as in RECONCILIATION_COLUMNS whatever the locale, so that they can be queried. The
    values are the stored ones, such as ``created``, in every format. A SQLite or DuckDB file gets
    a ``reconciliation`` table, which replaces one that is already there, and the rest of the file
    is left alone. A CSV, TSV or Parquet file is overwritten.

    Raises:
        ValueError: If the extension is not a known format, or DuckDB, which writes Parquet
            files too, is not installed.
    """
    fmt = _reconciliation_format(target)
    with locale_context(locale):
        header = [i18n_t(key) for key in _RECONCILIATION_HEADER_KEYS]
    rows = iter_reconciliation_rows(db_path)
    try:
        if fmt == "csv":
            return _write_delimited(rows, target, ",", header)
        if fmt == "tsv":
            return _write_delimited(rows, target, "\t", header)
        if fmt == "sqlite":
            return _write_sqlite(rows, target)
        return _write_with_duckdb(rows, target, fmt)
    finally:
        rows.close()


def render_reconciliation(db_path: Path, locale: str | None = None) -> str:
    """Render the record outcomes of the latest run as a table per source file."""
    conn = connect_readonly(db_path)
    try:
        run = read_run(conn)
        data = reconciliation(conn, run["run_id"])
        with locale_context(locale):
            lines = [
                "# " + i18n_t("Record reconciliation"),
                "",
                "| "
                + " | ".join(
                    i18n_t(h)
                    for h in (
                        "Source file",
                        "Records",
                        "Created",
                        "Failed",
                        "Merged",
                    )
                )
                + " |",
                "| --- | ---: | ---: | ---: | ---: |",
            ]
            lines += ["| " + " | ".join(str(c) for c in row) + " |" for row in data["files"]]
            silent = data["failed_without_issue"]
            lines += ["", i18n_t("Failed without a data issue") + f": {len(silent)}"]
            lines += [f"- {f}:{i} {lid or ''}".rstrip() for f, i, lid in silent[:100]]
            if len(silent) > 100:
                lines.append(i18n_t("Showing the first %{shown}", shown=100))
        return "\n".join(lines) + "\n"
    finally:
        conn.close()


_DB_NAME = re.compile(r"^migration(?:_(?P<run>\d{8}-\d{6}))?\.sqlite$")


def find_databases(raw_folder: Path, task_name: str) -> list[tuple[str, Path]]:
    """Return [(run timestamp, path)] of the report databases of a task, oldest first.

    ``raw_folder`` is the ``.raw`` folder of the iteration's reports; the databases of a task
    are in its ``<task_name>`` subfolder.

    The timestamp is empty for databases written without time stamps in the file names.
    """
    found = []
    for path in (raw_folder / task_name).glob("migration*.sqlite"):
        match = _DB_NAME.match(path.name)
        if match:
            found.append((match["run"] or "", path))
    return sorted(found)
