"""SQLite persistence for migration reports and data issues.

One database is written per task run, named migration_<timestamp>.sqlite in the task's
raw report folder. Each run gets its own file, so earlier runs are kept.
"""

import ast
import hashlib
import importlib.metadata
import json
import logging
import re
import sqlite3
import time
import weakref
import zlib
from array import array
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterable, Sequence

import pymarc

from folio_migration_tools import issue_codes
from folio_migration_tools.i18n_cache import i18n_t

logger = logging.getLogger(__name__)

SCHEMA_VERSION = 1
RUN_STATUSES = ("running", "completed", "failed", "interrupted")
# How many of the most common legacy values an issue group keeps as samples
SAMPLE_LIMIT = 10
MAX_CONSECUTIVE_FAILURES = 5
ISSUE_FLUSH_SIZE = 5000
OUTCOMES = ("created", "failed", "merged")
UNKNOWN_VERSION = "unknown"


def read_run(conn: sqlite3.Connection) -> dict:
    """Return the run row of a report database as a dict.

    Each report database holds exactly one run. ``status`` is None for a file without that
    column, and a missing ``finished`` then means the run is not known to be finished.

    Raises:
        ValueError: If the file holds no run, or more than one.
    """
    cursor = conn.execute("SELECT * FROM run ORDER BY run_id")
    columns = [d[0] for d in cursor.description]
    rows = cursor.fetchall()
    if not rows:
        raise ValueError("No run recorded in this report database")
    if len(rows) > 1:
        raise ValueError(
            f"This report database holds {len(rows)} runs; each file must hold exactly one"
        )
    run = dict(zip(columns, tuple(rows[0]), strict=True))
    run.setdefault("status", None)
    return run


def installed_tool_version() -> str:
    """The installed version of folio_migration_tools, never empty."""
    try:
        return importlib.metadata.version("folio_migration_tools") or UNKNOWN_VERSION
    except importlib.metadata.PackageNotFoundError:
        return UNKNOWN_VERSION


def _epoch(timestamp: str) -> float | None:
    """Seconds since the epoch of an ISO timestamp, or None if it is empty or unparseable."""
    try:
        parsed = datetime.fromisoformat(timestamp)
    except (TypeError, ValueError):
        return None
    return (parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)).timestamp()


def issue_time(run_started: str, ts: int | None) -> str | None:
    """The ISO time an issue was logged: the run start plus the issue's `ts` milliseconds."""
    start = _epoch(run_started)
    if ts is None or start is None:
        return None
    return datetime.fromtimestamp(start + ts / 1000, timezone.utc).isoformat()


FTS_MAX_GROWTH = 0.15


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


SCHEMA = """
CREATE TABLE schema_info (version INTEGER NOT NULL);
CREATE TABLE run (
    run_id INTEGER PRIMARY KEY,
    task_name TEXT,
    task_type TEXT,
    started TEXT,
    finished TEXT,
    tool_version TEXT,
    locale_at_run TEXT,
    config_json TEXT,
    mapping_total_records INTEGER,
    report_title_json TEXT,  -- {"key", "params"} or {"text"}, so the title can be re-translated
    iteration_identifier TEXT,  -- the iteration folder name, as configured
    tenant_id TEXT,  -- the configured tenant (the central tenant in an ECS project)
    ecs_tenant_id TEXT,  -- the data tenant of an ECS project, empty otherwise
    status TEXT NOT NULL DEFAULT 'running'  -- running, completed, failed or interrupted
);
CREATE TABLE report_stat (
    run_id INTEGER NOT NULL REFERENCES run(run_id),
    section_id TEXT NOT NULL,
    measure_key TEXT NOT NULL,
    params_json TEXT NOT NULL DEFAULT '{}',
    translated INTEGER NOT NULL DEFAULT 1,  -- 0 literal, 1 key, 2 composed parts
    count INTEGER NOT NULL,
    code_id INTEGER REFERENCES issue_code(code_id),  -- set if counted by an issue code
    PRIMARY KEY (run_id, section_id, measure_key, params_json)
);
CREATE TABLE report_stat_code (
    -- The issue codes that a counter counts. One counter can be tied to many codes, for
    -- example the failed records counter of a task to each record_failed code it logged.
    run_id INTEGER NOT NULL,
    section_id TEXT NOT NULL,
    measure_key TEXT NOT NULL,
    params_json TEXT NOT NULL DEFAULT '{}',
    code_id INTEGER NOT NULL REFERENCES issue_code(code_id),
    PRIMARY KEY (run_id, section_id, measure_key, params_json, code_id),
    FOREIGN KEY (run_id, section_id, measure_key, params_json)
        REFERENCES report_stat (run_id, section_id, measure_key, params_json)
) WITHOUT ROWID;
CREATE TABLE mapping_stat (
    run_id INTEGER NOT NULL REFERENCES run(run_id),
    side TEXT NOT NULL,  -- 'folio' or 'legacy'
    field_name TEXT NOT NULL,
    present INTEGER,  -- legacy side only: records where the field was present
    mapped INTEGER NOT NULL,  -- records where the field was mapped
    PRIMARY KEY (run_id, side, field_name)
);
CREATE TABLE reference_content (
    sha256 TEXT PRIMARY KEY,
    content BLOB NOT NULL  -- zlib-compressed bytes of the file, as it was read
);
CREATE TABLE reference_file (
    ref_pk INTEGER PRIMARY KEY,
    run_id INTEGER NOT NULL REFERENCES run(run_id),
    role TEXT NOT NULL,  -- what the file was used for, e.g. a FOLIO property or 'mapping'
    path TEXT NOT NULL,
    sha256 TEXT NOT NULL REFERENCES reference_content(sha256),
    size INTEGER NOT NULL,
    format TEXT,  -- 'tsv' or 'json'
    header_json TEXT,
    captured_at TEXT,
    UNIQUE (run_id, role, path)
);
CREATE TABLE reference_row (
    ref_pk INTEGER NOT NULL REFERENCES reference_file(ref_pk),
    row_index INTEGER NOT NULL,
    row_json TEXT NOT NULL,
    PRIMARY KEY (ref_pk, row_index)
);
CREATE TABLE legacy_record (
    record_pk INTEGER PRIMARY KEY,
    run_id INTEGER NOT NULL REFERENCES run(run_id),
    record_id TEXT,
    record_id_kind TEXT,
    source_file TEXT,
    source_index INTEGER,
    format TEXT,
    payload BLOB,
    payload_encoding TEXT NOT NULL DEFAULT 'raw' CHECK (payload_encoding IN ('raw', 'zlib')),
    payload_hash TEXT,
    masked INTEGER NOT NULL DEFAULT 0,
    mask_note TEXT,
    UNIQUE (run_id, source_file, source_index)
);
CREATE TABLE record_outcome (
    run_id INTEGER NOT NULL REFERENCES run(run_id),
    source_file TEXT NOT NULL,
    source_index INTEGER NOT NULL,
    legacy_id TEXT,
    outcome TEXT NOT NULL CHECK (outcome IN ('created', 'failed', 'merged')),
    folio_id TEXT,
    hrid TEXT,
    PRIMARY KEY (run_id, source_file, source_index)
);
CREATE TABLE record_legacy_id (
    run_id INTEGER NOT NULL REFERENCES run(run_id),
    source_file TEXT NOT NULL,
    source_index INTEGER NOT NULL,
    position INTEGER NOT NULL,
    legacy_id TEXT NOT NULL,
    PRIMARY KEY (run_id, source_file, source_index, position)
) WITHOUT ROWID;
CREATE TABLE issue_code (
    code_id INTEGER PRIMARY KEY,
    code TEXT NOT NULL UNIQUE,
    category TEXT NOT NULL,
    severity TEXT NOT NULL,
    message_key TEXT NOT NULL
);
CREATE TABLE issue_group (
    group_id INTEGER PRIMARY KEY,
    run_id INTEGER NOT NULL REFERENCES run(run_id),
    code_id INTEGER REFERENCES issue_code(code_id),  -- NULL for issues logged without a code
    issue_type TEXT NOT NULL,
    message_key TEXT,  -- set for issues without a code, which group by message and params
    identity_json TEXT NOT NULL,  -- the identity params of a coded issue, or all params
    issue_count INTEGER NOT NULL,
    record_count INTEGER NOT NULL,
    samples_json TEXT NOT NULL,  -- [[legacy_value, count], ...] most common first
    first_issue_id INTEGER NOT NULL
);
CREATE TABLE data_issue (
    id INTEGER PRIMARY KEY,
    run_id INTEGER NOT NULL REFERENCES run(run_id),
    record_pk INTEGER REFERENCES legacy_record(record_pk),
    record_id TEXT,
    record_id_kind TEXT,
    record_id_raw TEXT,
    issue_type TEXT NOT NULL,
    message_key TEXT,
    params_json TEXT,
    translated INTEGER NOT NULL DEFAULT 0,
    legacy_value TEXT,
    location_kind TEXT,
    location_path TEXT,
    ts INTEGER,
    code_id INTEGER REFERENCES issue_code(code_id),
    group_id INTEGER REFERENCES issue_group(group_id)
);
"""

# Built when the run is finalized, so inserts during the run do not maintain them
INDEXES = """
CREATE INDEX ix_data_issue_msg ON data_issue (run_id, issue_type, message_key);
CREATE INDEX ix_data_issue_code ON data_issue (run_id, code_id);
CREATE INDEX ix_data_issue_group ON data_issue (group_id);
CREATE INDEX ix_data_issue_type ON data_issue (run_id, issue_type);
CREATE INDEX ix_legacy_record_file ON legacy_record (run_id, source_file);
CREATE INDEX ix_data_issue_record ON data_issue (record_pk);
CREATE INDEX ix_data_issue_record_id ON data_issue (run_id, record_id);
CREATE INDEX ix_legacy_record_id ON legacy_record (run_id, record_id, record_id_kind);
CREATE INDEX ix_record_legacy_id ON record_legacy_id (run_id, legacy_id);
CREATE INDEX ix_report_stat_section ON report_stat (run_id, section_id);
CREATE INDEX ix_report_stat_code_code ON report_stat_code (code_id);
CREATE INDEX ix_record_outcome_legacy_id ON record_outcome (run_id, legacy_id);
"""


@dataclass
class RecordRef:
    """A normalized reference to a legacy record as passed to the data issues log."""

    ids: list = field(default_factory=list)
    kind: str = "none"
    raw: str = ""

    @property
    def primary(self) -> str:
        return self.ids[0] if self.ids else ""


def normalize_record_ref(value: Any) -> RecordRef:
    """Normalize the many shapes of "index or id" into a RecordRef.

    Lists and tuples become their non-empty members (a list of only ints is row numbers),
    list-repr strings are unpacked, ints are row numbers, and empty values are "none".
    """
    if value is None or value == "" or value == [] or value == ():
        return RecordRef([], "none", "")
    raw = value if isinstance(value, str) else repr(value)
    if isinstance(value, bool):
        return RecordRef([str(value)], "legacy_id", raw)
    if isinstance(value, int):
        return RecordRef([str(value)], "row_number", raw)
    if isinstance(value, (list, tuple)):
        return _record_ref_of_sequence(value, raw)
    text = str(value)
    stripped = text.strip()
    if ref := _record_ref_of_list_text(stripped, raw):
        return ref
    if stripped.isdigit() and not stripped.startswith("0"):
        return RecordRef([stripped], "legacy_id", raw)
    return RecordRef([text], "legacy_id", raw)


def _record_ref_of_sequence(value: list | tuple, raw: str) -> RecordRef:
    """A list or tuple of ids: row numbers if every member is an int, else legacy ids."""
    members = [v for v in value if v not in (None, "")]
    ids = [str(v) for v in members]
    if members and all(isinstance(v, int) and not isinstance(v, bool) for v in members):
        return RecordRef(ids, "row_number", raw)
    return RecordRef(ids, "legacy_id" if ids else "none", raw)


def _record_ref_of_list_text(stripped: str, raw: str) -> RecordRef | None:
    """The ids of text that looks like a list, such as "['a', 'b']"; None if it is not one."""
    if not (stripped.startswith("[") and stripped.endswith("]")):
        return None
    try:
        parsed = ast.literal_eval(stripped)
    except (ValueError, SyntaxError):
        return None
    if not isinstance(parsed, (list, tuple)) or not all(
        isinstance(p, (str, int, float)) for p in parsed
    ):
        return None
    ids = [str(p) for p in parsed if p != ""]
    return RecordRef(ids, "legacy_id" if ids else "none", raw)


MAPPING_REF = "mapping_ref"


class ReferenceRows(list):
    """Rows of a reference file, remembering the role they were captured under.

    The role is the one stored in reference_file.role and a row's position is its
    reference_row.row_index, so a count can be tied back to the row that produced it.
    Slicing or copying into a plain list drops the role, and with it the link.
    """

    def __init__(self, rows, role: str):
        super().__init__(rows)
        self.role = role


def mapping_ref_json(role: str | None, key: list, row: int) -> str | None:
    """The params_json that links a report count to a row of a captured mapping file.

    The params hold one entry, ``mapping_ref``, with ``role`` (reference_file.role of the
    file), ``key`` (the row's legacy key values, one per key column in column order) and
    ``row`` (reference_row.row_index). Returns None when the file has no role.
    """
    if not role:
        return None
    ref = {"role": role, "key": [str(v) for v in key], "row": row}
    return json.dumps({MAPPING_REF: ref}, sort_keys=True)


PINNED_LOCALE = "@locale"


def _stored_params(translated: Any) -> dict:
    """The params of a TranslatedStr, plus the locale its call pinned, if any."""
    params = dict(getattr(translated, "params", None) or {})
    pinned = getattr(translated, "locale", None)
    if pinned:
        params[PINNED_LOCALE] = pinned
    return params


def describe_text(value: Any) -> tuple:
    """Return (key_or_text, params_json, translated) for a measure or issue message.

    translated is 1 for a TranslatedStr (key + params), 2 for a ComposedStr and 0 for
    plain text, which is stored as is. For a ComposedStr the params_json holds its parts,
    each a translation key or literal text, and the first value is only the translation
    keys of the parts joined with " + ". It holds no record data and no translated
    text, so it is locale-neutral, needs no masking and still groups like messages.
    """
    parts = getattr(value, "parts", None)
    key = getattr(value, "key", None)
    if key:
        params = _stored_params(value)
        return key, json.dumps(params, sort_keys=True, default=str) if params else None, 1
    if parts is not None:
        encoded = [
            {"key": p.key, "params": _stored_params(p)}
            if getattr(p, "key", None)
            else {"text": str(p)}
            for p in parts
        ]
        keys = " + ".join(str(p["key"]) for p in encoded if "key" in p)
        return keys, json.dumps({"parts": encoded}, sort_keys=True, default=str), 2
    return str(value), None, 0


def _measure_stat_rows(
    run_id: int | None,
    section_id: str,
    measure: Any,
    count: int,
    code_id: int | None,
    section_links: dict,
) -> tuple:
    """Return (stored key, report_stat rows) of one measure of the in-memory report.

    A plain-text measure with links gets one row per link, with the link as its params_json,
    plus a row with the rest of the count if some of it had no link. Links that add up to
    more than the count are ignored, so the total of the measure never changes.
    """
    text, params_json, translated = describe_text(measure)
    if not translated and measure in (None, ""):
        # A blank key reads as EMPTY in the live report
        params_json = json.dumps({"falsy": True})
    rows = []
    linked = None if translated else section_links.get(measure)
    if linked and sum(linked.values()) <= count:
        for link_params, linked_count in linked.items():
            rows.append((run_id, section_id, text, link_params, 0, linked_count, code_id))
        count -= sum(linked.values())
        if not count:
            return text, rows
    rows.append((run_id, section_id, text, params_json or "{}", translated, count, code_id))
    return text, rows


def _issue_group_key(
    names: Any,
    code_id: int | None,
    issue_type: str,
    message_key: str | None,
    params_json: str | None,
) -> tuple:
    """The group an issue belongs to.

    An issue with a code whose identity params are known groups by the code and the values of
    those params. Any other issue groups by type, message key and params.
    """
    if code_id is not None and names is not None:
        params = json.loads(params_json) if params_json else {}
        identity = json.dumps({n: params.get(n) for n in names}, sort_keys=True)
        return (code_id, issue_type, None, identity)
    return (code_id, issue_type, message_key, params_json or "{}")


MIN_SUBSTRING_MASK = 3


def _mask_text(text: str, original: str) -> str:
    """Mask a value in literal text, only where it stands alone (not inside a longer token).

    Values shorter than MIN_SUBSTRING_MASK characters are never masked inside text, since
    they would corrupt unrelated words and numbers. The whole text is masked if it is the value.
    """
    if text == original:
        return MASK_TOKEN
    if len(original) < MIN_SUBSTRING_MASK:
        return text
    return re.sub(rf"(?<!\w){re.escape(original)}(?!\w)", MASK_TOKEN, text)


def _mask_values(value: Any, original: str) -> Any:
    """Replace a param value that is the masked value, wherever it sits in decoded params.

    Only whole values are replaced, never part of a longer value. Keys are left alone, so the
    structure stays valid and the message stays translatable.
    """
    if isinstance(value, dict):
        return {
            k: v if k == PINNED_LOCALE else _mask_values(v, original) for k, v in value.items()
        }
    if isinstance(value, (list, tuple)):
        return [_mask_values(v, original) for v in value]
    if value is not None and str(value) == original:
        return MASK_TOKEN
    return value


def _mask_decoded_params(decoded: Any, translated: int, original: str) -> Any:
    """Mask the decoded params of a message; a composed message is masked part by part."""
    if translated == 2 and isinstance(decoded, dict) and "parts" in decoded:
        # Mask only the text and param values of each part, never its key
        return {
            "parts": [
                {"key": p["key"], "params": _mask_values(p.get("params") or {}, original)}
                if "key" in p
                else {"text": _mask_text(p["text"], original)}
                for p in decoded["parts"]
            ]
        }
    return _mask_values(decoded, original)


def _mask_message(text: str, params_json: str | None, translated: int, original: str) -> tuple:
    """Mask a value in a message without touching its translation key or JSON structure.

    A translation key (translated == 1) is never edited. Params are decoded and a param whose
    whole value is the masked value is replaced; the result is encoded again. Plain text
    (translated == 0) and the literal parts of a composed message are masked where the value
    stands alone. The stored key of a composed message holds only translation keys, so it is
    not edited.
    """
    if translated == 0 and text:
        text = _mask_text(text, original)
    if params_json:
        try:
            decoded = json.loads(params_json)
        except ValueError:
            return (_mask_text(text, original) if translated == 0 else text), MASK_TOKEN
        decoded = _mask_decoded_params(decoded, translated, original)
        params_json = json.dumps(decoded, sort_keys=True, default=str)
    return text, params_json


class _FieldCursor:
    """The MARC field being processed by iter_fields, set once per record.

    The occurrence of the field among the fields with its tag is found only when an issue
    asks for it, so iterating a record costs one attribute assignment per field.
    """

    __slots__ = ("record", "field")

    def __init__(self, record: Any):
        self.record = record
        self.field: Any = None

    def occurrence(self) -> int:
        """The zero-based index of the current field among the record's fields with its tag."""
        current = self.field
        same_tag = (f for f in self.record if f.tag == current.tag)
        return next((i for i, f in enumerate(same_tag) if f is current), 0)

    def position(self) -> tuple | None:
        """(tag, occurrence) of the current field, or None before the first field."""
        if self.field is None:
            return None
        return self.field.tag, self.occurrence()


class ReportStore:
    """Owns the SQLite connection and buffers writes for one task run."""

    def __init__(self, db_path: Path):
        self.db_path = Path(db_path)
        if not self.db_path.parent.is_dir():
            raise FileNotFoundError(
                f"Report database folder does not exist: {self.db_path.parent}"
            )
        # The record and field being processed are context, not store state: a task running
        # records concurrently must not see another record's id. Each store has its own
        # variables, so two stores do not share them, and a value a child task sets never
        # reaches its parent.
        self._record_var: ContextVar[dict | None] = ContextVar("report_record", default=None)
        self._field_var: ContextVar[_FieldCursor | None] = ContextVar("report_field", default=None)
        self._remove_existing()
        self.conn = sqlite3.connect(self.db_path)
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=NORMAL")
        self.conn.executescript(SCHEMA)
        self.conn.execute("INSERT INTO schema_info (version) VALUES (?)", (SCHEMA_VERSION,))
        self.conn.commit()
        self.run_id: int | None = None
        self._run_started_epoch = time.time()
        self._issue_buffer: list = []
        self._outcome_buffer: dict = {}
        # {record_pk: (record_id, record_id_kind)} of rows written before their legacy id was
        # known, applied by flush in one batch
        self._record_id_updates: dict[int, tuple] = {}
        # {(source_file, source_index): [real ids in source order]} of the records with more
        # than one id, written to record_legacy_id by flush
        self._legacy_id_buffer: dict[tuple, list] = {}
        self._code_ids: dict[str, int] = {}
        self._capture_records = True
        self.build_search_index = False
        # Whether an info issue stores the legacy record data, see ReportDatabase
        self.capture_info_issue_records = True
        self._mask_fields: list[str] = []
        self._reports: list = []
        self.closed = False
        self.disabled = False
        self._failures = 0

    @property
    def _current(self) -> dict | None:
        return self._record_var.get()

    @_current.setter
    def _current(self, value: dict | None):
        self._record_var.set(value)

    @property
    def current_field(self) -> tuple | None:
        """(tag, occurrence) of the MARC field being processed by iter_fields, or None."""
        cursor = self._field_var.get()
        return None if cursor is None else cursor.position()

    @property
    def _field_cursor(self) -> _FieldCursor | None:
        return self._field_var.get()

    @_field_cursor.setter
    def _field_cursor(self, cursor: _FieldCursor | None):
        self._field_var.set(cursor)

    def note_success(self):
        """A write worked: the failures that count towards disabling the store are consecutive."""
        self._failures = 0

    def note_failure(self, what: str, error: Exception):
        """Count a failed write. Warn on the first one, and disable the store after a run of them.

        Reporting must not stop a migration, so a failing database is not raised. But a
        database that keeps failing (a full disk, a lost file) would otherwise warn on every
        issue and fill the buffer. After MAX_CONSECUTIVE_FAILURES in a row the store stops
        taking writes; the migration, its logs and its markdown report carry on.
        """
        self._failures += 1
        if self._failures == 1:
            logger.warning(
                "Could not store %s: %s. The report database is disabled after %s failures in a"
                " row.",
                what,
                error,
                MAX_CONSECUTIVE_FAILURES,
            )
        if self._failures >= MAX_CONSECUTIVE_FAILURES and not self.disabled:
            self.disabled = True
            self._issue_buffer.clear()
            self._outcome_buffer.clear()
            self._record_id_updates.clear()
            self._legacy_id_buffer.clear()
            logger.error(
                "The report database %s is disabled after %s failed writes in a row (last: %s)."
                " Data issues from here on are in the log only, and the database is incomplete.",
                self.db_path,
                self._failures,
                error,
            )

    def register_report(self, report):
        """Track a MigrationReport so its stats are written when the run is finalized.

        It also becomes the report that issue counts go to (see track_report).
        """
        if not any(r is report for r in self._reports):
            self._reports.append(report)
        track_report(report)

    def unregister_report(self, report):
        """Stop tracking a MigrationReport that a later one has replaced."""
        self._reports = [r for r in self._reports if r is not report]
        untrack_report(report)

    def finalize(self, finished: str, status: str = "completed"):
        """Write the stats of all registered reports, finish the run and close.

        status is how the run ended: completed, failed or interrupted.
        """
        if self.closed:
            return
        for report in self._reports:
            self.write_report_stats(report.report, report.links, report.codes, report.code_links)
        self.finish_run(finished, status)
        self.close()

    def _remove_existing(self):
        for suffix in ("", "-wal", "-shm"):
            Path(str(self.db_path) + suffix).unlink(missing_ok=True)

    def start_run(
        self,
        task_name: str,
        task_type: str = "",
        started: str = "",
        tool_version: str = "",
        locale: str = "",
        config: dict | None = None,
        iteration_identifier: str = "",
        tenant_id: str = "",
        ecs_tenant_id: str = "",
    ) -> int:
        cur = self.conn.execute(
            "INSERT INTO run (task_name, task_type, started, tool_version, locale_at_run,"
            " config_json, iteration_identifier, tenant_id, ecs_tenant_id, status)"
            " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'running')",
            (
                task_name,
                task_type,
                started or _now(),
                tool_version or installed_tool_version(),
                locale,
                json.dumps(scrub_secrets(config), default=str) if config is not None else None,
                iteration_identifier,
                tenant_id,
                ecs_tenant_id,
            ),
        )
        self.conn.commit()
        run_id = cur.lastrowid
        if run_id is None:
            raise sqlite3.DatabaseError("Could not create the run row")
        self.run_id = run_id
        self._run_started_epoch = _epoch(started) or time.time()
        self.write_status_file()
        return run_id

    def status_path(self) -> Path:
        """The small status file next to the database: ``<database name>.status.json``."""
        return self.db_path.with_suffix(".status.json")

    def write_status_file(self):
        """Write run id, task, status, started and finished next to the database.

        Lets a catalog show the status of a run without opening the database. Written when
        the run starts and again when it ends. A failure to write it never stops the run.
        """
        if self.run_id is None:
            return
        try:
            run = self.conn.execute(
                "SELECT task_name, status, started, finished FROM run WHERE run_id = ?",
                (self.run_id,),
            ).fetchone()
            target = self.status_path()
            temp = target.with_suffix(".json.tmp")
            temp.write_text(
                json.dumps(
                    {
                        "schema_version": SCHEMA_VERSION,
                        "database": self.db_path.name,
                        "task_name": run[0],
                        "status": run[1],
                        "started": run[2],
                        "finished": run[3],
                    },
                    indent=2,
                ),
                encoding="utf-8",
            )
            temp.replace(target)
        except (OSError, sqlite3.Error) as ex:
            logger.debug("Could not write the status file: %s", ex)

    def finish_run(self, finished: str, status: str = "completed"):
        if status not in RUN_STATUSES:
            raise ValueError(f"Unknown run status: {status}")
        self.flush()
        self.conn.execute(
            "UPDATE run SET finished = ?, status = ? WHERE run_id = ?",
            (finished or _now(), status, self.run_id),
        )
        self.conn.commit()
        self.write_status_file()

    def write_report_stats(
        self,
        report: dict,
        links: dict | None = None,
        codes: dict | None = None,
        code_links: dict | None = None,
    ):
        """Persist an in-memory MigrationReport.report dict as report_stat rows.

        links is MigrationReport.links: {section: {measure: {params_json: count}}}. A
        plain-text measure with links is written as one row per link, with the link as
        its params_json, plus a row with the remaining count if some of it had no link.
        The rendered text and the total count of the measure do not change.

        codes is MigrationReport.codes: {(section, measure): issue code}. It sets code_id on
        the rows of those measures.

        code_links is MigrationReport.code_links: {(section, measure): {issue codes}}. Each
        code is written to report_stat_code for every row of that measure.
        """
        rows = []
        measure_of = {}  # (section_id, stored key) -> the measure in the in-memory report
        for section_id, measures in report.items():
            section_links = (links or {}).get(section_id, {})
            for measure, count in measures.items():
                if measure == "blurb_id":
                    continue
                code_id = self._code_id_by_name((codes or {}).get((section_id, measure)))
                text, measure_rows = _measure_stat_rows(
                    self.run_id, section_id, measure, count, code_id, section_links
                )
                measure_of[(section_id, text)] = measure
                rows += measure_rows
        link_rows = self._stat_code_rows(rows, measure_of, code_links or {})
        if logger.isEnabledFor(logging.DEBUG):
            for row in rows:
                if not row[4]:
                    logger.debug("Untranslated report measure in %s: %r", row[1], row[2])
        self.conn.executemany(
            "INSERT INTO report_stat (run_id, section_id, measure_key, params_json,"
            " translated, count, code_id) VALUES (?, ?, ?, ?, ?, ?, ?)"
            " ON CONFLICT (run_id, section_id, measure_key, params_json)"
            " DO UPDATE SET count = count + excluded.count,"
            " code_id = coalesce(excluded.code_id, code_id)",
            rows,
        )
        self.conn.executemany(
            "INSERT OR IGNORE INTO report_stat_code"
            " (run_id, section_id, measure_key, params_json, code_id) VALUES (?, ?, ?, ?, ?)",
            link_rows,
        )
        self.conn.commit()

    def _stat_code_rows(self, rows: list, measure_of: dict, code_links: dict) -> list:
        """The report_stat_code rows: each code of a measure for every stat row of it."""
        link_rows = []
        for row in rows:
            for code in code_links.get((row[1], measure_of[(row[1], row[2])]), ()):
                link_rows.append((row[0], row[1], row[2], row[3], self._code_id_by_name(code)))
        return link_rows

    def set_report_title(self, title: Any):
        """Remember the report title as a translation key so it can be re-rendered."""
        text, params_json, translated = describe_text(title)
        if translated == 1:
            data = {"key": text, "params": json.loads(params_json) if params_json else {}}
        else:
            data = {"text": text}
        self.conn.execute(
            "UPDATE run SET report_title_json = ? WHERE run_id = ?",
            (json.dumps(data, default=str), self.run_id),
        )
        self.conn.commit()

    def write_mapping_stats(self, total_records: int, folio_fields: dict, legacy_fields: dict):
        """Persist the mapped FOLIO and legacy field counts of the mapping report.

        folio_fields maps a FOLIO property to [mapped]; legacy_fields maps a legacy field
        to [present, mapped]. Replaces any rows written earlier in the run.
        """
        rows = [(self.run_id, "folio", name, None, int(v[0])) for name, v in folio_fields.items()]
        rows += [
            (self.run_id, "legacy", name, int(v[0]), int(v[1]))
            for name, v in legacy_fields.items()
        ]
        self.conn.execute("DELETE FROM mapping_stat WHERE run_id = ?", (self.run_id,))
        self.conn.executemany(
            "INSERT INTO mapping_stat (run_id, side, field_name, present, mapped)"
            " VALUES (?, ?, ?, ?, ?)",
            rows,
        )
        self.conn.execute(
            "UPDATE run SET mapping_total_records = ? WHERE run_id = ?",
            (total_records, self.run_id),
        )
        self.conn.commit()

    def capture_reference_file(
        self, role: str, path: Path, rows: list[dict] | None = None, captured_at: str = ""
    ):
        """Snapshot a reference data file as it was when the task used it.

        The raw bytes are stored once per distinct content (compressed). For delimited
        files, pass the parsed rows to make the content queryable.
        """
        path = Path(path)
        data = path.read_bytes()
        digest = hashlib.sha256(data).hexdigest()
        header = list(rows[0].keys()) if rows else None
        self.conn.execute(
            "INSERT OR IGNORE INTO reference_content (sha256, content) VALUES (?, ?)",
            (digest, zlib.compress(data)),
        )
        self.conn.execute(
            "DELETE FROM reference_row WHERE ref_pk IN"
            " (SELECT ref_pk FROM reference_file WHERE run_id = ? AND role = ? AND path = ?)",
            (self.run_id, role, str(path)),
        )
        self.conn.execute(
            "INSERT OR REPLACE INTO reference_file (run_id, role, path, sha256, size, format,"
            " header_json, captured_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (
                self.run_id,
                role,
                str(path),
                digest,
                len(data),
                "tsv" if rows is not None else path.suffix.lstrip(".").lower(),
                json.dumps(header) if header is not None else None,
                captured_at,
            ),
        )
        if rows:
            ref_pk = self.conn.execute(
                "SELECT ref_pk FROM reference_file WHERE run_id = ? AND role = ? AND path = ?",
                (self.run_id, role, str(path)),
            ).fetchone()[0]
            self.conn.executemany(
                "INSERT INTO reference_row (ref_pk, row_index, row_json) VALUES (?, ?, ?)",
                [(ref_pk, i, json.dumps(row)) for i, row in enumerate(rows)],
            )
        self.conn.commit()

    def configure_privacy(self, capture_legacy_records: bool = True, mask_fields=()):
        """Set whether legacy records are stored and which fields are masked."""
        self._capture_records = capture_legacy_records
        self._mask_fields = [f.strip() for f in mask_fields if f and f.strip()]

    def _mask_payload(self, payload: Any, fmt: str) -> tuple[Any, bool]:
        """Return the payload with masked fields replaced, and whether anything was masked.

        If masking is configured but cannot be applied, the payload is dropped rather
        than stored unmasked.
        """
        if payload is None or not self._mask_fields:
            return payload, False
        try:
            if fmt == "marc":
                return _mask_marc(payload, self._mask_fields), True
            if fmt in ("json", "tsv", "csv"):
                return _mask_json(payload, self._mask_fields), True
        except Exception:
            logger.warning("Could not mask legacy record; it will not be stored")
        return None, True

    def _masked_values(self, cur: dict) -> set:
        """The values of the masked fields of the current record, found once per record.

        Used to mask a data issue's legacy value by what it is when the issue names no field.
        """
        if cur.get("masked_values") is None:
            values: set = set()
            try:
                payload = cur["getter"]() if cur["getter"] else None
                if payload is not None:
                    if cur["format"] == "marc":
                        values = _marc_values(payload, self._mask_fields)
                    else:
                        values = _json_values(payload, self._mask_fields)
            except Exception:
                logger.debug("Could not read the masked values of a record", exc_info=True)
            cur["masked_values"] = values
        return cur["masked_values"]

    def _is_masked_location(self, kind: str | None, path: str | None) -> bool:
        if not self._mask_fields or not kind or not path:
            return False
        if kind == "column":
            return path in self._mask_fields
        tag, sub = _split_marc_path(path)
        return tag in self._mask_fields or (
            sub is not None and f"{tag}${sub}" in self._mask_fields
        )

    def set_current_record(
        self,
        record_id: Any,
        source_file: str = "",
        source_index: int = 0,
        format: str = "",
        payload_getter: Callable[[], Any] | None = None,
        kind: str | None = None,
        synthetic_ids: Iterable[str] = (),
    ):
        """Mark the record being processed. Nothing is written until an issue is logged.

        synthetic_ids are positions standing in for an id (a row number). They match
        issues logged by position but are never recorded as the record's legacy id, or as
        one of the record's legacy ids, and rank after any real id found later.

        payload_getter is called lazily, once, when the first issue for this record
        is added, so clean records cost only this pointer assignment.
        """
        set_current_position(source_file, source_index)
        self._current = {
            "ref": None,
            "raw_id": record_id,
            "kind": kind,
            "source_file": source_file,
            "source_index": source_index,
            "format": format,
            "getter": payload_getter,
            "pk": None,
            "payload_stored": False,
            "synthetic": set(synthetic_ids),
            "order": list(dict.fromkeys(synthetic_ids)),
        }

    def record_outcome(self, outcome: str, folio_id: str | None = None, hrid: str | None = None):
        """Record what happened to the current record: created, failed or merged.

        Buffered and written with the issues, so it adds no commit per record. A record that
        gets a second outcome (failed after it was counted as created) keeps the last one.
        Does nothing if there is no current record.
        """
        cur = self._current
        if cur is None:
            return
        if outcome not in OUTCOMES:
            raise ValueError(f"Unknown record outcome: {outcome}")
        ids = self._current_ref(cur).ids
        # Real ids come before synthetic ones, so the first id is real if any is
        legacy_id = ids[0] if ids and ids[0] not in cur["synthetic"] else None
        self._buffer_legacy_ids(cur)
        self._outcome_buffer[(cur["source_file"], cur["source_index"])] = (
            self.run_id,
            cur["source_file"],
            cur["source_index"],
            legacy_id,
            outcome,
            folio_id,
            hrid,
        )
        if len(self._outcome_buffer) >= ISSUE_FLUSH_SIZE or (
            len(self._legacy_id_buffer) >= ISSUE_FLUSH_SIZE
        ):
            self.flush()

    def _buffer_legacy_ids(self, cur: dict):
        """Queue the real ids of a record that has more than one, in source order.

        Written to record_legacy_id by flush. A record with one id (or none) writes nothing,
        and synthetic ids (positions) are never stored. A later call for the same record
        replaces the earlier one.
        """
        ref = self._current_ref(cur)
        real = [i for i in ref.ids if i not in cur["synthetic"]]
        if len(real) < 2 or not cur["source_file"]:
            return
        self._legacy_id_buffer[(cur["source_file"], cur["source_index"])] = real

    def has_current_record(self) -> bool:
        return self._current is not None

    def add_current_ids(self, ids: Any):
        """Add ids (such as the legacy id found while mapping) to the current record."""
        cur = self._current
        if cur is None:
            return
        ref = self._current_ref(cur)
        if isinstance(ids, (list, tuple)):
            # The usual shape, a list of ids: what normalize_record_ref keeps of one
            given = [str(v) for v in ids if v is not None and v != ""]
        else:
            given = normalize_record_ref(ids).ids
        # These are real ids, even when one happens to equal the row's position
        promoted = cur["synthetic"].intersection(given)
        cur["synthetic"] -= promoted
        extra = [i for i in given if i not in ref.ids]
        if not extra and not promoted:
            return
        ref.ids = self._ordered_ids(ref.ids + extra, cur["synthetic"], cur["order"])
        ref.kind = "legacy_id"
        if cur["pk"] is not None:
            # The record was written when an earlier issue was logged: give it the new ids.
            # The row is updated by the next flush, with the other records'.
            real = [i for i in ref.ids if i not in cur["synthetic"]]
            self._record_id_updates[cur["pk"]] = (real[0], ref.kind)
        self._buffer_legacy_ids(cur)
        # An outcome still waiting to be written takes the main id as well
        key = (cur["source_file"], cur["source_index"])
        buffered = self._outcome_buffer.get(key)
        if buffered is not None:
            real = [i for i in ref.ids if i not in cur["synthetic"]]
            self._outcome_buffer[key] = (
                buffered[0],
                buffered[1],
                buffered[2],
                real[0] if real else None,
                *buffered[4:],
            )

    @staticmethod
    def _ordered_ids(ids: list, synthetic: set, order: Sequence[str] = ()) -> list:
        """Real ids first, in the order given, then the synthetic ones, a "row N" label leading.

        The first real id is the record's main id. A repeated id keeps its first place.
        """
        ids = list(dict.fromkeys(ids))
        if not synthetic:
            return ids
        real = [i for i in ids if i not in synthetic]
        fake = [i for i in ids if i in synthetic]
        if len(fake) > 1:
            # Synthetic ids keep the order they were given in, so a task's own label can lead
            fake.sort(key=lambda i: (order.index(i) if i in order else len(order), i.isdigit(), i))
        return real + fake

    @staticmethod
    def _current_ref(cur: dict) -> RecordRef:
        """The normalized ref of a current record, computed on first use."""
        if cur["ref"] is None:
            ref = normalize_record_ref(cur["raw_id"])
            if cur["kind"] and ref.ids:
                ref.kind = cur["kind"]
            ref.ids = ReportStore._ordered_ids(ref.ids, cur["synthetic"], cur["order"])
            if ref.ids and not cur["kind"] and all(i in cur["synthetic"] for i in ref.ids):
                ref.kind = "row_number"
            cur["ref"] = ref
        return cur["ref"]

    def clear_current_record(self):
        self._current = None
        set_current_position(None)

    def _payload_columns(self, cur: dict) -> tuple:
        """(payload, payload_encoding, payload_hash, masked, mask_note) of a current record."""
        payload = cur["getter"]() if cur["getter"] and self._capture_records else None
        payload, masked = self._mask_payload(payload, cur["format"])
        if isinstance(payload, str):
            payload = payload.encode("utf-8")
        payload_hash = hashlib.sha256(payload).hexdigest() if payload else None
        payload, encoding = encode_payload(payload)
        note = None
        if masked:
            note = (
                "Fields masked; refer to the original data file at "
                f"{cur['source_file']}, index {cur['source_index']}"
            )
        return payload, encoding, payload_hash, int(masked), note

    def _current_record_pk(self, capture_payload: bool = True) -> int | None:
        """The legacy_record row of the current record, written on its first issue.

        capture_payload is False for an issue that does not need the legacy record data (an
        info issue, with capture_info_issue_records off). The row is then written without
        it, and the data is added when a later issue of the same record needs it.
        """
        cur = self._current
        if cur is None:
            return None
        if cur["pk"] is None:
            columns = self._payload_columns(cur) if capture_payload else _NO_PAYLOAD
            cur["payload_stored"] = capture_payload
            ids = self._current_ref(cur).ids
            row = self.conn.execute(
                _INSERT_LEGACY_RECORD,
                (
                    self.run_id,
                    ids[0] if ids else "",
                    self._current_ref(cur).kind,
                    cur["source_file"],
                    cur["source_index"],
                    cur["format"],
                    *columns,
                ),
            ).fetchone()
            cur["pk"] = row[0]
            # The insert may have updated an existing row (the same position again): its id
            # is the one just written, not one buffered for the row before
            self._record_id_updates.pop(cur["pk"], None)
        elif capture_payload and not cur["payload_stored"]:
            # The record's earlier issues were all info: store its data now
            cur["payload_stored"] = True
            self.conn.execute(
                "UPDATE legacy_record SET payload = ?, payload_encoding = ?, payload_hash = ?,"
                " masked = ?, mask_note = ? WHERE record_pk = ?",
                (*self._payload_columns(cur), cur["pk"]),
            )
        return cur["pk"]

    def add_issue(
        self,
        issue_type: str,
        record: Any,
        message: Any,
        legacy_value: Any,
        location_kind: str | None = None,
        location_path: str | None = None,
        issue_code: Any = None,
    ):
        capture_payload = (
            self.capture_info_issue_records or issue_code is None or issue_code.severity != "info"
        )
        ref, record_pk = self._resolve_issue_record(record, capture_payload)
        text, params_json, translated = describe_text(message)
        original = None if legacy_value is None else str(legacy_value)
        if self._masks_issue_value(original, location_kind, location_path):
            if original:
                text, params_json = _mask_message(text, params_json, translated, original)
            legacy_value = MASK_TOKEN
        self._issue_buffer.append(
            (
                self.run_id,
                record_pk,
                ref.primary,
                ref.kind,
                ref.raw if ref.raw != ref.primary else None,
                issue_type,
                text,
                params_json,
                translated,
                None if legacy_value is None else str(legacy_value),
                location_kind,
                location_path,
                int((time.time() - self._run_started_epoch) * 1000),
                self._code_id(issue_code),
            )
        )
        if len(self._issue_buffer) >= ISSUE_FLUSH_SIZE:
            self.flush()

    def _resolve_issue_record(self, record: Any, capture_payload: bool = True) -> tuple:
        """Return (RecordRef, record_pk) of the record an issue is about.

        An issue that only has a position gets the current record's best id, and an issue
        about the current record is tied to its legacy_record row.
        """
        ref = normalize_record_ref(record)
        record_pk = None
        current_ref = None
        if self._current is not None:
            current_ref = self._current_ref(self._current)
            current_ids = set(current_ref.ids)
            synthetic = self._current["synthetic"]
            if not ref.ids or set(ref.ids) <= synthetic:
                # Only a position was given: use the record's best id instead
                ref = current_ref
            if set(ref.ids) & current_ids or current_ref.kind == "file_index":
                record_pk = self._current_record_pk(capture_payload)
        return ref, record_pk

    def _masks_issue_value(
        self, original: str | None, location_kind: str | None, location_path: str | None
    ) -> bool:
        """Whether the legacy value of an issue must be masked: by its location or its value."""
        if self._is_masked_location(location_kind, location_path):
            return True
        return bool(
            original
            and self._mask_fields
            and self._current is not None
            and original in self._masked_values(self._current)
        )

    def _code_id_by_name(self, code: str | None) -> int | None:
        """The code_id of an issue code given by its name."""
        if code is None:
            return None
        return self._code_id(issue_codes.get_code(code))

    def _code_id(self, issue_code: Any) -> int | None:
        """The code_id of an issue code in this file, adding it on first use."""
        if issue_code is None:
            return None
        code_id = self._code_ids.get(issue_code.code)
        if code_id is None:
            cursor = self.conn.execute(
                "INSERT INTO issue_code (code, category, severity, message_key)"
                " VALUES (?, ?, ?, ?)",
                (
                    issue_code.code,
                    issue_code.category,
                    issue_code.severity,
                    issue_code.message_key,
                ),
            )
            code_id = cursor.lastrowid or 0  # always set after an INSERT
            self._code_ids[issue_code.code] = code_id
        return code_id

    def flush(self):
        if self._record_id_updates:
            self.conn.executemany(
                "UPDATE legacy_record SET record_id = ?, record_id_kind = ? WHERE record_pk = ?",
                [(rid, kind, pk) for pk, (rid, kind) in self._record_id_updates.items()],
            )
            self._record_id_updates.clear()
        if self._issue_buffer:
            if logger.isEnabledFor(logging.DEBUG):
                for text in {r[6] for r in self._issue_buffer if not r[8]}:
                    logger.debug("Untranslated data issue message: %r", text)
            self.conn.executemany(
                "INSERT INTO data_issue (run_id, record_pk, record_id, record_id_kind,"
                " record_id_raw, issue_type, message_key, params_json, translated,"
                " legacy_value, location_kind, location_path, ts, code_id)"
                " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                self._issue_buffer,
            )
            self._issue_buffer.clear()
        if self._outcome_buffer:
            self.conn.executemany(
                "INSERT INTO record_outcome (run_id, source_file, source_index, legacy_id,"
                " outcome, folio_id, hrid) VALUES (?, ?, ?, ?, ?, ?, ?)"
                " ON CONFLICT (run_id, source_file, source_index) DO UPDATE SET"
                " legacy_id = excluded.legacy_id, outcome = excluded.outcome,"
                " folio_id = coalesce(excluded.folio_id, folio_id),"
                " hrid = coalesce(excluded.hrid, hrid)",
                list(self._outcome_buffer.values()),
            )
            self._outcome_buffer.clear()
        if self._legacy_id_buffer:
            # A record seen again with fewer ids must not keep the old trailing rows
            self.conn.executemany(
                "DELETE FROM record_legacy_id WHERE run_id = ? AND source_file = ?"
                " AND source_index = ? AND position >= ?",
                [(self.run_id, f, i, len(ids)) for (f, i), ids in self._legacy_id_buffer.items()],
            )
            self.conn.executemany(
                "INSERT OR REPLACE INTO record_legacy_id (run_id, source_file, source_index,"
                " position, legacy_id) VALUES (?, ?, ?, ?, ?)",
                [
                    (self.run_id, f, i, pos, legacy_id)
                    for (f, i), ids in self._legacy_id_buffer.items()
                    for pos, legacy_id in enumerate(ids)
                ],
            )
            self._legacy_id_buffer.clear()
        self.conn.commit()

    def build_issue_groups(self):
        """Group the issues of the run and fill ``issue_group`` and ``data_issue.group_id``.

        Issues with a code group by the code and the values of its identity params. Issues
        without one group by type, message key and params, so they get a group as well.
        Does nothing if the groups were already built.

        Memory stays small however many issues the run has: one pass keeps only a group
        number per issue, and the record counts and sample values are counted in SQL.
        """
        if self.run_id is None or self._has_issue_groups():
            return
        keys, counts, first_ids, issue_ids, group_of = self._assign_issue_groups()
        group_ids = [
            self._insert_issue_group(key, count, first_id)
            for key, count, first_id in zip(keys, counts, first_ids, strict=True)
        ]
        self.conn.executemany(
            "UPDATE data_issue SET group_id = ? WHERE id = ?",
            ((group_ids[g], issue_id) for g, issue_id in zip(group_of, issue_ids, strict=True)),
        )
        self._fill_issue_group_tallies()
        self.conn.commit()

    def _has_issue_groups(self) -> bool:
        """Whether issue_group already has rows for this run."""
        found = self.conn.execute(
            "SELECT 1 FROM issue_group WHERE run_id = ? LIMIT 1", (self.run_id,)
        ).fetchone()
        return bool(found)

    def _assign_issue_groups(self) -> tuple:
        """Find the group of every issue of the run, in issue order.

        Returns (keys, counts, first_ids, issue_ids, group_of): the key, issue count and
        first issue id of each group in order of first appearance, and for each issue its
        id and the index of its group.
        """
        identity_params = {
            code_id: issue_codes.REGISTRY[code].identity_params
            if code in issue_codes.REGISTRY
            else None
            for code_id, code in self.conn.execute("SELECT code_id, code FROM issue_code")
        }
        index_of: dict[tuple, int] = {}
        keys: list[tuple] = []
        counts: list[int] = []
        first_ids: list[int] = []
        issue_ids = array("q")
        group_of = array("q")
        cursor = self.conn.execute(
            "SELECT id, code_id, issue_type, message_key, params_json FROM data_issue"
            " WHERE run_id = ? ORDER BY id",
            (self.run_id,),
        )
        for issue_id, code_id, issue_type, message_key, params_json in cursor:
            key = _issue_group_key(
                identity_params.get(code_id), code_id, issue_type, message_key, params_json
            )
            group = index_of.get(key)
            if group is None:
                group = index_of[key] = len(keys)
                keys.append(key)
                counts.append(0)
                first_ids.append(issue_id)
            counts[group] += 1
            issue_ids.append(issue_id)
            group_of.append(group)
        return keys, counts, first_ids, issue_ids, group_of

    def _insert_issue_group(self, key: tuple, count: int, first_id: int) -> int | None:
        """Write one issue_group row and return its group_id.

        The record count and the samples are filled in by _fill_issue_group_tallies, once
        every issue has its group.
        """
        code_id, issue_type, message_key, identity = key
        return self.conn.execute(
            "INSERT INTO issue_group (run_id, code_id, issue_type, message_key,"
            " identity_json, issue_count, record_count, samples_json, first_issue_id)"
            " VALUES (?, ?, ?, ?, ?, ?, 0, '[]', ?)",
            (self.run_id, code_id, issue_type, message_key, identity, count, first_id),
        ).lastrowid

    def _fill_issue_group_tallies(self):
        """Count each group's records and pick its most common legacy values.

        A record is its legacy_record row, or its record id for an issue that has none.
        Samples are the SAMPLE_LIMIT most common values, ties in value order.
        """
        record_counts = self.conn.execute(
            "SELECT group_id, count(DISTINCT coalesce(record_pk, record_id)) FROM data_issue"
            " WHERE run_id = ? GROUP BY group_id",
            (self.run_id,),
        ).fetchall()
        self.conn.executemany(
            "UPDATE issue_group SET record_count = ? WHERE group_id = ?",
            [(count, group_id) for group_id, count in record_counts],
        )
        group_ids = [
            row[0]
            for row in self.conn.execute(
                "SELECT group_id FROM issue_group WHERE run_id = ?", (self.run_id,)
            )
        ]
        for group_id in group_ids:
            samples = self.conn.execute(
                "SELECT legacy_value, count(*) AS n FROM data_issue"
                " WHERE group_id = ? AND legacy_value IS NOT NULL"
                " GROUP BY legacy_value ORDER BY n DESC, legacy_value LIMIT ?",
                (group_id, SAMPLE_LIMIT),
            ).fetchall()
            self.conn.execute(
                "UPDATE issue_group SET samples_json = ? WHERE group_id = ?",
                (json.dumps([list(s) for s in samples], ensure_ascii=False), group_id),
            )

    def build_issue_fts(self, max_growth: float = FTS_MAX_GROWTH) -> bool:
        """Build the optional ``issue_fts`` full-text table. Returns whether it was kept.

        Indexes record id, legacy value and the message rendered in the active locale.
        It is skipped if this SQLite has no FTS5, and dropped again (with the file
        vacuumed) if it grows the database by more than ``max_growth``.
        """
        from folio_migration_tools.report_renderer import render_text

        if self.run_id is None:
            return False
        if self.conn.execute("SELECT 1 FROM sqlite_master WHERE name = 'issue_fts'").fetchone():
            return True

        def size() -> int:
            pages = self.conn.execute("PRAGMA page_count").fetchone()[0]
            free = self.conn.execute("PRAGMA freelist_count").fetchone()[0]
            return (pages - free) * self.conn.execute("PRAGMA page_size").fetchone()[0]

        try:
            before = size()
            self.conn.execute(
                "CREATE VIRTUAL TABLE issue_fts USING fts5("
                "record_id, legacy_value, message, issue_id UNINDEXED)"
            )
            rows = self.conn.execute(
                "SELECT id, record_id, legacy_value, translated, message_key, params_json"
                " FROM data_issue WHERE run_id = ?",
                (self.run_id,),
            )
            self.conn.executemany(
                "INSERT INTO issue_fts (record_id, legacy_value, message, issue_id)"
                " VALUES (?, ?, ?, ?)",
                (
                    (rid, value, render_text(translated, key, params), issue_id)
                    for issue_id, rid, value, translated, key, params in rows.fetchall()
                ),
            )
            self.conn.commit()
            if before and (size() - before) / before > max_growth:
                self.conn.execute("DROP TABLE issue_fts")
                self.conn.commit()
                self.conn.execute("VACUUM")
                logger.info("Search index skipped: it would grow the report database too much")
                return False
            return True
        except sqlite3.Error as ex:
            logger.info("Search index not built: %s", ex)
            self.conn.rollback()
            return False

    def close(self):
        if self.closed:
            return
        self.flush()
        self._current = None
        self._field_cursor = None
        if self.run_id is not None:
            # A run that was closed without being finalized (a crash) still gets an end time,
            # and is marked failed
            self.conn.execute(
                "UPDATE run SET finished = ?, status = 'failed'"
                " WHERE run_id = ? AND finished IS NULL",
                (_now(), self.run_id),
            )
            self.conn.commit()
            self.write_status_file()
        try:
            self.conn.executescript(INDEXES)
            self.build_issue_groups()
            if self.build_search_index:
                self.build_issue_fts(FTS_MAX_GROWTH)  # read at call time, tests change it
            # One self-contained file: no -wal or -shm left next to it
            self.conn.execute("PRAGMA journal_mode=DELETE")
        finally:
            self.conn.close()
            self.closed = True


_active_store: ReportStore | None = None

# What the migration report's counters need, kept apart from the store so that they count the
# same with a report database, without one, and after the store is disabled: the record being
# processed (its source file and position), whether issues are being logged about other records,
# and the report of the running task. The store keeps its own, fuller, current record to write
# issues with.
_position_var: ContextVar[tuple | None] = ContextVar("report_position", default=None)
_aside_var: ContextVar[bool] = ContextVar("report_aside", default=False)
_tracked_reports: list = []  # weak references to MigrationReports, most recent last


def track_report(report):
    """Make report the one that issue counts go to.

    Every MigrationReport is tracked when it is created, and again when a store registers it;
    the most recent one that is still alive is the report of the running task. A task can
    create its report before the store exists, so this does not depend on the store.
    """
    untrack_report(report)
    _tracked_reports.append(weakref.ref(report))


def untrack_report(report):
    """Stop sending issue counts to report."""
    _tracked_reports[:] = [ref for ref in _tracked_reports if ref() not in (None, report)]


def _counting_report():
    """The report of the running task, or None."""
    while _tracked_reports:
        if (report := _tracked_reports[-1]()) is not None:
            return report
        _tracked_reports.pop()
    return None


def set_current_position(source_file: Any, source_index: Any = None):
    """Set (or, with None, forget) the record being processed, for counting failed records.

    capture_row and ReportStore.set_current_record call it; a reader that sets the current
    record on the store only when there is one calls it directly, so that failures are counted
    per record without a database too.
    """
    _position_var.set(None if source_file is None else (source_file, source_index))


MASK_TOKEN = "***MASKED***"  # noqa: S105
_SECRET_KEY = re.compile(r"pass(word|wd)|secret|token|api[_-]?key|credential", re.IGNORECASE)


def scrub_secrets(value: Any) -> Any:
    """Return a copy of value with the values of secret-like keys replaced by the mask token."""
    if isinstance(value, dict):
        return {
            k: MASK_TOKEN if isinstance(k, str) and _SECRET_KEY.search(k) else scrub_secrets(v)
            for k, v in value.items()
        }
    if isinstance(value, list):
        return [scrub_secrets(v) for v in value]
    return value


def _split_marc_path(path: str) -> tuple[str, str | None]:
    base = path.split("/", 1)[0]
    tag = re.split(r"[\[$]", base, maxsplit=1)[0]
    sub = base.split("$", 1)[1] if "$" in base else None
    return tag, sub


PAYLOAD_COMPRESS_THRESHOLD = 512
# The payload columns of a legacy_record row written without the legacy record data
_NO_PAYLOAD = (None, "raw", None, 0, None)
# A second capture of the same file position reuses its row, and fills in the legacy record
# data if the row has none. In an upsert, the column names on the right of SET are the values
# of the existing row.
_INSERT_LEGACY_RECORD = (
    "INSERT INTO legacy_record (run_id, record_id, record_id_kind, source_file, source_index,"
    " format, payload, payload_encoding, payload_hash, masked, mask_note)"
    " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
    " ON CONFLICT (run_id, source_file, source_index) DO UPDATE SET"
    " record_id = excluded.record_id, record_id_kind = excluded.record_id_kind,"
    " payload = coalesce(payload, excluded.payload),"
    " payload_encoding = CASE WHEN payload IS NULL"
    " THEN excluded.payload_encoding ELSE payload_encoding END,"
    " payload_hash = CASE WHEN payload IS NULL THEN excluded.payload_hash ELSE payload_hash END,"
    " masked = CASE WHEN payload IS NULL THEN excluded.masked ELSE masked END,"
    " mask_note = CASE WHEN payload IS NULL THEN excluded.mask_note ELSE mask_note END"
    " RETURNING record_pk"
)
# Level 1 is about 25% faster than the default on MARC records, for about 3.5% more bytes.
# The stream is plain zlib either way, so decode_payload reads both.
PAYLOAD_COMPRESS_LEVEL = 1


def encode_payload(payload: bytes | None) -> tuple[bytes | None, str]:
    """Compress a payload above the threshold; return the bytes to store and the encoding."""
    if payload and len(payload) > PAYLOAD_COMPRESS_THRESHOLD:
        return zlib.compress(payload, PAYLOAD_COMPRESS_LEVEL), "zlib"
    return payload, "raw"


def decode_payload(payload: bytes | None, encoding: str = "raw") -> bytes | None:
    """Return the original payload bytes of a legacy_record row, whatever its encoding."""
    if payload is None:
        return None
    return zlib.decompress(payload) if encoding == "zlib" else bytes(payload)


def _mask_marc(payload: bytes, mask_fields: list[str]) -> bytes:
    record = pymarc.Record(data=payload, to_unicode=True, force_utf8=True)
    for spec in mask_fields:
        tag, _, code = spec.partition("$")
        for marc_field in record.get_fields(tag):
            if marc_field.is_control_field():
                marc_field.data = MASK_TOKEN
            elif not code:
                marc_field.subfields = [
                    pymarc.Subfield(sf.code, MASK_TOKEN) for sf in marc_field.subfields
                ]
            else:
                marc_field.subfields = [
                    pymarc.Subfield(sf.code, MASK_TOKEN if sf.code == code else sf.value)
                    for sf in marc_field.subfields
                ]
    return record.as_marc()


def _marc_values(payload: bytes, mask_fields: list[str]) -> set:
    record = pymarc.Record(data=payload, to_unicode=True, force_utf8=True)
    values: set = set()
    for spec in mask_fields:
        tag, _, code = spec.partition("$")
        for marc_field in record.get_fields(tag):
            if marc_field.is_control_field():
                values.add(marc_field.data)
            else:
                values.update(
                    sf.value for sf in marc_field.subfields if not code or sf.code == code
                )
    values.discard("")
    return values


def _json_values(payload: Any, mask_fields: list[str]) -> set:
    data = json.loads(payload) if isinstance(payload, (str, bytes)) else payload
    if not isinstance(data, dict):
        return set()
    return {str(v) for k, v in data.items() if k in mask_fields and v not in (None, "")}


def _mask_json(payload: Any, mask_fields: list[str]) -> str:
    data = json.loads(payload) if isinstance(payload, (str, bytes)) else payload
    if isinstance(data, dict):
        data = {
            k: MASK_TOKEN if k in mask_fields and v not in (None, "") else v
            for k, v in data.items()
        }
    return json.dumps(data, default=str)


def marc_location(
    tag: str,
    subfield: str | None = None,
    occurrence: int | None = None,
    span: int | tuple[int, int] | None = None,
) -> tuple:
    """Build a (kind, path) location for a MARC field, subfield or character span.

    The path grammar is TAG[OCCURRENCE]$CODE/SPAN. The occurrence (zero-based index among
    fields with the same tag), the subfield code and the span are optional: 245, 245$a,
    245[0]$a, LDR/05, 008/35-37. The span follows the MARC convention: zero-based, inclusive
    character positions within the value of the field (or subfield), given as N or (N, M).
    If no occurrence is given and the field being processed (see iter_fields) has the
    same tag, its occurrence is used.
    """
    if occurrence is None and (store := get_active_store()):
        cursor = store._field_cursor
        if cursor is not None and cursor.field is not None and cursor.field.tag == tag:
            occurrence = cursor.occurrence()
    path = tag
    if occurrence is not None:
        path += f"[{occurrence}]"
    if subfield:
        path += f"${subfield}"
    if isinstance(span, tuple):
        path += f"/{span[0]}-{span[1]}"
    elif span is not None:
        path += f"/{span}"
    return "marc", path


def capture_reference_file(role: str, path: Path, rows: list[dict] | None = None):
    """Snapshot a reference file into the active store. Never raises."""
    if store := get_active_store():
        try:
            store.capture_reference_file(
                role, path, rows, captured_at=datetime.now(timezone.utc).isoformat()
            )
        except Exception as ex:  # a reporting failure must not stop a migration
            store.note_failure(f"reference file {path}", ex)


def iter_fields(marc_record):
    """Iterate a MARC record's fields, tracking which field (and occurrence) is current.

    Issues located with marc_location during an iteration step get the occurrence of
    that field among the fields with the same tag, so repeated fields are told apart.
    """
    store = get_active_store()
    if store is None:
        yield from marc_record
        return
    # One context change per record: the cursor is updated in place for each field
    cursor = _FieldCursor(marc_record)
    outer = store._field_cursor
    store._field_cursor = cursor
    try:
        for marc_field in marc_record:
            cursor.field = marc_field
            yield marc_field
    finally:
        # A nested loop hands the field context back to the loop around it
        store._field_cursor = outer


def column_location(column: str) -> tuple:
    """Build a (kind, path) location for a column in a delimited file."""
    return "column", column


def capture_row(index: int, source: Any, record: Any, kind: str | None = None, labels: Any = ()):
    """Set the current record for a delimited or JSON row, if a store is active.

    The row is addressable by its zero-based index in the file until a legacy id
    is added with add_current_ids. The payload is serialized only if an issue is logged.
    """
    name = getattr(source, "name", None) or str(source)
    set_current_position(name, index)
    store = get_active_store()
    if store is None:
        return
    suffix = str(name).rsplit(".", 1)[-1].lower()
    labels = [*(str(label) for label in labels), f"row {index}", str(index)]
    store.set_current_record(
        labels,
        name,
        index,
        suffix if suffix in ("tsv", "csv") else "json",
        lambda: json.dumps(record, default=str),
        kind=kind,
        synthetic_ids=labels,
    )


def clear_after(rows: Any):
    """Iterate rows, and forget the current record when the loop ends, even on error or break.

    Wrap the iterable of a record loop that calls capture_row, so that an issue logged after
    the loop (in wrap_up, for example) is not attached to the last record.
    """
    try:
        yield from rows
    finally:
        clear_current_record()


def record_outcome(outcome: str, folio_id: str | None = None, hrid: str | None = None):
    """Record the outcome of the current record, if a store is active."""
    store = get_active_store()
    if store is not None:
        store.record_outcome(outcome, folio_id, hrid)


def clear_current_record():
    """Forget the current record, in the store if one is active and for counting."""
    set_current_position(None)
    store = get_active_store()
    if store is not None:
        store.clear_current_record()


@contextmanager
def without_current_record():
    """Log issues about another record than the one being processed.

    Inside the block no record is current, so an issue is stored under the id it is logged
    with and is not attached to the current record (or taken for it when the ids happen to
    match a row position). The current record is restored when the block ends.
    """
    aside = _aside_var.set(True)
    position = _position_var.set(None)
    store = get_active_store()
    saved = store._current if store is not None else None
    if store is not None:
        store._current = None
    try:
        yield
    finally:
        if store is not None:
            store._current = saved
        _position_var.reset(position)
        _aside_var.reset(aside)


def set_active_store(store: ReportStore | None):
    """Set the store used by MigrationReport and Helper.log_data_issue."""
    global _active_store
    _active_store = store
    set_current_position(None)


def get_active_store() -> ReportStore | None:
    """Return the active store, or None if the current run does not persist reports."""
    if _active_store is not None and not _active_store.closed and not _active_store.disabled:
        return _active_store
    return None


def store_issue(issue_type, index_or_id, message, legacy_value, location=None, issue_code=None):
    """Mirror a data issue into the active store, if there is one. Never raises.

    location is an optional (kind, path) tuple, see marc_location.
    """
    kind, path = location or (None, None)
    if store := get_active_store():
        try:
            store.add_issue(
                issue_type,
                index_or_id,
                message,
                legacy_value,
                kind,
                path,
                issue_code=issue_code,
            )
            store.note_success()
        except Exception as ex:  # a reporting failure must not stop a migration
            store.note_failure("data issue", ex)


def count_issue_measure(issue_code: Any):
    """Count a logged issue in the report of the running task. Never raises.

    An issue code that declares a measure adds one to it. A record_failed code counts the
    current record as failed (see count_failed_record). Works without a report database.
    """
    try:
        if (report := _counting_report()) is None:
            return
        if issue_code.measure is not None:
            section_id, measure_key = issue_code.measure
            report.add(section_id, i18n_t(measure_key), code=issue_code.code)
            report.tie_code(section_id, i18n_t(measure_key), issue_code.code)
        elif issue_code.severity == "record_failed":
            _count_failed(report, issue_code)
    except Exception as ex:  # a reporting failure must not stop a migration
        logger.warning("Could not count issue %s: %s", issue_code.code, ex)


def count_uncoded_failure():
    """Count a failed record that was logged without an issue code. Never raises."""
    count_failed_record()


def count_failed_record():
    """Count the current record as failed, if it is not counted yet. Never raises.

    For a record that fails without a record_failed issue, for example a
    TransformationRecordFailedError raised with a code of another severity, or a task
    step that fails without logging a code.
    """
    try:
        if (report := _counting_report()) is not None:
            _count_failed(report, None)
    except Exception as ex:  # a reporting failure must not stop a migration
        logger.warning("Could not count a failed record: %s", ex)


def _count_failed(report, issue_code):
    """Add the current record to the report's failed records counter, once.

    A record can get several failures (two missing barcodes, one issue per source error, a
    failed condition and then a missing required property), but it is one failed record. A
    failure logged inside without_current_record() is about other records, such as a barcode
    that several records use, so it is not counted: those records are counted by their own
    failures. A failure logged with no current record at all is counted each time, since it
    cannot be told which record it belongs to. issue_code, if given, is tied to the counter
    whether or not this call counts.
    """
    if report.failed_measure is None:
        return
    section_id, measure = report.failed_measure
    if issue_code is not None:
        report.tie_code(section_id, measure, issue_code.code)
    if _aside_var.get():
        return
    position = _position_var.get()
    if position is not None:
        if position in report.failed_positions:
            return
        report.failed_positions.add(position)
    report.add(section_id, measure)


def log_coded_issue(
    label, code, index_or_id, legacy_value, location=None, params=None, record_ref=None
):
    """Log a coded issue to the data issues log and the store; return its message.

    label is the log label, or None for the label of the code's severity. record_ref, if
    given, is the id the store links the issue by, when index_or_id is decorated for the log
    (e.g. "['b1'] in file.mrc").

    Raises:
        ValueError: If the code is not in the registry.
    """
    issue_code = issue_codes.get_code(code)
    message = i18n_t(issue_code.message_key, **(params or {}))
    label = label or issue_codes.log_label(issue_code.severity)
    if issue_codes.log_codes_enabled():
        logging.log(26, "%s\t%s\t%s\t%s\t%s", label, index_or_id, message, legacy_value, code)
    else:
        logging.log(26, "%s\t%s\t%s\t%s", label, index_or_id, message, legacy_value)
    store_ref = index_or_id if record_ref is None else record_ref
    store_issue(label, store_ref, message, legacy_value, location, issue_code)
    if issue_code.measure or issue_code.severity == "record_failed":
        count_issue_measure(issue_code)
    return message
