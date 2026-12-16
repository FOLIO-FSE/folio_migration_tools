# Report Database: Developer Guide

This page is for people who write code that produces or reads the report databases. For the
user-facing description (tables, queries, privacy options), see
[Migration reports](migration_reports.md).

## Overview

Each task writes one SQLite database per run. The database is the source of truth for the
statistics and data issues of that run. The markdown and JSON reports are rendered from it, and
external tools, such as a report viewer, read it directly.

| Module | Role |
|--------|------|
| `folio_migration_tools.report_store` | The schema and the writer (`ReportStore`) |
| `folio_migration_tools.report_renderer` | Read-only access and rendering (`connect_readonly`, `render_markdown`, `render_report_json`, ...) |
| `folio_migration_tools.report_cli` | The `report` subcommand |
| `folio_migration_tools.issue_codes` | The registry of issue codes |
| `folio_migration_tools.folder_structure` | Where the databases live |

## Location

```
iterations/<iteration>/reports/.raw/<task_name>/migration_<YYYYMMDD-HHMMSS>.sqlite
```

Each task has its own folder under `.raw`, and each run adds a database to it. The file is named
`migration_<YYYYMMDD-HHMMSS>.sqlite`, or `migration.sqlite` when time stamps in file names are
turned off. The task name is the folder, not part of the file name. The most recent database in
a task folder is the current run, and the older ones are its run history. Readers, such as the
report viewer, rely on this layout: databases directly in `.raw` (the older flat form
`.raw/migration_<timestamp>_<task>.sqlite`) are not looked at.

Use `FolderStructure.task_raw_reports_folder` and
`FolderStructure.migration_report_db_path` rather than building paths by hand, and
`report_renderer.find_databases` to list the databases of a task, oldest first.

## One run per file

A database holds exactly one run. `report_store.read_run(conn)` returns that run as a dict and
raises `ValueError` if there are none or more than one. Use it instead of selecting the latest
row. To compare runs, open one database per run.

## Schema versions

`report_store.SCHEMA_VERSION` is stored in `schema_info`. `connect_readonly` opens the database
read-only and raises `ValueError` if the version differs from the one the code knows. Readers
should treat that as "regenerate with a matching tool version", not as corruption. See
[Stability promise](#stability-promise) for what may change and when the version is bumped.

## The run row

`run` has one row per run. Besides the task and timing columns, it holds what a reader needs to
identify the run without reading the configuration:

| Column | Meaning |
|--------|---------|
| `task_name`, `task_type` | The configured task name and the task class name |
| `started`, `finished`, `tool_version` | Always filled. `tool_version` is `unknown` when the package metadata is unavailable |
| `locale_at_run` | The locale the task ran in |
| `config_json` | The task configuration, with credentials removed |
| `mapping_total_records`, `report_title_json` | Totals and the report title |
| `status` | `running` while the task runs, then `completed`, `failed` or `interrupted` (Ctrl+C or SIGTERM). A run killed without the chance to clean up stays `running` |
| `iteration_identifier` | The iteration folder name, exactly as configured |
| `tenant_id`, `ecs_tenant_id` | The tenants of the project. Empty when not set |

A reader should not present a run whose status is not `completed`, or whose `finished` is empty,
as a finished run: its counts may be incomplete. `report_renderer.run_notice(run)` returns a
localized warning for such a run (or `None`), and `run_notice_for_db(db_path)` does the same for a
file. The `report` subcommand prints the notice and, with `--require-complete`, exits with an
error instead of writing a report.

The database stores identifiers raw. Deriving anything from them is the reader's job. For
example, a publisher that needs a short iteration id can take the tenant (`ecs_tenant_id`, or
else `tenant_id`), strip a leading `<tenant>_`, then use the text after the last `iteration_`;
failing that `go-live` if the name ends with it; failing that the remainder.

## Messages and translation

Statistics and issue messages are stored as a translation key plus parameters, so a report can
be rendered in any locale later. The `translated` column says how to read a message:

| `translated` | Stored as | Rendered by |
|--------------|-----------|-------------|
| 1 | `message_key` is a translation key, `params_json` its parameters | translating the key with the parameters |
| 0 | `message_key` is literal text | used as is |
| 2 | `message_key` is the parts' keys joined with ` + `, `params_json` holds `parts` | translating each part and joining |

Use `report_renderer.render_text(translated, key, params_json)` rather than reimplementing this.
`report_renderer.locale_context(locale)` sets the locale for rendering, and `run_locale(db_path)`
returns the locale the run was made in.

The translation files ship inside the package. `report_renderer.translation_files()` returns
`{locale: path}` and `report_renderer.available_locales()` the locale names, so a reader that
runs outside this repository can find them.

## Writing to the database

Tasks do not create a `ReportStore` themselves. `MigrationTaskBase.setup_report_store` creates
it, starts the run, applies `reportDatabase` and registers it as the active store
(`report_store.get_active_store()`); `close_report_store` finalizes it. While a record is
processed, the task sets the current record (`set_current_record`, or the `capture_row` helper)
so that issues logged with `add_issue` are linked to it. Clear it with `clear_current_record`
when the record is done.

Things to keep in mind when adding code that writes:

- Write translation keys and parameters, never translated text. Literal text is allowed (and
  stored with `translated = 0`) but cannot be translated later.
- Failure to write the database must never fail the task. The setup and close paths log a
  warning and continue.
- Store a record once, however many issues it has. A record with
  more than one legacy id also gets its ids in `record_legacy_id`, one row per id in source
  order (position 0 is the main id, the one the FOLIO UUID is built from). Single-id records
  and synthetic ids (row labels, `file:index`) write no rows. The rows are buffered and
  written by `flush`, with the record outcomes, not one record at a time.

### Issue codes

Every data issue should be logged with a code from `issue_codes.REGISTRY`:

```python
Helper.log_issue(
    "HOLD-LOC-MULTIPLE", legacy_ids, folio_holding["permanentLocationId"], marc_location("852")
)
Helper.log_issue("HOLD-MERGE-KEY-EXISTS", ids, stored_key, file=file_name, criteria=criteria)
```

The arguments are the code, the legacy id(s), the offending value, an optional location, and the
parameters of the message. The message is the translation of the code's `message_key` with those
parameters, so it is stored as a key and parameters and can be rendered in any locale.

Each code is an `IssueCode` with:

| Field | Meaning |
|-------|---------|
| `code` | The stable identifier, `<TASK>-<AREA>-<PROBLEM>`, for example `ITEM-LOC-UNMAPPED`. Never renamed or reused: if the meaning changes, add a new code |
| `severity` | `info`, `warning`, `error` or `record_failed` |
| `category` | A short grouping such as `mapping`, `marc`, `reference-data` (a FOLIO setting such as a material type, note type or location) or `linked-record` (an item, user, instance, holdings record or organization the record points to, missing from FOLIO or from an earlier task's id map, or not usable) |
| `message_key` | The translation key. It must exist in every translation file |
| `identity_params` | The names of the parameters that identify one group of issues, for example the unmapped location code. Leave empty if the code alone is the group |

Choose the severity by what happens to the source data in FOLIO, not by how unusual the
condition is:

| Severity | Meaning | Examples |
|----------|---------|----------|
| `info` | Nothing from the source record is lost. A lookup may have fallen back to a default, but the source value is kept elsewhere in the record | A relator term with no matching contributor type (kept in `contributorTypeText`) |
| `warning` | The tool changed the source data by a heuristic or a judgment call. Probably right, but worth reviewing | A record re-decoded as MARC-8 or Latin-1, MARC-8 escape sequences translated |
| `error` | Source data is lost or known to be wrong in FOLIO, but the record is still loaded | A character the MARC-8 decoder replaced with a space, a field dropped because its identifier type is missing |
| `record_failed` | The record is not loaded. Use it only where the record really fails, since the failed records counters and the `RECORD FAILED` log label follow it | A holdings record with no instance to link to |

`captureInfoIssueRecords` relies on this: with it off, a record whose only issues are `info` is
stored without its legacy data, so a code whose record should be reviewed must not be `info`.

A task's failed records counter (`MigrationReport.set_failed_counter`) counts failed records,
not `RECORD FAILED` lines. The first `record_failed` issue, or `TransformationRecordFailedError`
of any code, logged for the current record counts it; later failures of the same record (the
same source file and position) do not. A record can therefore have several failures, one per
cause, and still count once. An issue logged inside `report_store.without_current_record()` is
about other records and is not counted: circulation pre-validation logs one issue per bad
barcode this way, linked to every loan, request or reserve that uses it, and the task logs its
own failure for each record it discards. A failure logged with no current record at all is
counted each time.

Counting does not depend on the database. The record being processed, for counting, is set by
`capture_row`, `ReportStore.set_current_record` and `report_store.set_current_position` (which
the MARC reader calls for every record), and the counts go to the most recently created
`MigrationReport`. So the markdown report counts the same when the database could not be
created, or was disabled during the run after its writes kept failing.

To add a code:

1. Add the `IssueCode` to `_CODES` in `issue_codes.py`.
2. If the message is new, add its key to every file in `translations/`. Keep the text of
   existing messages unchanged, so the data issues log does not change.
3. Replace the call with `Helper.log_issue`, and add a test that checks the log line and the
   stored row (see `tests/test_holdings_issue_codes.py`).
4. Lower the count for the file in `tests/test_issue_call_guard.py`.

`log_data_issue` and `log_data_issue_failed` still work but take free text and store no code.
`tests/test_issue_call_guard.py` counts the calls to them per file and fails if a file has more
than it did, so new code cannot add them. The counts only shrink as tasks are converted.

The data issues log keeps its four columns. The severity chooses the label: `record_failed` is
written as `RECORD FAILED`, every other severity as `DATA ISSUE`. If the task configuration has
`"logIssueCodes": true`, the code is added as a fifth column, which is useful when troubleshooting.

In the database, `data_issue.code_id` points to `issue_code`, which holds the code, severity,
category and message key of every code used in the run. After the run, issues are grouped into
`issue_group`: one row per code and identity (or, for issues logged without a code, per issue
type, message key and parameters), with the issue and record counts and up to ten sample issues.
`data_issue.group_id` links each issue to its group. Two runs of the same code with the same
identity give the same `(code, identity_json)`, so groups can be compared across databases.

### Masking

`reportDatabase.maskFields` is applied at write time, before anything reaches the database. It
masks the captured record payload, the `legacy_value` of issues on those fields, and string
parameter values and plain message text that contain a masked value. Translation keys are never
changed. There is no masking after the fact, so a database written without masking cannot be
made safe afterward: re-run the task with masking enabled.

Masking is independent of capture: `legacy_value` is masked with capture on or off.

### Capture default

`reportDatabase.captureLegacyRecords` is `None` unless set. `MigrationTaskBase.setup_report_store`
resolves `None` to the task class attribute `report_capture_legacy_records_default` (`True` on the
base class, `False` on the users, loans, requests, fees/fines and reserves tasks), passes the result
to `configure_privacy`. A new task that handles personal data should set the attribute to
`False`. Enabling capture on such a task logs a warning at start. Legacy ids are never masked.

### Records with only info issues

`reportDatabase.captureInfoIssueRecords` sets `ReportStore.capture_info_issue_records` (default
`True`). When it is `False`, `add_issue` writes the `legacy_record` row of an issue whose code has
the severity `info` without the payload columns. The first later issue of the same record with
another severity, or without a code, fills them in with one `UPDATE`. A second capture of the
same `(source_file, source_index)` also fills in a missing payload. A record's payload is
therefore stored if any of its issues asks for it.

### Payload encoding

`legacy_record.payload` holds the record as stored bytes. Payloads above 512 bytes are
compressed with zlib and have `payload_encoding = 'zlib'`; smaller ones are `'raw'`.
`payload_hash` is always the SHA-256 of the original bytes. Readers should call
`report_store.decode_payload(payload, payload_encoding)` instead of using the column directly.

### Write failures

Reporting never stops a migration. Code that writes to the store catches errors and calls
`store.note_failure(what, error)`; a successful write calls `store.note_success()`. The first
failure logs a warning. After `MAX_CONSECUTIVE_FAILURES` (5) in a row the store is disabled:
`get_active_store()` returns `None`, the buffers are dropped, an error is logged, and the task
closes the database marked `failed` instead of finalizing it. Use the same pair in new
guarded write paths.

### Search index

With `reportDatabase.searchIndex` set to `true`, `ReportStore.close()` builds an FTS5 table, `issue_fts(record_id, legacy_value, message, issue_id UNINDEXED)`, after the issue groups. `message` is rendered in the locale of the run. Join `issue_id` to `data_issue.id`. The table is optional: it is dropped (and the file vacuumed) if it grows the database by more than 15%, and not built if the SQLite build has no FTS5, so readers must check `sqlite_master` first.

### Task coverage

Tasks that read legacy rows call `capture_row` per row (inside `clear_after`) and
`record_outcome` for each result. Circulation prevalidation runs before any row is current, so
it logs one issue per unique barcode and lists the loan, request or reserve ids in the issue's
raw record id instead (`ids_by_barcode` builds the map, capped at `MAX_LINKED_RECORDS`).
`user_importer` delegates its per-record work to `folio_data_import`, and the batch posters post
pre-built JSON with no legacy row, so none of them set a current record.

## Reading from other code

```python
from pathlib import Path

from folio_migration_tools import report_renderer

conn = report_renderer.connect_readonly(Path("path/to/migration_x.sqlite"))
run = conn.execute("SELECT * FROM run ORDER BY run_id DESC LIMIT 1").fetchone()
for section in report_renderer.load_sections(conn, run["run_id"]):
    ...
```

Rely on the documented table and column names and on the functions named on this page. Other
helpers in the modules are internal and may change.

## Stability promise

The schema is stable from schema version 1. Readers may rely on:

- **Tables and columns.** `schema_info`, `run`, `report_stat`, `mapping_stat`, `reference_content`,
  `reference_file`, `reference_row`, `legacy_record`, `record_outcome`, `record_legacy_id`,
  `issue_code`, `issue_group`, `report_stat_code` and `data_issue`, with the column names and meanings documented in
  [Migration reports](migration_reports.md). Columns and tables are not renamed or removed, and
  stored values keep their meaning, within a schema version.
- **Additions are not breaking.** New tables, new nullable columns, new issue codes, new
  translation keys and new optional tables (such as `issue_fts`, which may be absent) can appear
  in any release. Select columns by name and check `sqlite_master` for optional tables.
- **Stored text.** Statistics and messages are stored as translation keys and parameters, and
  issue codes render back to the legacy log strings. Issue code names are never reused for a
  different meaning.
- **Functions.** The `report_renderer` functions named in [Reading from other code](#reading-from-other-code)
  (`connect_readonly`, `load_sections`, `filter_sections`, `render_text`, `locale_context`,
  `mapping_fields`, `report_title`, `ReportFilters`, `split_csv`, `find_databases`,
  `load_i18n`, `reconciliation`) and
  `report_store.read_run`, `decode_payload` and `issue_time`.
- **Version bumps.** A change that renames, removes or reinterprets a table, column or stored
  value bumps `SCHEMA_VERSION`. `connect_readonly` then refuses databases of another version, and
  they must be regenerated by re-running the task. Reading older versions is not promised.

Notes for readers:

- **Unfinished runs.** A run that was killed has `status = 'running'`, a NULL `finished` and no
  `issue_group` rows, because the groups are built when the store closes. Treat missing groups
  as "the run did not finish". A run closed without being finalized is marked `failed`, and
  gets its groups.
- **`legacy_record.masked`.** It is 1 for every stored record while `mask_fields` is set, not
  only for records where a value was replaced. A record with `masked = 1` and a NULL payload
  means masking could not be applied and the payload was dropped.
- **Translations.** `report_renderer.load_i18n()` is stable API. The renderer calls it itself
  if nothing has loaded the i18n configuration. `%{name}` params are only filled in for keys
  that have an entry in `translations/en.json`. A key with params and no entry renders raw, so
  add an entry whenever a message or measure takes params.
- **Status file.** The store writes `<database name>.status.json` next to the database, with
  `schema_version`, `database`, `task_name`, `status`, `started` and `finished`. It is written
  when the run starts and rewritten when it ends, so a catalog can show a status without opening
  the database. The database is authoritative if they differ.
- **Measures and codes.** `report_stat.code_id` holds one code. A measure fed by several codes
  (for example the repaired-encoding measure) links to the code logged last. `report_stat_code`
  lists every code a counter counts, such as each failure code behind a task's failed records
  counter. To find all codes of a measure, read `report_stat.code_id` and `report_stat_code`
  together; both are kept.
- **Outcomes.** `record_outcome` is part of schema 1. A `failed` outcome with no `data_issue`
  for the record is a defined state: the record was dropped without a reason in the issue log.
  `report_renderer.reconciliation` returns the counts per source file and those records.
- **Undecodable MARC records.** `MARC-PARSE-ERROR` (`record_failed`) marks a record that could
  not be parsed. `MARC-PARSE-NOT-REPAIRED` is a warning that the repair heuristics failed.

Not promised: the order of rows without an `ORDER BY`, `data_issue.id` values across runs,
the content of `config_json` beyond the keys documented, and anything in modules or functions not
named above.

## Testing

Tests for the store and the renderer are in `tests/test_report_store.py` and
`tests/test_report_renderer.py`. Use synthetic records only, and create databases in a temporary
folder. `tests/test_issue_codes.py` covers the registry, the stored codes, grouping and the indexes the
viewer's queries use. When you change the schema, update `SCHEMA_VERSION` handling and the tables
page in [Migration reports](migration_reports.md).
