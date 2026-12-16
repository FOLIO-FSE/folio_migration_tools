# Migration Reports

Migration reports are a key output of the FOLIO Migration Tools, providing detailed statistics and diagnostics for each migration task. These reports help you understand what happened during a transformation or data load, identify data quality issues, and track progress across migration iterations.

## Overview

### Purpose

Every migration task generates a migration report upon completion. These reports serve several purposes:

- **Transparency**: See exactly what the tools did with your data
- **Data Quality**: Identify records that failed validation or mapping
- **Debugging**: Understand why certain records may not have migrated as expected
- **Documentation**: Create an audit trail of each migration run
- **Iteration Planning**: Use statistics to prioritize data cleaning efforts

### Report Formats

Each task generates three report outputs:

| Format | File Location | Purpose |
|--------|---------------|---------|
| **Markdown** | `reports/report_<timestamp>_<task_name>.md` | Human-readable report for review and documentation |
| **JSON** | `reports/.raw/raw_report_<timestamp>_<task_name>.json` | Machine-readable format for automated processing and analysis |
| **SQLite database** | `reports/.raw/<task_name>/migration_<timestamp>.sqlite` | The statistics and data issues in a queryable form. The markdown report and the issues log can be regenerated from it, in any language. See [Report Database](#report-database) |

```{note}
The raw JSON reports were introduced to enable downstream processing such as aggregating statistics across multiple runs, building dashboards, or integrating with data quality monitoring tools. SQLite databases were added later to support external query-based analysis and reporting tools.
```

### When Reports Are Generated

Reports are generated at the end of each task's execution, during the "wrap-up" phase. This means:

- For **transformation tasks**: The report reflects all records processed and any mapping issues encountered
- For **posting/loading tasks**: The report reflects API responses, successes, and failures
- For **migration tasks** (loans, requests, reserves): The report reflects transaction processing results

## Report Structure

### Markdown Report Sections

A typical markdown migration report contains the following sections:

#### 1. Header and Introduction
The report begins with a title and brief introduction explaining what the report contains.

#### 2. Timings
A timing breakdown showing:

| Measure | Description |
|---------|-------------|
| Time Started | UTC timestamp when the task began |
| Time Finished | UTC timestamp when the task completed |
| Elapsed time | Total duration of the task |

#### 3. General Statistics
High-level counts such as:
- Total records processed
- Records successfully transformed/posted
- Records that failed
- Files processed

#### 4. Task-Specific Sections
Each task type adds its own statistical sections. These appear as expandable `<details>` blocks containing tables of measures and counts. Examples include:

- **Mapping statistics**: Which fields were mapped and how often
- **Validation results**: Records failing validation rules
- **Reference data mapping**: How legacy values mapped to FOLIO reference data
- **Error breakdowns**: Categorized error types and counts

### JSON Report Structure

The raw JSON report contains the same data in a structured format suitable for programmatic access:

```json
{
  "GeneralStatistics": {
    "blurb_id": "GeneralStatistics",
    "Records processed": 10000,
    "Records successfully transformed": 9850,
    "Records with errors": 150
  },
  "MappedLocations": {
    "blurb_id": "MappedLocations",
    "Main Library": 5000,
    "Branch Library": 3000,
    "Special Collections": 1850
  }
}
```

Each top-level key represents a report section. The `blurb_id` field links to the translated section title, while all other keys are measure names with their counts.

## File Locations

Migration reports are stored in the iteration's `reports` folder:

```
iterations/
└── <iteration_identifier>/
    ├── reports/
    │   ├── report_<timestamp>_<task_name>.md      # Markdown report
    │   ├── data_issues_log_<timestamp>_<task_name>.tsv  # Detailed issues
    │   ├── log_<object_type>_<timestamp>_<task_name>.log  # Execution log
    │   └── .raw/
    │       ├── raw_report_<timestamp>_<task_name>.json  # JSON report
    │       └── <task_name>/
    │           └── migration_<timestamp>.sqlite  # Report database
    ├── results/
    └── source_data/
```

```{tip}
The `.raw` folder is created automatically and contains raw JSON reports and the reporting databases.
```

## Task-Specific Reports

### Transformation Tasks

Transformation tasks convert legacy data into FOLIO format. Their reports focus on mapping statistics and data validation.

#### BibsTransformer
Transforms MARC bibliographic records to FOLIO Instance records.

| Report Section | Description |
|----------------|-------------|
| GeneralStatistics | Record counts, files processed |
| RecordStatus | Breakdown by MARC Leader/05 status |
| RecourceTypeMapping | Instance type mappings from 336 field |
| InstanceFormat | Format mappings |
| MappedIdentifierTypes | Identifier type usage |
| MappedContributorTypes | Contributor type mappings |
| MappedSubjectTypes | Subject type usage |
| MappedSubjectSources | Subject source usage |
| AuthoritySources | Heading/term sources from $2 and $0 |
| PrecedingSuccedingTitles | Linked title relationships |

#### HoldingsMarcTransformer
Transforms MFHD (MARC Holdings) records to FOLIO Holdings records.

| Report Section | Description |
|----------------|-------------|
| GeneralStatistics | Record counts |
| HoldingsTypeMapping | Holdings type assignments |
| LocationMapping | Location code mappings |
| CallNumberTypeMapping | Call number type usage |
| AuthoritySources | Heading/term sources from $2 and $0 |

#### HoldingsCsvTransformer
Transforms CSV/TSV holdings data to FOLIO Holdings records.

| Report Section | Description |
|----------------|-------------|
| GeneralStatistics | Record counts, merging statistics |
| LocationMapping | Location mappings |
| HoldingsTypeMapping | Holdings type assignments |
| HoldingsNoteTypeMapping | Holdings note type mappings |

#### ItemsTransformer
Transforms legacy item data to FOLIO Item records.

| Report Section | Description |
|----------------|-------------|
| GeneralStatistics | Record counts |
| MaterialTypeMapping | Material type mappings |
| LoanTypeMapping | Loan type mappings |
| ItemStatusMapping | Status mappings |
| LocationMapping | Effective location mappings |
| ItemNoteTypeMapping | Item note type mappings |

#### UserTransformer
Transforms patron/user data to FOLIO User records.

| Report Section | Description |
|----------------|-------------|
| GeneralStatistics | Record counts |
| PatronGroupMapping | Patron group assignments |
| AddressTypeMapping | Address type mappings |
| DepartmentMapping | Department mappings |

#### OrganizationTransformer
Transforms vendor/organization data for acquisitions.

| Report Section | Description |
|----------------|-------------|
| GeneralStatistics | Record counts |
| OrganizationTypeMapping | Organization type assignments |

#### OrdersTransformer
Transforms purchase order data.

For Orders-specific address mapping behavior and validation/error handling for `billTo`/`shipTo`, see [OrdersTransformer](tasks/orders_transformer.md#validation-and-error-reporting-for-billtoshipto).

| Report Section | Description |
|----------------|-------------|
| GeneralStatistics | Order and order line counts |
| OrderTypeMapping | Order type assignments |
| AcquisitionMethodMapping | Acquisition method mappings |
| OrderAddressMapping | `billTo`/`shipTo` names resolved to address IDs |
| OrderValidationFailures | Count of failed records per `mod-orders` validation rule. A record is counted once for each rule it breaks |

#### ManualFeeFinesTransformer
Transforms fee/fine data.

| Report Section | Description |
|----------------|-------------|
| GeneralStatistics | Record counts |
| FeeFineTypeMapping | Fee/fine type mappings |

### Loading Tasks

#### BatchPoster
Posts transformed records to FOLIO via batch APIs.

| Report Section | Description |
|----------------|-------------|
| GeneralStatistics | Records processed, posted, failed |
| Details | Error message breakdowns |

```{attention}
If `rerun_failed_records` is enabled, the BatchPoster report will show statistics for both the initial run and the retry run.
```

### Circulation Migration Tasks

These tasks migrate active circulation transactions.

#### LoansMigrator
Migrates open loans from the legacy system.

| Report Section | Description |
|----------------|-------------|
| GeneralStatistics | Loans processed, checked out, failed |
| DiscardedLoans | Reasons for discarded loans |
| ServicePointMapping | Service point mappings, if a service point map file is configured |

#### RequestsMigrator
Migrates open hold/recall requests.

| Report Section | Description |
|----------------|-------------|
| GeneralStatistics | Requests processed, created, failed |
| DiscardedRequests | Reasons for discarded requests |
| ServicePointMapping | Service point mappings, if a service point map file is configured |

#### ReservesMigrator
Migrates course reserve relationships.

| Report Section | Description |
|----------------|-------------|
| GeneralStatistics | Reserves processed, created, failed |
| DiscardedReserves | Reasons for discarded reserves |

#### CoursesMigrator
Migrates course and course listing data.

| Report Section | Description |
|----------------|-------------|
| GeneralStatistics | Courses and listings processed |

## Additional Output Files

### MARC Decoding Diagnostics

For MARC-based transformation tasks, report outputs include decoding and recovery signals.

Common **GeneralStatistics** counters include:

- `Records in file before parsing`
- `Records successfully decoded from MARC21`
- `Records with encoding errors - repaired`
- `Records with encoding errors - parsing failed`
- `Records with text fidelity warnings`

In `data_issues_log_<task_name>.tsv`, common decoding messages include:

- `MARC-8 decoding warning`
- `MARC parsing issue repaired with MARC-8 leader heuristic`
- `MARC parsing issue repaired by converting MARCMaker dagger to subfield delimiter`
- `MARC parsing issue repaired with Latin-1 leader heuristic`
- `MARC parsing issue could not be repaired with configured heuristics`
- `MARC text fidelity warning`
- `MARC text contains replacement characters`

Use these together to determine whether decode issues were non-blocking warnings,
automatically repaired, or unrecoverable failures.

Notes:

- `MARC-8 decoding warning` entries are captured from parser stderr output. The parser
  replaces a character it cannot decode with a space, so each one is a lost character
  (severity `error`).
- A repaired record (`MARC parsing issue repaired ...`, or MARC-8 escape sequences translated)
  has the severity `warning`: its text was re-decoded by a heuristic, and a wrong guess changes
  the text without failing the record, so review these.
- `MARC text fidelity warning` and `MARC text contains replacement characters` are emitted only
  after a successful non-UTF8 recovery strategy (currently MARC-8 leader or Latin-1 heuristic).
  A replacement character (`U+FFFD`) means bytes were lost in decoding (severity `error`); the
  fidelity warning means the text looks like mojibake (severity `warning`).
- `Ã` and `Â` are only treated as mojibake when they are not followed by an ASCII letter, so
  genuine text such as "Moyen Âge" or "AÇÃO" does not trigger the warning, while `Ã©` or `Â°` does.

### Data Issues Log

In addition to the migration report, transformation tasks generate a **data issues log** as a TSV file:

```
reports/data_issues_log_<timestamp>_<task_name>.tsv
```

This file contains per-record issues with columns for:
- Record identifier (legacy ID, barcode or row number; a record with several legacy IDs shows the first)
- Issue type
- Issue description
- Affected field

When the task configuration has `"logIssueCodes": true` (default `false`), issues that are logged
with a code get the code as a fifth column. Lines are labeled `RECORD FAILED` for issues that
failed the record and `DATA ISSUE` for the rest.

The issues can also be written from the report database in another language, or limited to one issue
code, with the `report` command. See [Get the data issues as a file](working_with_reports.md#get-the-data-issues-as-a-file).

Use this file to create targeted data cleaning task lists.

### Array object required-field handling

For mapping-file-based transformations, missing required fields inside object arrays are reported at item level:

- Items with legacy-sourced content but missing required fields are logged as field mapping issues and removed from the resulting record.
- Items containing only static mapped values (from `value`) and missing required fields are removed without creating a field mapping issue.

Where to look in reports:

- `FieldMappingErrors` section: item-level required-field problems with legacy content.
- `IncompleteSubPropertyRemoved` section: discarded incomplete array items.
- `Field Mapping Errors found` in `GeneralStatistics`: count of field mapping issues.

This behavior allows a record to continue transforming even when individual array items are invalid.

### Mapping Reports

Transformation tasks that use mapping files append a **mapping report** to the markdown report. This section shows:

- Total records processed
- FOLIO fields that were mapped and their frequency
- Legacy fields that were mapped and their frequency

This helps identify:
- Unmapped legacy fields that might contain valuable data
- FOLIO fields that were never populated

## Report Database

Alongside the markdown and JSON reports, every task writes a SQLite database,
`reports/.raw/<task_name>/migration_<timestamp>.sqlite`. It holds the report statistics, the
data issues, and, for the records that have issues, the legacy record itself. The database is
rebuilt each time the task runs, like the other report files. If it cannot be created, the task
logs a warning and carries on with the other outputs.

Statistics and issue messages are stored as translation keys and parameters, not as translated
text. The language of a report is therefore chosen when it is rendered, not when the task runs.

For how to use the database in practice (choosing a run, reports in other languages, exporting the
issues of one issue code and so on), see [Working with Reports](working_with_reports.md). This
section is the reference for the `report` options, the JSON output and the tables.

### Regenerating reports

The `report` subcommand renders a run from a task's report database. It does not need a FOLIO
connection or password. Give it the configuration file and the task name, as when running the task,
or a database file with `--db`:

```bash
folio-migration-tools report config.json transform_items --base_folder_path ./
```

[Working with Reports](working_with_reports.md) has examples for the common jobs, and describes how
a run is chosen and where the files are written. The options are:

| Option | Description |
|--------|-------------|
| `--base_folder_path` | The base folder of the migration project, if not set in the configuration. Also read from `FOLIO_MIGRATION_TOOLS_BASE_FOLDER_PATH` |
| `--run` | The run to use: the timestamp in the database file name, or `latest` |
| `--db` | Use this report database instead of looking up the task's |
| `--locale` | Comma-separated locales. Defaults to the report language set in the environment, or else the locale the run was made in. With several locales, `--output`, `--issues-tsv` or `--json-output` is required and the locale is added to each file name |
| `--output` | Write the markdown report to this file, or to the console if `-`, instead of the reports folder |
| `--reconciliation` | Print the outcome of the records per source file, and the failed records without a data issue, instead of writing a report. An issue logged with any of a record's legacy ids counts for that record |
| `--reconciliation-file` | Also write the outcome of every record, with its number of data issues and their codes, to a `.csv`, `.tsv`, `.sqlite` (or `.db`), `.duckdb` or `.parquet` file, and print the `--reconciliation` summary. A CSV or TSV header is in the report language, with the locale added to the file name if there are several. DuckDB and Parquet need the optional `duckdb` package. See [Write the full table to a file](working_with_reports.md#write-the-full-table-to-a-file) |
| `--issues-tsv` | Also write the data issues as TSV |
| `--issue-code` | With `--issues-tsv`, only write the issues with these issue codes, for example `USER-BARCODE-DUPLICATE`. Comma-separated, or repeat the option. An unknown code is an error |
| `--json-output` | Also write the statistics as JSON |
| `--json-localized` | Write the JSON as `{section: {label: count}}` with labels in the locale, instead of locale-neutral keys and parameters |
| `--list-sections` | List the section ids in the run, with the number of measures and the total count, and exit |
| `--sections`, `--exclude-sections` | Comma-separated section ids to include or leave out |
| `--require-complete` | Exit with an error, and write nothing, if the run did not complete (it failed, was interrupted, or is still running) |
| `--no-mapping` | Leave out the mapped FOLIO and legacy field tables |
| `--min-count` | Hide measures with a count below this |
| `--measure-contains` | Only show measures whose text contains this, ignoring case |
| `--config` | A JSON file with default values for the options above |

With no filters, the markdown report is identical to the one the task wrote, apart from the
finish time and elapsed time, which are the ones stored for the run.

The filter options can be kept in a JSON file and passed with `--config`. Keys are the option
names without the dashes, in snake_case or camelCase, and unknown keys are an error. Options
given on the command line take precedence over the file.

```json
{
  "locale": ["en", "fr"],
  "excludeSections": ["Trivia"],
  "minCount": 2,
  "mapping": false,
  "output": "report.md"
}
```

The locale-neutral JSON has this shape. `kind` is `key` for a translation key with its
parameters, `literal` for text that was never translated, and `composed` when `params.parts`
lists keys and text that are joined together.

```json
{
  "run": {"task_name": "transform_bibs", "started": "...", "finished": "...", "total_records": 10000},
  "sections": {
    "GeneralStatistics": [
      {"kind": "key", "key": "Records processed", "params": {}, "count": 10000}
    ]
  },
  "mapping": {"folio": {"title": [9900]}, "legacy": {"245": [10000, 9900]}}
}
```

### Tables

Every table except `schema_info` has a `run_id` that points to `run`. The database of a task
run holds one run. The renderer and the `report` subcommand use the latest one.

| Table | Contents |
|-------|----------|
| `schema_info` | The schema version |
| `run` | Task name and type, start and finish time, `status` (`running`, `completed`, `failed` or `interrupted`), tool version, the locale the task ran in, the task configuration with credentials removed (`config_json`), and the report title |
| `report_stat` | One row per section and measure: `section_id`, `measure_key`, `params_json`, `count`. `translated` is 1 for a translation key with parameters, 2 for a message composed of several keys and text, and 0 for text that was never translated |
| `report_stat_code` | The issue codes a counter counts: `run_id`, `section_id`, `measure_key` and `params_json` (the key of the `report_stat` row) plus `code_id`. One row per counter and code, for example each failure code behind a task's failed records counter. `report_stat.code_id` still holds the single code of a measure that has one |
| `mapping_stat` | The mapped FOLIO fields (`side = 'folio'`) and legacy fields (`side = 'legacy'`) with how many records had and mapped each |
| `data_issue` | One row per data issue, described below |
| `issue_code` | The codes used in the run: `code`, `category`, `severity` and `message_key`. Codes look like `HOLD-LOC-MULTIPLE` and never change meaning |
| `issue_group` | The issues grouped by code and identity, with `issue_count`, `record_count` and up to ten sample issues in `samples_json` |
| `legacy_record` | The legacy record behind one or more issues, stored once however many issues it has (`payload` is empty if capture is off, if masking could not be applied, or for a record with only `info` issues when `captureInfoIssueRecords` is `false`) |
| `record_legacy_id` | All the legacy ids of a record that has more than one, keyed by the record's position (`run_id`, `source_file`, `source_index`) and the id's `position` in the source (0 is the main id). Records with a single id have no rows, and row positions are never stored. The lookup index on `legacy_id` is built when the run closes, so it is missing from a database that is still being written |
| `reference_file`, `reference_content`, `reference_row` | The mapping and reference data files the task used, as they were when it ran |

#### Linking mapping counts to the mapping file row

In the mapping sections (for example `LocationMapping`, `MaterialTypeMapping`, `StatisticalCodeMapping`, `StatusMapping`), `measure_key` is a display label such as `main - ref -> Main Library`. Each count that came from a row of a captured mapping file also carries a link in `report_stat.params_json`:

```json
{"mapping_ref": {"key": ["main", "ref"], "role": "permanentLocationId", "row": 3}}
```

| Name | Meaning |
|------|---------|
| `role` | The `reference_file.role` of the mapping file the row came from |
| `key` | The legacy key values of that row, as strings in the file's column order (the columns that hold the FOLIO value, such as `folio_name` or `folio_id`, are not part of the key). For the item status map and the MARC holdings location map the key is the single `legacy_code` column. A wildcard row has `"*"` values |
| `row` | The `reference_row.row_index` of the row in that file |

The same label from two mapping files is stored as two rows, one per `role`, and the markdown report and the JSON statistics still show it as a single line with the summed count. `measure_key` and the rendered text are unchanged. The link is not written for counts that no map row produced (unmapped values using the default, values that are not to be mapped), nor when the map was not captured, so those rows have `params_json = '{}'`.

#### Data issues

| Column | Description |
|--------|-------------|
| `issue_type` | The category, such as `FIELD MAPPING FAILED` |
| `message_key`, `params_json`, `translated` | The message as a translation key and parameters. When `translated` is 0, `message_key` holds the literal text. When it is 2 (a message composed of several keys and text), `message_key` holds only the parts' translation keys joined with ` + `, never record data or translated text, and `params_json` holds the parts |
| `legacy_value` | The offending value |
| `record_id`, `record_id_kind` | The normalized id of the record, and what it is: `legacy_id`, `row_number`, `file_index` or `none`. The id is the first one in the source, which is the id the FOLIO UUID is built from. A row with no legacy id is stored as `row N` (`row_number`) and gets its legacy id once the mapper finds it. Barcodes passed by circulation tasks are stored as `legacy_id` |
| `record_id_raw` | The value as the task logged it, kept when it differs from `record_id` |
| `record_pk` | The `legacy_record` the issue belongs to, when one was captured |
| `code_id`, `group_id` | The `issue_code` and the `issue_group` of the issue. `code_id` is empty for issues from tasks that do not log codes yet |
| `location_kind`, `location_path` | Where in the record the problem is, if the task knows |
| `ts` | When the issue was logged, as integer milliseconds after `run.started` |

A `location_path` for `location_kind = 'marc'` is `TAG[OCCURRENCE]$CODE/SPAN`. Only the tag is
required. The occurrence is the zero-based position among fields with the same tag, and the span
is a zero-based, inclusive character position or range in the value: `245`, `245$a`, `245[0]$a`,
`LDR/05`, `008/35-37`. For `location_kind = 'column'` the path is the column name.

`legacy_record.format` is `marc` for a record stored as MARC21 (ISO 2709) bytes and `json` for a
row or object stored as a JSON object of column or key to value. The record is identified by
`source_file` and `source_index`, the zero-based position of the record in the file.

#### Example queries

```sql
-- The most common data issue messages
SELECT issue_type, message_key, COUNT(*) AS n
FROM data_issue GROUP BY issue_type, message_key ORDER BY n DESC LIMIT 20;

-- The records with a given issue code
SELECT DISTINCT d.record_id
FROM data_issue d JOIN issue_code c USING (code_id)
WHERE c.code = 'HOLD-LOC-MULTIPLE';

-- The issue groups, largest first
SELECT c.code, g.identity_json, g.issue_count, g.record_count
FROM issue_group g LEFT JOIN issue_code c USING (code_id)
ORDER BY g.issue_count DESC;

-- The issues on one record, whichever of its ids you have
WITH rec AS (
    SELECT run_id, source_file, source_index FROM record_outcome WHERE legacy_id = 'b1234567'
    UNION
    SELECT run_id, source_file, source_index FROM record_legacy_id WHERE legacy_id = 'b1234567'
    UNION
    SELECT run_id, source_file, source_index FROM legacy_record WHERE record_id = 'b1234567'
)
SELECT d.issue_type, d.message_key, d.location_path, d.legacy_value
FROM data_issue d
WHERE d.record_id = 'b1234567'
   OR d.record_pk IN (
        SELECT r.record_pk FROM legacy_record r JOIN rec USING (run_id, source_file, source_index))
   OR d.record_id IN (
        SELECT a.legacy_id FROM record_legacy_id a JOIN rec USING (run_id, source_file, source_index));

-- MARC records with a problem in the 245 field
SELECT r.source_file, r.source_index, d.location_path, d.legacy_value
FROM data_issue d JOIN legacy_record r USING (record_pk)
WHERE d.location_kind = 'marc' AND d.location_path LIKE '245%';
```

The database is plain SQLite, so it can be read from any language. With
[polars](https://pola.rs):

```python
import polars as pl

issues = pl.read_database_uri(
    "SELECT issue_type, message_key, record_id FROM data_issue",
    "sqlite:///reports/.raw/<task_name>/migration_<timestamp>.sqlite",
)
print(issues.group_by("message_key").len().sort("len", descending=True))
```

### Privacy

The stored legacy records can contain personal data, for example in user migrations. The
database sits in the same iteration folder as the logs and the data issues log, and should be
handled in the same way. Two task configuration options under `reportDatabase` limit what is
stored. Tasks that handle personal data (users, loans, requests, fees/fines and reserves) store
no legacy records unless you turn that on; all other tasks store them unless you turn it off:

```json
{
  "name": "transform_users",
  "migrationTaskType": "UserTransformer",
  "reportDatabase": {
    "captureLegacyRecords": true,
    "maskFields": ["ssn", "dateOfBirth"]
  }
}
```

- `captureLegacyRecords`: whether to store the legacy record (row, JSON object or MARC record)
  behind each data issue. Leave it out to use the task's default: off for the users, loans,
  requests, fees/fines and reserves tasks, on for the others. An explicit `true` or `false`
  always wins. Set `true` on a personal-data task only to troubleshoot: the task logs a warning
  at start, and the database must then be treated as holding personal data and not shared
  unmasked. Statistics and issue messages are stored whatever the setting, including each
  issue's record id and `legacy_value` (masked as described below).
- `maskFields`: column or key names for delimited and JSON data, or tags and subfields such as
  `100`, `245$a` or `008` for MARC. The values are replaced by a fixed token before anything is written, including
  the `legacy_value` and message parameters of issues raised on those fields, and this applies
  whether or not legacy records are captured. A masked `legacy_record` has `masked = 1` and a
  `mask_note` pointing to the source file and position of the original.

`reportDatabase` has two more options, which do not concern personal data:

- `captureInfoIssueRecords` (default `true`): set it to `false` to skip storing the legacy record
  of a record whose only data issues have the severity `info`: notices where nothing from the
  source record was lost, such as a MARC relator term with no matching FOLIO contributor type
  (the default mapping rules still keep the term in `contributorTypeText`). On a file with many such records, this keeps
  the database smaller and the task faster. The record is still in `legacy_record` with its ids, so its issues link to it, but its
  `payload` is empty. It is stored as soon as the record has an issue of another severity, or one
  without a code.
- `searchIndex` (default `false`): build the optional full-text search table `issue_fts` when the
  run finishes.

`reportDatabase` was called `reportPrivacy` before the report database was released. A task
configuration that still uses `reportPrivacy` is refused with a message, rather than having its
`maskFields` ignored.

Masking does not cover:

- **Legacy ids.** Record ids, `record_legacy_id.legacy_id` and the legacy-to-FOLIO links are stored
  as they are, even if the id column is listed in `maskFields`, so that records can be looked
  up. If an id is
  itself personal data (a barcode or username used as the id), treat the database as holding
  personal data.
- Free text inside composed message parts that is not an exact masked value.
- Error messages returned by FOLIO.

## Using Reports for Data Cleaning

### Recommended Workflow

1. **Run an initial transformation** on a sample or full dataset
2. **Review the migration report** for high-level statistics
3. **Check the data issues log** for specific record problems
4. **Prioritize fixes** based on frequency counts in the report
5. **Clean source data** or adjust mapping files
6. **Re-run the transformation** and compare reports
7. **Iterate** until data quality meets requirements

### Common Statistics to Watch

| Statistic | What to Look For |
|-----------|------------------|
| Failed records | Should be 0 or very low percentage |
| Unmapped values | May indicate missing reference data mappings |
| Default fallback usage | High counts may indicate mapping gaps |
| Validation errors | Records that don't meet FOLIO schema requirements |

### Automating Report Analysis

The raw JSON reports enable automated analysis. Example use cases:

- **Trend tracking**: Compare statistics across migration iterations
- **Quality gates**: Fail CI/CD pipelines if error rates exceed thresholds
- **Dashboards**: Aggregate statistics for project status reporting
- **Alerting**: Notify team when specific error types appear

```python
# Example: Reading a raw JSON report
import json

with open("reports/.raw/raw_report_20260124_transform_bibs.json") as f:
    report = json.load(f)

total = report["GeneralStatistics"].get("Records processed", 0)
failed = report["GeneralStatistics"].get("Records with errors", 0)
success_rate = ((total - failed) / total) * 100 if total > 0 else 0

print(f"Success rate: {success_rate:.2f}%")
```
