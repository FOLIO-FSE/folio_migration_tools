# Working with Reports

Every task writes its results to a report database as well as to the markdown report and the data issues log. The `report` command reads that database, so you can look at a run again without running the task: in another language, with only the parts you care about, or as a list of the records that have a particular problem. It does not need a FOLIO connection or a password.

This page is a guide to the common jobs. [Migration Reports](migration_reports.md) describes the reports in full, and its [Report Database](migration_reports.md#report-database) section lists every `report` option and every table.

## The basics

The command takes the same configuration file and task name as the task itself:

```bash
folio-migration-tools report config.json transform_users --base_folder_path ./
```

This writes the markdown report for the task's latest run to the iteration's `reports` folder, as `report_<timestamp>_<task_name>_<locale>.md`. It never overwrites the report the task wrote. An unknown task name is an error that lists the tasks in the configuration file.

To avoid typing the paths every time, set `FOLIO_MIGRATION_TOOLS_CONFIGURATION_PATH`, `FOLIO_MIGRATION_TOOLS_TASK_NAME` and `FOLIO_MIGRATION_TOOLS_BASE_FOLDER_PATH`, then run `folio-migration-tools report`.

## Choose a run

A task that has been run several times has one database per run, in `iterations/<iteration>/reports/.raw/<task_name>/`. By default the command uses the latest run. If you give neither `--run` nor `--db` and there are several runs, you are asked to pick one. Without a terminal, for example in a script, it stops and lists them instead.

```bash
# A run by the timestamp in the database file name
folio-migration-tools report config.json transform_users --run 20261023-101500

# A database file directly
folio-migration-tools report --db reports/.raw/transform_users/migration_20261023-101500.sqlite
```

If a run did not finish (it failed, was interrupted or is still going), the report starts with a notice saying so, and the counts are incomplete. Add `--require-complete` to make the command stop with an error and write nothing in that case, which is useful in scripts.

## Get the report in another language

The report is rendered when you ask for it, so one run can be reported in any available language. Give several locales to get one file for each:

```bash
folio-migration-tools report config.json transform_users --locale en,fr
```

This writes `..._en.md` and `..._fr.md`. Without `--locale`, the report language set in the environment is used, or else the language the task ran in.

## Show less

A report can be long. Use these to narrow it down:

```bash
# See which sections the run has, with the number of measures and the total count
folio-migration-tools report config.json transform_users --list-sections

# Only some sections, and only counts of 10 or more
folio-migration-tools report config.json transform_users --sections GeneralStatistics --min-count 10

# Without the field mapping tables
folio-migration-tools report config.json transform_users --no-mapping

# Only measures with "barcode" in the text
folio-migration-tools report config.json transform_users --measure-contains barcode
```

Options you use every time can be kept in a JSON file and passed with `--config`. See [Regenerating reports](migration_reports.md#regenerating-reports) for the format and the full list of options.

## Check that every record is accounted for

`--reconciliation` prints, for each source file, how many records were created, failed or merged. It also lists the records that failed without any data issue explaining why, which are the ones to look into first. An issue logged with any of a record's legacy ids counts for that record. If there are more than 100, the list is cut short and the total is still shown.

```bash
folio-migration-tools report config.json transform_users --reconciliation
```

Not every task records outcomes. For one that does not, the table has no rows.

### Write the full table to a file

To get a row for every record, not only the counts, add `--reconciliation-file`. The summary is printed as well, and the file is written next to it:

```bash
folio-migration-tools report config.json transform_users --reconciliation-file reconciliation.csv
```

The format follows the extension: `.csv`, `.tsv`, `.sqlite` (or `.sqlite3`, `.db`), `.duckdb` or `.parquet`. Each row is one source record:

| Column | Contents |
|--------|----------|
| `source_file`, `source_index` | The source file and the zero-based position of the record in it |
| `legacy_id` | The legacy id of the record, if it has one |
| `outcome` | `created`, `failed` or `merged` |
| `folio_id`, `hrid` | The FOLIO id and HRID of the record, for tasks that record them |
| `issue_count` | The number of data issues the record has |
| `issue_codes` | The distinct issue codes of those issues, separated by `;` |

A record that failed with an `issue_count` of 0 has no data issue linked to it, so the data issues log gives no reason for the failure. Start with these when checking for records that were lost.

The header of a CSV or TSV file is in the report language. With several `--locale` values you get one file for each, with the locale added to the file name, like the other outputs. The values are the same in every language. In the SQLite, DuckDB and Parquet formats the columns are always named as in the table above, whatever the language, so that they can be queried, and the integer columns are real integers. A SQLite or DuckDB file gets a table called `reconciliation`. If the table already exists in the file it is replaced and everything else in the file is left alone. A CSV, TSV or Parquet file is overwritten. Parquet files are compressed with zstd, which current readers support but some older ones do not.

Writing a DuckDB or Parquet file needs the optional `duckdb` package, which writes both. Install it with `pip install "folio_migration_tools[duckdb]"` (`[parquet]` installs the same thing). The other formats need nothing extra, and DuckDB can read the CSV and SQLite files directly if you prefer not to install it here.

## Get the data issues as a file

The [data issues log](migration_reports.md#data-issues-log) is written in the language the task ran in. To get the same issues as a tab-separated file, in any language:

```bash
folio-migration-tools report config.json transform_users --locale en --issues-tsv issues.tsv
```

The columns are the issue type, the record id, the message and the offending value.

### Only one kind of issue

Many data issues have an issue code, such as `USER-BARCODE-DUPLICATE` or `HOLD-LOC-UNMAPPED`. To see which codes a run used, set `logIssueCodes` to `true` in the task configuration and the codes are added to the data issues log, or list them from the database:

```bash
sqlite3 reports/.raw/transform_users/migration_20261023-101500.sqlite "SELECT code, severity FROM issue_code"
```

`--issue-code` limits the file to the issues with the codes you give, as a comma-separated list or by repeating the option:

```bash
# Every user that shares a barcode with another user
folio-migration-tools report config.json transform_users --issues-tsv dup_barcodes.tsv --issue-code USER-BARCODE-DUPLICATE

# Several kinds at once
folio-migration-tools report config.json transform_users --issues-tsv dups.tsv --issue-code USER-BARCODE-DUPLICATE,USER-USERNAME-DUPLICATE
```

A code that does not exist is an error, and no file is written. A code that exists but did not occur in the run gives an empty file. Issues logged without a code are not included when you filter, because there is nothing to match.

Open the file in a spreadsheet and sort on the last column to group the records that share a value.

## Get the statistics as JSON

```bash
folio-migration-tools report config.json transform_users --json-output stats.json
```

The keys and parameters are locale-neutral, so the file is stable across languages and suits scripts. Add `--json-localized` for labels in the chosen language instead. The structure is described under [Regenerating reports](migration_reports.md#regenerating-reports).

## Query the database yourself

The database is a plain SQLite file, so the `sqlite3` command line tool or any language with SQLite support can read it. This lists the ten most common data issue messages:

```bash
sqlite3 reports/.raw/transform_users/migration_20261023-101500.sqlite \
  "SELECT issue_type, message_key, COUNT(*) AS n FROM data_issue GROUP BY 1, 2 ORDER BY n DESC LIMIT 10"
```

The tables and columns, and more example queries, are in [Report Database](migration_reports.md#report-database).

## Personal data

The database holds issue messages and offending values for every task, so a barcode or username that is the subject of a data issue is in it. Handle it like the logs in the same folder. What else is stored, and how to limit and mask it, is described under [Privacy](migration_reports.md#privacy).
