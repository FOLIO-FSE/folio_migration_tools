"""Command line interface for regenerating reports from a report database.

Run as ``folio-migration-tools report <configuration_path> <task_name>`` to use the report
database of a task, or ``folio-migration-tools report --db <file>`` for a specific file.
Writes the markdown report and/or the data issues TSV and JSON statistics into the
iteration's reports folder, optionally in other locales or limited to some sections.
"""

import argparse
import json
import sqlite3
import sys
from os import environ
from pathlib import Path

import i18n
from pydantic import ValidationError, field_validator

from folio_migration_tools.config_file_load import merge_load
from folio_migration_tools.report_store import read_run
from folio_migration_tools.report_renderer import (
    load_i18n,
    ReportFilters,
    connect_readonly,
    find_databases,
    list_sections,
    write_issues_tsv,
    write_reconciliation,
    render_reconciliation,
    render_markdown,
    render_report_json,
    run_locale,
    run_notice_for_db,
    split_csv,
)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="folio-migration-tools report",
        description="Regenerate the migration report and data issues from the report database"
        " of a task (give the configuration path and task name) or of a file (--db).",
    )
    parser.add_argument(
        "--config",
        type=Path,
        help="JSON file with default values for the options below, e.g."
        ' {"locale": ["en", "fr"], "excludeSections": ["Trivia"], "minCount": 2,'
        ' "mapping": false}. Keys are the option names without the dashes, in snake_case'
        " or camelCase. Options given on the command line take precedence.",
    )
    parser.add_argument(
        "configuration_path",
        nargs="?",
        default=environ.get("FOLIO_MIGRATION_TOOLS_CONFIGURATION_PATH"),
        help="Path to the configuration file. Not needed with --db",
    )
    parser.add_argument(
        "task_name",
        nargs="?",
        default=environ.get("FOLIO_MIGRATION_TOOLS_TASK_NAME"),
        help="Name of the task to report on. Not needed with --db",
    )
    parser.add_argument(
        "--base_folder_path",
        default=environ.get("FOLIO_MIGRATION_TOOLS_BASE_FOLDER_PATH"),
        help="Path to the base folder of the library, as for running a task",
    )
    parser.add_argument(
        "--run",
        help="Which run of the task to report on, as the timestamp in the report database"
        " file name (e.g. 20261023-101500), or 'latest'. If the task has several runs and"
        " this is not given, you are asked to choose.",
    )
    parser.add_argument(
        "--db",
        type=Path,
        help="Path to a report .sqlite file, instead of looking up the task's database",
    )
    parser.add_argument(
        "--locale",
        type=split_csv,
        default=[],
        help="Locale(s) to render in, comma separated. One file is written per locale"
        " when --output is given. Defaults to the report language in the environment,"
        " or else the locale the run was made in.",
    )
    parser.add_argument("--sections", type=split_csv, help="Only include these section ids")
    parser.add_argument("--exclude-sections", type=split_csv, help="Leave out these section ids")
    parser.add_argument(
        "--no-mapping", action="store_true", help="Leave out the field mapping tables"
    )
    parser.add_argument("--min-count", type=int, default=0, help="Hide measures below this count")
    parser.add_argument(
        "--measure-contains", help="Only show measures whose text contains this (case-insensitive)"
    )
    parser.add_argument(
        "--list-sections", action="store_true", help="List the section ids in the run and exit"
    )
    parser.add_argument(
        "--output",
        type=Path,
        help="Write the markdown report here, or to stdout if '-'. Defaults to"
        " report<timestamp>_<task>_<locale>.md in the reports folder next to the database."
        " With several locales the locale is added to the file name (report.md ->"
        " report_fr.md).",
    )
    parser.add_argument(
        "--reconciliation",
        action="store_true",
        help="Print the outcome of each record per source file, and failed records without an "
        "issue, instead of writing a report",
    )
    parser.add_argument(
        "--reconciliation-file",
        type=Path,
        help="Also write the outcome of every record, with its number of data issues and issue"
        " codes, to this file, and print the --reconciliation summary. The format follows the"
        " extension: .csv, .tsv, .sqlite (or .db), .duckdb or .parquet (the last two need the"
        " duckdb package). A CSV or TSV header is in the report language, with the locale"
        " suffix as --output.",
    )
    parser.add_argument(
        "--issues-tsv",
        type=Path,
        help="Also write the data issues as a tab separated file. Locale suffix as --output.",
    )
    parser.add_argument(
        "--issue-code",
        dest="issue_codes",
        type=split_csv,
        action="extend",
        help="Only write the data issues with this issue code (e.g. USER-BARCODE-DUPLICATE) to"
        " --issues-tsv. Comma separated, or repeat the option, for several codes.",
    )
    parser.add_argument(
        "--json-output",
        type=Path,
        help="Also write the statistics as JSON. Locale suffix as --output.",
    )
    parser.add_argument(
        "--json-localized",
        action="store_true",
        help="Write the JSON with labels in the locale ({section: {label: count}}) instead"
        " of locale-neutral keys and params.",
    )
    parser.add_argument(
        "--require-complete",
        action="store_true",
        help="Exit with an error and write nothing if the run did not complete"
        " (failed, interrupted or still running)",
    )
    return parser


class ReportFilterConfig(ReportFilters):
    """The options that can be set in a ``--config`` file."""

    locale: list[str] = []
    output: Path | None = None
    reconciliation_file: Path | None = None
    issues_tsv: Path | None = None
    issue_codes: list[str] = []
    json_output: Path | None = None
    json_localized: bool = False

    @field_validator("locale", "issue_codes", mode="before")
    @classmethod
    def _split_locale(cls, value):
        return split_csv(value) if isinstance(value, str) else value


def load_config(path: Path) -> dict:
    """Read a filter config file and return it as argparse defaults.

    Raises:
        ValueError: If the file is not a JSON object or has unknown or mistyped keys.
    """
    try:
        raw = json.loads(Path(path).read_text(encoding="utf-8"))
    except FileNotFoundError as ex:
        raise ValueError(f"Config file not found: {path}") from ex
    except json.JSONDecodeError as ex:
        raise ValueError(f"Config file {path} is not valid JSON: {ex}") from ex
    if not isinstance(raw, dict):
        raise ValueError(f"Config file {path} must contain a JSON object")
    try:
        config = ReportFilterConfig.model_validate(raw)
    except ValidationError as ex:
        problems = "; ".join(
            f"{'.'.join(str(part) for part in err['loc'])}: {err['msg']}" for err in ex.errors()
        )
        raise ValueError(f"Invalid config file {path}: {problems}") from ex
    defaults = config.model_dump(exclude_unset=True)
    if "mapping" in defaults:
        defaults["no_mapping"] = not defaults.pop("mapping")
    return defaults


def _status_suffix(path: Path) -> str:
    """The run status for the run chooser, or nothing if it cannot be read."""
    try:
        conn = connect_readonly(path)
        try:
            return f" ({read_run(conn)['status']})"
        finally:
            conn.close()
    except (ValueError, sqlite3.Error, OSError):
        return ""


def _choose_run(task_name: str, databases: list[tuple[str, Path]]) -> Path:
    if not sys.stdin.isatty():
        runs = ", ".join(run or path.name for run, path in databases)
        raise ValueError(
            f"{task_name} has several runs: {runs}. Use --run <timestamp> or --run latest"
        )
    print(f"{task_name} has {len(databases)} runs:", file=sys.stderr)
    for number, (run, path) in enumerate(databases, 1):
        print(f"  {number}. {run or path.name}{_status_suffix(path)}", file=sys.stderr)
    while True:
        answer = input(f"Which run? [1-{len(databases)}, a timestamp, or Enter for latest] ")
        answer = answer.strip()
        if answer in ("", "latest"):
            return databases[-1][1]
        if answer.isdigit() and 1 <= int(answer) <= len(databases):
            return databases[int(answer) - 1][1]
        for run, path in databases:
            if answer == run:
                return path
        print(f"Not a run: {answer}", file=sys.stderr)


def resolve_databases(args: argparse.Namespace) -> list[tuple[str, Path]]:
    """Find all report databases of a task from the configuration, oldest first.

    Uses ``configuration_path``, ``task_name`` and ``base_folder_path`` of ``args``.

    Raises:
        ValueError: If the task or its databases cannot be found.
    """
    if not (args.configuration_path and args.task_name):
        raise ValueError("Give a configuration path and task name, or --db")
    try:
        config = merge_load(args.configuration_path)
    except FileNotFoundError as ex:
        raise ValueError(f"Configuration file not found: {args.configuration_path}") from ex
    tasks = [t.get("name", "") for t in config.get("migrationTasks", [])]
    if args.task_name not in tasks:
        raise ValueError(
            f"Task name {args.task_name} not found in the configuration file."
            f" Use one of: {', '.join(tasks)}"
        )
    library = config.get("libraryInformation", {})
    base_folder = args.base_folder_path or library.get("baseFolder")
    iteration = library.get("iterationIdentifier")
    if not base_folder or not iteration:
        raise ValueError(
            "The base folder and iteration identifier are needed to find the report"
            " database. Give --base_folder_path and set iterationIdentifier in the configuration"
        )
    raw_folder = Path(base_folder) / "iterations" / iteration / "reports" / ".raw"
    databases = find_databases(raw_folder, args.task_name)
    if not databases:
        raise ValueError(f"No report database for {args.task_name} found in {raw_folder}")
    return databases


def resolve_db(args: argparse.Namespace) -> Path:
    """Find the report database to use from --db or the configuration and task name.

    Raises:
        ValueError: If the task or its database cannot be found, or the run is ambiguous.
    """
    if args.db:
        if args.run:
            raise ValueError("--run cannot be used with --db")
        return args.db
    databases = resolve_databases(args)
    if args.run and args.run != "latest":
        for run, path in databases:
            if args.run == run:
                return path
        runs = ", ".join(run or path.name for run, path in databases)
        raise ValueError(f"No run {args.run} for {args.task_name}. Available: {runs}")
    if args.run == "latest" or len(databases) == 1:
        return databases[-1][1]
    return _choose_run(args.task_name, databases)


def _default_output(db: Path, locale: str | None) -> Path:
    """The markdown report path in the reports folder that holds the database."""
    task = ""
    if db.parent.parent.name == ".raw":
        reports_folder = db.parent.parent.parent
        task = f"_{db.parent.name}"
    elif db.parent.name == ".raw":
        reports_folder = db.parent.parent
    else:
        reports_folder = db.parent
    stem = db.stem.removeprefix("migration")
    return reports_folder / f"report{stem}{task}_{locale or i18n.get('locale') or 'en'}.md"


def _target(path: Path, locale: str | None, several: bool) -> Path:
    if not several or not locale:
        return path
    return path.with_name(f"{path.stem}_{locale}{path.suffix}")


def _print_reconciliation(args: argparse.Namespace, db: Path, default_locale: str | None):
    """Print the reconciliation summary, and write the reconciliation file if one is asked for.

    A CSV or TSV file is written once per locale, as they have a header. SQLite and DuckDB
    files have fixed column names, so they do not depend on the locale and are written once.
    """
    print(render_reconciliation(db, (args.locale or [default_locale])[0]), end="")
    path: Path | None = args.reconciliation_file
    if path is None:
        return
    locales: list[str | None] = list(args.locale) or [default_locale]
    if path.suffix.lower() not in (".csv", ".tsv"):
        locales = locales[:1]
    for locale in locales:
        target = _target(path, locale, len(locales) > 1)
        count = write_reconciliation(db, target, locale)
        print(f"Wrote {count} records to {target}", file=sys.stderr)
        if count == 0:
            print("The task did not record the outcome of any record", file=sys.stderr)


def _print_sections(args: argparse.Namespace, db: Path, default_locale: str | None):
    """Print the sections of the report with their measure counts, for --list-sections."""
    for section_id, measures, total in list_sections(db, (args.locale or [default_locale])[0]):
        print(f"{section_id}\t{measures} measures\t{total} total")


def _check_output_options(args: argparse.Namespace, locales: list, to_stdout: bool):
    """Exit with a message if the output options contradict each other."""
    if len(locales) > 1 and to_stdout:
        sys.exit("--output - cannot be used with more than one locale")
    if args.issue_codes and not args.issues_tsv:
        sys.exit("--issue-code can only be used with --issues-tsv")


def _write_markdown_report(
    args: argparse.Namespace,
    db: Path,
    locale: str | None,
    filters: ReportFilters,
    several: bool,
    to_stdout: bool,
):
    """Render the markdown report for one locale to stdout, --output or the reports folder."""
    text = render_markdown(db, locale=locale, filters=filters)
    if to_stdout:
        print(text)
        return
    if args.output:
        target = _target(args.output, locale, several)
    else:
        target = _default_output(db, locale)
    target.write_text(text, encoding="utf-8")
    print(f"Wrote {target}", file=sys.stderr)


def _write_reports(args: argparse.Namespace, db: Path, locales: list):
    """Write the markdown report, issues TSV and JSON statistics that were asked for."""
    several = len(locales) > 1
    to_stdout = str(args.output) == "-"
    _check_output_options(args, locales, to_stdout)
    write_markdown = bool(args.output) or not (args.issues_tsv or args.json_output)
    filters = ReportFilters(
        sections=args.sections,
        exclude_sections=args.exclude_sections,
        mapping=not args.no_mapping,
        min_count=args.min_count,
        measure_contains=args.measure_contains,
    )
    for locale in locales:
        if write_markdown:
            _write_markdown_report(args, db, locale, filters, several, to_stdout)
        if args.issues_tsv:
            write_issues_tsv(
                db, _target(args.issues_tsv, locale, several), locale, args.issue_codes
            )
        if args.json_output:
            _target(args.json_output, locale, several).write_text(
                render_report_json(db, locale, filters, args.json_localized),
                encoding="utf-8",
            )


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    load_i18n()
    try:
        if args.config:
            parser.set_defaults(**load_config(args.config))
            args = parser.parse_args(argv)
        db = resolve_db(args)
        notice = run_notice_for_db(db, (args.locale or [None])[0])
        if notice:
            print(notice, file=sys.stderr)
            if args.require_complete:
                return 1
        default_locale = (
            None if environ.get("FOLIO_MIGRATION_TOOLS_REPORT_LANGUAGE") else run_locale(db)
        )
        if args.reconciliation or args.reconciliation_file:
            _print_reconciliation(args, db, default_locale)
        elif args.list_sections:
            _print_sections(args, db, default_locale)
        else:
            _write_reports(args, db, args.locale or [default_locale])
    except (ValueError, OSError, sqlite3.Error) as ex:
        print(ex, file=sys.stderr)
        return 1
    return 0
