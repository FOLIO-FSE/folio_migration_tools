"""Migration reporting and statistics tracking.

Provides the MigrationReport class for tracking migration statistics, errors,
and warnings during transformation and loading tasks. Generates markdown and
JSON formatted reports with categorized statistics.
"""

import json
import logging
from datetime import datetime, timezone

from folio_migration_tools.i18n_cache import i18n_t
from folio_migration_tools.report_store import get_active_store, track_report

logger = logging.getLogger(__name__)


class MigrationReport:
    """Class responsible for handling the migration report."""

    def __init__(self):
        """Initialize a new migration report for tracking statistics and issues."""
        self.report = {}
        self.stats = {}
        # {section: {measure: {params_json: count}}}: the part of a count that is tied to a
        # row of a mapping file (see mapping_ref_json). Does not change the report itself.
        self.links = {}
        # {(section, measure): code} for counts that came from logging an issue code
        self.codes = {}
        # {(section, measure): {codes}}: every issue code a counter counts, written to
        # report_stat_code. Filled once per code, not per issue.
        self.code_links = {}
        # (section, measure) of the counter of failed records, set by the task. Logging an
        # issue with a record_failed code adds one to it and ties the code to it.
        self.failed_measure = None
        # (source file, position) of the records already counted as failed
        self.failed_positions: set = set()
        # Issue counts go to the most recently created report, with or without a database
        track_report(self)
        if store := get_active_store():
            store.register_report(self)

    def add(self, blurb_id, measure_to_add, number=1, link=None, code=None):
        """Add section header and values to migration report.

        Args:
            blurb_id (string): ID of Blurb in translations file
            measure_to_add (_type_): _description_
            number (int, optional): _description_. Defaults to 1.
            link (str, optional): params_json from mapping_ref_json, to record which row of
                a mapping file produced this count. Only affects the report database.
            code (str, optional): the issue code whose logging produced this count. Only
                affects the report database.
        """
        try:
            self.report[blurb_id][measure_to_add] += number
        except KeyError:
            if blurb_id not in self.report:
                self.report[blurb_id] = {"blurb_id": blurb_id}
            if measure_to_add not in self.report[blurb_id]:
                self.report[blurb_id][measure_to_add] = number
        if code is not None:
            self.codes[(blurb_id, measure_to_add)] = code
        if link is not None:
            linked = self.links.setdefault(blurb_id, {}).setdefault(measure_to_add, {})
            linked[link] = linked.get(link, 0) + number

    def set_failed_counter(self, blurb_id, measure):
        """Declare the counter of failed records of this task.

        The first record_failed issue (or failed record exception) logged for the current
        record adds one to it. Later failures of the same record do not, so it counts failed
        records rather than RECORD FAILED lines. A failure logged inside
        report_store.without_current_record(), such as a pre-validation issue about a barcode
        that several records use, is not counted: the records it affects are counted by their
        own failures.
        """
        self.failed_measure = (blurb_id, measure)

    def tie_code(self, blurb_id, measure, code):
        """Remember that the counter counts issues with this code."""
        self.code_links.setdefault((blurb_id, measure), set()).add(code)

    def set(self, blurb_id, measure_to_add: str, number: int):
        """Set a section value to a specific number.

        Args:
            blurb_id: The report section identifier.
            measure_to_add (str): The measure name to set.
            number (int): The value to set.
        """
        if blurb_id not in self.report:
            self.report[blurb_id] = {}
        self.report[blurb_id][measure_to_add] = number

    def add_general_statistics(self, measure_to_add: str):
        """Shortcut for adding to the first breakdown.

        Args:
            measure_to_add (str): _description_
        """
        self.add("GeneralStatistics", measure_to_add)

    def write_json_report(self, report_file):
        """Writes the raw migration report data to a JSON file.

        Args:
            report_file: An open file object to write the JSON data to
        """
        json.dump(self.report, report_file, indent=2)

    def write_migration_report(
        self,
        report_title,
        report_file,
        time_started: datetime,
    ):
        """Writes the migration report, including section headers, section blurbs, and values.

        Args:
            report_title (_type_):the header of the report.
            report_file (_type_):path to file
            time_started (datetime): The datetime stamp (in utc), of when the process started
        """
        time_finished = datetime.now(timezone.utc)
        if store := get_active_store():
            store.set_report_title(report_title)
        sections = []
        for a in self.report:
            # Sections created via set() have no blurb_id entry; the section key is the blurb id
            blurb_id = self.report[a].get("blurb_id") or a
            sections.append(
                (blurb_id, [(k, v) for k, v in self.report[a].items() if k != "blurb_id"])
            )
        report_file.write(
            render_report_markdown(report_title, time_started, time_finished, sections)
        )
        logger.info(f"Elapsed time: {time_finished - time_started}")

    def log_me(self):
        for a in self.report:
            blurb_id = self.report[a].get("blurb_id") or ""
            logger.info(f"{blurb_id}    ")
            logger.info("_______________")
            b = self.report[a]
            sortedlist = [(k, b[k]) for k in sorted(b, key=as_str) if k != "blurb_id"]
            for b in sortedlist:
                logger.info(f"{b[0] or 'EMPTY'} \t\t{b[1]:,}   ")


def render_report_markdown(
    report_title, time_started: datetime, time_finished: datetime, sections: list
) -> str:
    """Build the markdown report text.

    Shared by the in-memory report and the database renderer, so both produce the
    same layout.

    Args:
        report_title: The header of the report.
        time_started: When the process started.
        time_finished: When the process finished.
        sections: A list of (blurb_id, [(measure, count), ...]) in display order.
    """
    lines = [
        "# " + report_title,
        i18n_t("blurbs.Introduction.description"),
        "## " + i18n_t("Timings"),
        "",
        i18n_t("Measure") + " | " + i18n_t("Value"),
        "--- | ---:",
        i18n_t("Time Started:") + " | " + datetime.isoformat(time_started),
        i18n_t("Time Finished:") + " | " + datetime.isoformat(time_finished),
        i18n_t("Elapsed time:") + " | " + str(time_finished - time_started),
    ]
    text = "\n".join(lines)
    for blurb_id, measures in sections:
        text += "\n".join(
            [
                "",
                "## " + i18n_t(f"blurbs.{blurb_id}.title"),
                i18n_t(f"blurbs.{blurb_id}.description"),
                "<details><summary>"
                + i18n_t("Click to expand all %{count} things", count=len(measures))
                + "</summary>",
                "",
                i18n_t("Measure") + " | " + i18n_t("Count"),
                "--- | ---:",
            ]
            + [
                f"{k or 'EMPTY'} | {count:,}"
                for k, count in sorted(measures, key=lambda m: as_str(m[0]))
            ]
            + ["</details>", ""]
        )
    return text


def as_str(s):
    try:
        return str(s), ""
    except ValueError:
        return "", s
