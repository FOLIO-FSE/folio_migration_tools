"""General helper utilities for migration tasks.

Provides the Helper class with static utility methods for data validation,
mapping report generation, and common transformation operations used across
multiple migration tasks.
"""

import json
import logging
from datetime import datetime, timezone

from folio_migration_tools import issue_codes
from folio_migration_tools.i18n_cache import i18n_t
from folio_migration_tools.report_store import get_active_store


class Helper:
    @staticmethod
    def print_mapping_report(
        report_file, total_records: int, mapped_folio_fields, mapped_legacy_fields
    ):
        if store := get_active_store():
            try:
                store.write_mapping_stats(total_records, mapped_folio_fields, mapped_legacy_fields)
            except Exception as ex:  # a reporting failure must not stop a migration
                logging.getLogger(__name__).warning("Could not store mapping stats: %s", ex)
        report_file.write(
            Helper.render_mapping_report(total_records, mapped_folio_fields, mapped_legacy_fields)
        )

    @staticmethod
    def render_mapping_report(
        total_records: int, mapped_folio_fields, mapped_legacy_fields
    ) -> str:
        """Build the markdown of the mapped FOLIO and legacy field tables."""
        out = []
        details_start = (
            "<details><summary>" + i18n_t("Click to expand field report") + "</summary>\n\n"
        )
        details_end = "</details>\n"
        out.append("\n## " + i18n_t("Mapped FOLIO fields") + "\n")

        d_sorted = {k: mapped_folio_fields[k] for k in sorted(mapped_folio_fields)}
        out.append(details_start)
        columns = [i18n_t("FOLIO Field"), i18n_t("Mapped"), i18n_t("Unmapped")]
        out.append(" | ".join(columns) + "\n")
        out.append("|".join(len(columns) * ["---"]) + "\n")
        for k, v in d_sorted.items():
            unmapped = max(total_records - v[0], 0)
            mapped = v[0]
            mp = mapped / total_records if total_records else 0
            mapped_per = "{:.0%}".format(max(mp, 0))
            up = unmapped / total_records if total_records else 0
            unmapped_per = "{:.0%}".format(max(up, 0))
            out.append(
                f"{k} | {max(mapped, 0):,} ({mapped_per}) | {unmapped:,} ({unmapped_per}) \n"
            )
        out.append(details_end)

        out.append("\n## " + i18n_t("Mapped Legacy fields") + "\n")

        d_sorted = {k: mapped_legacy_fields[k] for k in sorted(mapped_legacy_fields)}
        out.append(details_start)
        columns = [i18n_t("Legacy Field"), i18n_t("Present"), i18n_t("Mapped"), i18n_t("Unmapped")]
        out.append("|".join(columns) + "\n")
        out.append("|".join(len(columns) * ["---"]) + "\n")
        for k, v in d_sorted.items():
            present = v[0]
            present_per = "{:.1%}".format(present / total_records if total_records else 0)
            unmapped = present - v[1]
            mapped = v[1]
            mp = mapped / total_records if total_records else 0
            mapped_per = "{:.0%}".format(max(mp, 0))
            out.append(
                f"{k} | {max(present, 0):,} ({present_per}) | {max(mapped, 0):,} "
                f"({mapped_per}) | {unmapped:,}  \n"
            )
        out.append(details_end)

        return "".join(out)

    @staticmethod
    def log_data_issue(index_or_id, message, legacy_value, location=None):
        logging.log(26, "DATA ISSUE\t%s\t%s\t%s", index_or_id, message, legacy_value)
        Helper._store_data_issue("DATA ISSUE", index_or_id, message, legacy_value, location)

    @staticmethod
    def log_data_issue_failed(index_or_id, message, legacy_value, location=None):
        logging.log(26, "RECORD FAILED\t%s\t%s\t%s", index_or_id, message, legacy_value)
        Helper._store_data_issue("RECORD FAILED", index_or_id, message, legacy_value, location)

    @staticmethod
    def log_issue(code, index_or_id, legacy_value, location=None, **params):
        """Log a data issue by its code, to the data issues log and the report database.

        The message is the translation of the code's message key with params. The log line
        has the same four columns as always, with the label given by the code's severity,
        plus the code as a fifth column if the task configuration asks for it.

        Args:
            code: A code in issue_codes.REGISTRY.
            index_or_id: The legacy id(s) of the record, or its position.
            legacy_value: The value that caused the issue.
            location: An optional (kind, path) tuple, see report_store.marc_location.
            **params: The parameters of the message.

        Raises:
            ValueError: If the code is not in the registry.
        """
        Helper.log_coded_issue(None, code, index_or_id, legacy_value, location, params)

    @staticmethod
    def log_coded_issue(label, code, index_or_id, legacy_value, location=None, params=None):
        """Log a coded issue with an explicit log label, or the severity's label if label is None.

        Used by log_issue and by the transformation exceptions, which keep their own labels.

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
        Helper._store_data_issue(label, index_or_id, message, legacy_value, location, issue_code)
        if issue_code.measure and (store := get_active_store()):
            try:
                store.count_issue_measure(issue_code)
            except Exception as ex:  # a reporting failure must not stop a migration
                logging.getLogger(__name__).warning("Could not count issue measure: %s", ex)
        return message

    @staticmethod
    def _store_data_issue(
        issue_type, index_or_id, message, legacy_value, location=None, issue_code=None
    ):
        """Mirror a data issue into the report database. Never raises.

        location is an optional (kind, path) tuple, see report_store.marc_location.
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
                    ts=datetime.now(timezone.utc).isoformat(),
                    issue_code=issue_code,
                )
            except Exception as ex:  # a reporting failure must not stop a migration
                logging.getLogger(__name__).warning("Could not store data issue: %s", ex)

    @staticmethod
    def write_to_file(file, folio_record):
        """Writes record to file.

        Args:
            file (_type_): _description_
            folio_record (_type_): _description_
        """
        file.write(f"{json.dumps(folio_record)}\n")
