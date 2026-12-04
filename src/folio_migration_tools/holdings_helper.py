"""Helper utilities specific to holdings transformations.

Provides the HoldingsHelper class with methods for holdings-specific validations
and transformations including location handling, call number processing, and
holdings notes management.
"""

import json
import logging
from pathlib import Path
from typing import Dict, List
from uuid import uuid4


from folio_migration_tools import custom_exceptions, helper
from folio_migration_tools.i18n_cache import i18n_t
from folio_migration_tools.migration_report import MigrationReport

logger = logging.getLogger(__name__)


class HoldingsHelper:
    @staticmethod
    def to_key(
        holdings_record: Dict,
        fields_criterias: List[str],
        migration_report: MigrationReport,
        holdings_type_id_to_exclude_from_merging: str = "Not set",
    ) -> str:
        """Create a unique key from holding field values for merging.

        fields_criterias are limited to the strings and UUID properties on the first level of
        the object. If the property is not found, or empty, it will be ignored.

        If the holdings type id is matched to holdings_type_id_to_exclude_from_merging,
        the key will be added with a uuid to prevent merging of this holding.

        Args:
            holdings_record (dict): The Holdingsrecord
            fields_criterias (list[str]): names of the properties of the holdingsrecord.
            migration_report (MigrationReport): Report to help reporting merge
            holdings_type_id_to_exclude_from_merging: (str): the holdings type UUID to exclude

        Raises:
            Exception: _description_

        Returns:
            str: _description_
        """
        try:
            values = []
            for fields_criteria in fields_criterias:
                v = holdings_record.get(fields_criteria, "")
                if not v:
                    migration_report.add(
                        "HoldingsMerging",
                        i18n_t(
                            "%{fields_criteria} empty or not set", fields_criteria=fields_criteria
                        ),
                    )
                values.append(v)

            if holdings_record.get("holdingsTypeId") == holdings_type_id_to_exclude_from_merging:
                values.append(str(uuid4()))
                migration_report.add(
                    "HoldingsMerging",
                    i18n_t("Holding prevented from merging by holdingsTypeId"),
                )
            return "-".join(values)
        except Exception as exception:
            logger.exception(json.dumps(holdings_record, indent=4))
            raise exception from exception

    @staticmethod
    def load_previously_generated_holdings(
        holdings_file_paths: List[Path],
        fields_criteria,
        migration_report: MigrationReport,
        holdings_type_id_to_exclude_from_merging: str = "Not set",
        merged_away_ids: dict[str, str] | None = None,
    ) -> dict:
        """Load previously generated holdings files into one dict keyed by merge key.

        All files are loaded in a single pass, so records that share a merge key are merged
        into the first one loaded, whether they come from the same file or different ones.

        Args:
            holdings_file_paths (list[Path]): The holdings files to load, in order.
            fields_criteria: The merge criteria used to build the keys.
            migration_report (MigrationReport): Report to help reporting merge
            holdings_type_id_to_exclude_from_merging (str): the holdings type UUID to exclude
            merged_away_ids (dict[str, str] | None): If given, filled with the UUID of each
                record merged into another one -> the key of the record it was merged into.

        Raises:
            TransformationProcessError: If any of the files does not exist.

        Returns:
            dict: The loaded holdings, keyed by merge key.
        """
        for holdings_file_path in holdings_file_paths:
            if not holdings_file_path.is_file():
                raise custom_exceptions.TransformationProcessError(
                    "", "File not found", holdings_file_path
                )
        logger.info(
            "Holdings type id to exclude is set to %s",
            holdings_type_id_to_exclude_from_merging,
        )
        prev_holdings: Dict = {}
        for holdings_file_path in holdings_file_paths:
            logger.info("Processing %s", holdings_file_path.name)
            with open(holdings_file_path) as holdings_file:
                for row in holdings_file:
                    stored_holding = json.loads(row.split("\t")[-1])
                    stored_key = HoldingsHelper.to_key(
                        stored_holding,
                        fields_criteria,
                        migration_report,
                        holdings_type_id_to_exclude_from_merging,
                    )
                    if stored_key in prev_holdings:
                        message = i18n_t(
                            "Previously stored holdings key from %{file} already exists in the "
                            "previously "
                            "stored Holdings. Either the files share holdings for the same key, "
                            "or you have "
                            "not used the same matching criterias (%{criteria}) as you did in "
                            "the previous "
                            "process. Records merged",
                            file=holdings_file_path.name,
                            criteria=fields_criteria,
                        )
                        helper.Helper.log_issue(
                            "HOLD-MERGE-KEY-EXISTS",
                            stored_holding["formerIds"],
                            stored_key,
                            file=holdings_file_path.name,
                            criteria=fields_criteria,
                        )
                        logger.warning(message)
                        if merged_away_ids is not None:
                            merged_away_ids[stored_holding["id"]] = stored_key
                        prev_holdings[stored_key] = HoldingsHelper.merge_holding(
                            prev_holdings[stored_key], stored_holding
                        )
                        migration_report.add(
                            "HoldingsMerging",
                            i18n_t(
                                "Duplicate key based on current merge criteria. Records merged"
                            ),
                        )
                    else:
                        migration_report.add(
                            "HoldingsMerging",
                            i18n_t("Previously transformed holdings record loaded"),
                        )
                        prev_holdings[stored_key] = stored_holding
        return prev_holdings

    @staticmethod
    def merge_holding(holdings_record: dict, incoming_holdings: dict) -> dict:
        extend_list("holdingsStatementsForIndexes", holdings_record, incoming_holdings, True)
        extend_list("holdingsStatements", holdings_record, incoming_holdings, True)
        extend_list("holdingsStatementsForSupplements", holdings_record, incoming_holdings, True)
        extend_list("notes", holdings_record, incoming_holdings)
        holdings_record["notes"] = dedupe(holdings_record.get("notes", []))
        extend_list("formerIds", holdings_record, incoming_holdings)
        extend_list("electronicAccess", holdings_record, incoming_holdings)
        HoldingsHelper.remove_empty_holdings_statements(holdings_record)
        merge_boolean("discoverySuppress", holdings_record, incoming_holdings)
        return holdings_record

    @staticmethod
    def remove_empty_holdings_statements(holdings_record: dict):
        keys = [
            "holdingsStatements",
            "holdingsStatementsForIndexes",
            "holdingsStatementsForSupplements",
        ]

        for key in keys:
            if key in holdings_record:
                temp_l = [stmt for stmt in holdings_record[key] if any(stmt.values())]
                holdings_record[key] = temp_l
            if key in holdings_record and not holdings_record.get(key, []):
                del holdings_record[key]

    @staticmethod
    def handle_notes(folio_object):
        if folio_object.get("notes", []):
            filtered_notes = []
            for note_obj in folio_object.get("notes", []):
                if not note_obj.get("holdingsNoteTypeId", ""):
                    raise custom_exceptions.TransformationProcessError(
                        folio_object.get("legacyIds", ""),
                        "Missing note type id mapping",
                        json.dumps(note_obj),
                    )
                elif note_obj.get("note", ""):
                    filtered_notes.append(note_obj)
            if filtered_notes:
                folio_object["notes"] = filtered_notes
            else:
                del folio_object["notes"]


def extend_list(
    prop_name: str, holdings_record: dict, incoming_holdings: dict, accept_dupe_items: bool = False
):
    temp = holdings_record.get(prop_name, [])
    all_already_in = all(i in temp for i in incoming_holdings.get(prop_name, []))
    for f in incoming_holdings.get(prop_name, []):
        if not all_already_in and (accept_dupe_items or f not in temp):
            temp.append(f)
    if temp:
        holdings_record[prop_name] = temp


def dedupe(list_of_dicts):
    return [dict(t) for t in {tuple(d.items()) for d in list_of_dicts}]


def merge_boolean(prop_name: str, holdings_record: dict, incoming_holdings: dict):
    if (
        holdings_record.get(prop_name, False) is True
        and incoming_holdings.get(prop_name, False) is True
    ):
        holdings_record[prop_name] = True
    else:
        holdings_record[prop_name] = False
