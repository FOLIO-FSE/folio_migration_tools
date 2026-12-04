"""HRID (Human Readable ID) handling for MARC transformations.

Manages HRID generation and 001/003/035 field manipulation during MARC transformation.
Supports both FOLIO-generated HRIDs and preservation of legacy 001 fields as HRIDs.
Handles creation of 035 fields from previous 001/003 combinations.
"""

import json
import logging
from typing import Set

from folio_uuid import FOLIONamespaces
from folioclient import FolioClient
from pymarc import Field, Indicators, Record, Subfield

from folio_migration_tools.custom_exceptions import TransformationProcessError
from folio_migration_tools.helper import Helper
from folio_migration_tools.i18n_cache import i18n_t
from folio_migration_tools.library_configuration import HridHandling
from folio_migration_tools.migration_report import MigrationReport
from folio_migration_tools.report_store import marc_location

logger = logging.getLogger(__name__)


class HRIDHandler:
    def __init__(
        self,
        folio_client: FolioClient,
        handling: HridHandling,
        migration_report: MigrationReport,
        deactivate035_from001: bool,
    ):
        """Initialize HRID handler for managing FOLIO Human-Readable IDs.

        Args:
            folio_client (FolioClient): FOLIO API client.
            handling (HridHandling): HRID handling configuration.
            migration_report (MigrationReport): Report for tracking operations.
            deactivate035_from001 (bool): Whether to deactivate 035 fields derived from 001.
        """
        self.unique_001s: Set[str] = set()
        self.deactivate035_from001: bool = deactivate035_from001
        self.hrid_path = "/hrid-settings-storage/hrid-settings"
        self.folio_client: FolioClient = folio_client
        self.handling: HridHandling = handling
        self.migration_report: MigrationReport = migration_report
        self.hrid_settings = self.folio_client.folio_get_single_object(self.hrid_path)
        self.instance_hrid_prefix = self.hrid_settings["instances"].get("prefix", "")
        self.instance_hrid_counter = self.hrid_settings["instances"]["startNumber"]
        self.holdings_hrid_prefix = self.hrid_settings["holdings"].get("prefix", "")
        self.holdings_hrid_counter = self.hrid_settings["holdings"]["startNumber"]
        self.items_hrid_prefix = self.hrid_settings["items"].get("prefix", "")
        self.items_hrid_counter = self.hrid_settings["items"]["startNumber"]
        self.common_retain_leading_zeroes: bool = self.hrid_settings["commonRetainLeadingZeroes"]
        logger.info(f"HRID handling is set to: '{self.handling}'")

    def handle_hrid(
        self,
        namespace: FOLIONamespaces,
        folio_record: dict,
        marc_record: Record,
        legacy_ids: list[str],
    ) -> None:
        """Create HRID if not mapped. Add hrid as MARC record 001.

        Args:
            namespace (FOLIONamespaces): determening the type of hrid setting to update
            folio_record (dict): _description_
            marc_record (Record): _description_
            legacy_ids (list[str]): _description_

        Raises:
            TransformationProcessError: _description_
        """
        if self.enumerate_hrid(marc_record):
            self.generate_enumerated_hrid(folio_record, marc_record, legacy_ids, namespace)
        elif self.handling == HridHandling.preserve001:
            self.preserve_001_as_hrid(folio_record, marc_record, legacy_ids, namespace)
        else:
            raise TransformationProcessError("", f"Unknown HRID handling: {self.handling}")

    def generate_enumerated_hrid(
        self,
        folio_record: dict,
        marc_record: Record,
        legacy_ids: list[str],
        namespace: FOLIONamespaces,
    ):
        folio_record["hrid"] = self.get_next_hrid(namespace)
        new_001 = Field(tag="001", data=folio_record["hrid"])
        self.handle_035_generation(
            marc_record, legacy_ids, self.migration_report, self.deactivate035_from001
        )
        marc_record.add_ordered_field(new_001)
        self.migration_report.add("HridHandling", i18n_t("Created HRID using default settings"))

    def enumerate_hrid(self, marc_record):
        return self.handling == HridHandling.default or "001" not in marc_record

    def get_next_hrid(self, namespace: FOLIONamespaces):
        hrid = ""
        if namespace == FOLIONamespaces.instances:
            hrid = (
                f"{self.instance_hrid_prefix}"
                f"{self.generate_numeric_part(self.instance_hrid_counter)}"
            )
            self.instance_hrid_counter += 1
        elif namespace == FOLIONamespaces.holdings:
            hrid = (
                f"{self.holdings_hrid_prefix}"
                f"{self.generate_numeric_part(self.holdings_hrid_counter)}"
            )
            self.holdings_hrid_counter += 1
        else:
            raise TransformationProcessError("", "Unimplemented namespace")
        return hrid

    def generate_numeric_part(self, counter):
        return str(counter).zfill(11) if self.common_retain_leading_zeroes else str(counter)

    @staticmethod
    def handle_035_generation(
        marc_record: Record,
        legacy_ids,
        migration_report: MigrationReport,
        deactivate035_from001: bool,
        remove_001: bool = True,
    ):
        try:
            f_001 = marc_record["001"].value()
            f_003 = marc_record["003"].value().strip() if "003" in marc_record else ""
            migration_report.add(
                "HridHandling", i18n_t("Values in %{field}", field="003") + f": {f_003 or 'Empty'}"
            )

            if deactivate035_from001:
                migration_report.add("HridHandling", i18n_t("035 generation from 001 turned off"))
            else:
                str_035 = f"({f_003}){f_001}" if f_003 else f"{f_001}"
                new_035 = Field(
                    tag="035",
                    indicators=Indicators(*[" ", " "]),
                    subfields=[Subfield(code="a", value=str_035)],
                )

                # Don't add the 035 if an identical field already exists
                existing_035 = marc_record.get_fields("035")
                if not any(compare_fields(new_035, e) for e in existing_035):
                    marc_record.add_ordered_field(new_035)
                migration_report.add("HridHandling", i18n_t("Added 035 from 001"))
            if remove_001:
                marc_record.remove_fields("001", "003")

        except Exception:
            if "001" in marc_record:
                s = i18n_t("Failed to create %{to} from %{fro}", to="035", fro="001")
                migration_report.add("HridHandling", s)
                Helper.log_issue(
                    "HRID-035-FROM-001-FAILED",
                    legacy_ids,
                    marc_record["001"],
                    marc_location("001"),
                    to="035",
                    fro="001",
                )
            else:
                migration_report.add("HridHandling", i18n_t("Legacy bib records without 001"))

    def hrids_not_updated(self):
        return (
            self.hrid_settings["instances"]["startNumber"] == self.instance_hrid_counter
            and self.hrid_settings["holdings"]["startNumber"] == self.holdings_hrid_counter
            and self.hrid_settings["items"]["startNumber"] == self.items_hrid_counter
        )

    def store_hrid_settings(self):
        logger.info("Setting HRID counter to current")
        try:
            if self.hrids_not_updated():
                logger.info("NOT POSTing HRID settings, since did not change.")
                return

            self.hrid_settings["instances"]["startNumber"] = self.instance_hrid_counter
            self.hrid_settings["holdings"]["startNumber"] = self.holdings_hrid_counter
            self.hrid_settings["items"]["startNumber"] = self.items_hrid_counter
            with self.folio_client.get_folio_http_client() as http_client:
                resp = http_client.put(self.hrid_path, json=self.hrid_settings)
            resp.raise_for_status()
            logger.info("%s Successfully set HRID settings.", resp.status_code)
            a = self.folio_client.folio_get_single_object(self.hrid_path)
            logger.info("Current hrid settings: %s", json.dumps(a, indent=4))
        except Exception:
            logger.exception(
                f"Something went wrong when setting the HRID settings. "
                f"Update them manually. {json.dumps(self.hrid_settings)}"
            )

    def reset_instance_hrid_counter(self):
        logger.info("Resetting Instances HRID settings to 1")
        self.instance_hrid_counter = 1
        self.migration_report.set(
            "GeneralStatistics",
            i18n_t("Instances HRID starting number"),
            self.instance_hrid_counter,
        )
        self.store_hrid_settings()

    def reset_holdings_hrid_counter(self):
        logger.info("Resetting Holdings HRID settings to 1")
        self.holdings_hrid_counter = 1
        self.migration_report.set(
            "GeneralStatistics",
            i18n_t("Holdings HRID starting number"),
            self.holdings_hrid_counter,
        )
        self.store_hrid_settings()

    def reset_item_hrid_counter(self):
        logger.info("Resetting Items HRID settings to 1")
        self.items_hrid_counter = 1
        self.migration_report.set(
            "GeneralStatistics",
            i18n_t("Items HRID starting number"),
            self.items_hrid_counter,
        )
        self.store_hrid_settings()

    def preserve_001_as_hrid(
        self,
        folio_record: dict,
        marc_record: Record,
        legacy_ids: list[str],
        namespace: FOLIONamespaces,
    ):
        value = marc_record["001"].value()
        if value in self.unique_001s:
            self.migration_report.add(
                "HridHandling",
                i18n_t(
                    "Duplicate 001. Creating HRID instead.\n Previous 001 will be stored in a new "
                    "035 field"
                ),
            )
            self.handle_035_generation(
                marc_record, legacy_ids, self.migration_report, self.deactivate035_from001, False
            )
            Helper.log_issue("HRID-DUPLICATE-001", legacy_ids, value, marc_location("001"))
            folio_record["hrid"] = self.get_next_hrid(namespace)
            new_001 = Field(tag="001", data=folio_record["hrid"])
            marc_record.add_ordered_field(new_001)
            self.instance_hrid_counter += 1
        else:
            self.unique_001s.add(value)
            folio_record["hrid"] = value
            self.migration_report.add("HridHandling", i18n_t("Took HRID from 001"))


def compare_fields(field1: Field, field2: Field) -> bool:
    bool_compare = (
        field1.tag == field2.tag
        and field1.indicators == field2.indicators
        and field1.subfields == field2.subfields
    )
    return bool_compare
