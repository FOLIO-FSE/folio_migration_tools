"""Mapper for transforming holdings data to FOLIO Holdings format.

Provides the HoldingsMapper class for mapping legacy holdings data to FOLIO Holdings
records using configured mapping files. Handles locations, call numbers, notes, and
bound-with relationships.
"""

from __future__ import annotations

import ast
import json
import logging
from typing import TYPE_CHECKING

from folio_uuid.folio_uuid import FOLIONamespaces
from folioclient import FolioClient

from folio_migration_tools.custom_exceptions import (
    TransformationProcessError,
    TransformationRecordFailedError,
)
from folio_migration_tools.i18n_cache import i18n_t
from folio_migration_tools.library_configuration import (
    FileDefinition,
    LibraryConfiguration,
)
from folio_migration_tools.mapping_file_transformation.mapping_file_mapper_base import (
    MappingFileMapperBase,
)
from folio_migration_tools.mapping_file_transformation.ref_data_mapping import (
    RefDataMapping,
)
from folio_migration_tools.utils import normalize_for_compare

if TYPE_CHECKING:
    from folio_migration_tools.migration_tasks.holdings_csv_transformer import (
        HoldingsCsvTransformer,
    )

logger = logging.getLogger(__name__)


class HoldingsMapper(MappingFileMapperBase):
    task_configuration: HoldingsCsvTransformer.TaskConfiguration

    def __init__(
        self,
        folio_client: FolioClient,
        holdings_map,
        location_map,
        call_number_type_map,
        instance_id_map,
        library_configuration: LibraryConfiguration,
        task_config: HoldingsCsvTransformer.TaskConfiguration,
        statistical_codes_map=None,
        holdings_note_type_map=None,
    ):
        """Initialize HoldingsMapper for holdings transformations.

        Args:
            folio_client (FolioClient): FOLIO API client.
            holdings_map: Mapping configuration for holdings fields.
            location_map: Mapping of legacy to FOLIO locations.
            call_number_type_map: Mapping of legacy to FOLIO call number types.
            instance_id_map: Mapping of legacy to FOLIO instance IDs.
            library_configuration (LibraryConfiguration): Library configuration.
            task_config (AbstractTaskConfiguration): Task configuration.
            statistical_codes_map: Mapping of legacy to FOLIO statistical codes.
            holdings_note_type_map: Mapping of legacy to FOLIO holdings note types.
        """
        holdings_schema = folio_client.get_holdings_schema()
        self.instance_id_map = instance_id_map
        super().__init__(
            folio_client,
            holdings_schema,
            holdings_map,
            statistical_codes_map,
            FOLIONamespaces.holdings,
            library_configuration,
            task_config,
        )
        self.holdings_map = holdings_map
        self.call_number_mapping: RefDataMapping | None = None

        self.location_mapping = RefDataMapping(
            self.folio_client,
            "/locations",
            "locations",
            location_map,
            "code",
            "LocationMapping",
        )
        if call_number_type_map:
            self.call_number_mapping = RefDataMapping(
                self.folio_client,
                "/call-number-types",
                "callNumberTypes",
                call_number_type_map,
                "name",
                "CallNumberTypeMapping",
            )
        elif self.task_configuration.default_call_number_type_name:
            logger.info(
                "No call number type map provided, setting default to '%s'.",
                self.task_configuration.default_call_number_type_name,
            )
            self.default_call_number_type_id = self.get_call_number_type_id_by_name(
                self.folio_client, self.task_configuration.default_call_number_type_name
            )
        self.holdings_sources = self.get_holdings_sources()
        self._holdings_note_types: dict = {
            normalize_for_compare(nt["name"]): nt["id"]
            for nt in self.folio_client.folio_get_all(
                "/holdings-note-types", "holdingsNoteTypes", "", 1000
            )
        }
        self._holdings_note_type_mapping: RefDataMapping | None = (
            RefDataMapping(
                self.folio_client,
                "/holdings-note-types",
                "holdingsNoteTypes",
                holdings_note_type_map,
                "name",
                "HoldingsNoteTypeMapping",
            )
            if holdings_note_type_map
            else None
        )
        # Validate that all hardcoded note type values in the mapping are valid
        self._validate_hardcoded_note_type_values(self._holdings_note_types, ".holdingsNoteTypeId")

    def get_holdings_sources(self):
        res = {}
        holdings_sources = list(
            self.folio_client.folio_get_all("/holdings-sources", "holdingsRecordsSources")
        )
        logger.info("Fetched %s holdingsRecordsSources from tenant", len(holdings_sources))
        res = {n["name"].upper(): n["id"] for n in holdings_sources}
        if "FOLIO" not in res:
            raise TransformationProcessError("", "No holdings source with name FOLIO in tenant")
        if "MARC" not in res:
            raise TransformationProcessError("", "No holdings source with name MARC in tenant")
        logger.info(json.dumps(res, indent=4))
        return res

    def apply_default_call_number_type(self, folio_rec):
        if (
            getattr(self, "default_call_number_type_id", None)
            and self.has_call_number_parts(folio_rec)
            and not folio_rec.get("callNumberTypeId")
        ):
            folio_rec["callNumberTypeId"] = self.default_call_number_type_id
            self.migration_report.add(
                "CallNumberTypeMapping",
                i18n_t("Unmapped (default applied)")
                + f" -> {self.task_configuration.default_call_number_type_name}",
            )

    def perform_additional_mappings(self, legacy_ids, folio_rec, file_def):
        self.apply_default_call_number_type(folio_rec)
        self.handle_suppression(folio_rec, file_def)
        self.map_statistical_codes(folio_rec, file_def)
        self.map_statistical_code_ids(legacy_ids, folio_rec)

    def handle_suppression(self, folio_record, file_def: FileDefinition):
        folio_record["discoverySuppress"] = file_def.discovery_suppressed
        self.migration_report.add(
            "Suppression",
            i18n_t("Suppressed from discovery") + f" = {folio_record['discoverySuppress']}",
        )

    def get_prop(self, legacy_item, folio_prop_name, index_or_id, schema_default_value):
        if folio_prop_name == "permanentLocationId":
            return self.get_location_id(legacy_item, index_or_id, folio_prop_name)
        elif folio_prop_name == "callNumberTypeId":
            return self.get_call_number_type_id(legacy_item, folio_prop_name, index_or_id)
        elif folio_prop_name.endswith(".holdingsNoteTypeId"):
            raw = super().get_prop(legacy_item, folio_prop_name, index_or_id, schema_default_value)
            return self._resolve_note_type_id(
                raw,
                self._holdings_note_types,
                folio_prop_name,
                index_or_id,
                self._holdings_note_type_mapping,
            )
        # elif folio_prop_name.startswith("statisticalCodeIds"):
        #     return self.get_statistical_code(legacy_item, folio_prop_name, index_or_id)

        mapped_value = super().get_prop(
            legacy_item, folio_prop_name, index_or_id, schema_default_value
        )
        if folio_prop_name == "callNumber":
            return self.get_call_number(mapped_value)
        elif folio_prop_name == "instanceId":
            return self.get_instance_ids(mapped_value, index_or_id)
        elif mapped_value:
            return mapped_value
        else:
            self.migration_report.add("UnmappedProperties", f"{folio_prop_name}")
            return ""

    def get_call_number(self, legacy_value):
        if legacy_value.startswith("[") and len(legacy_value.split(",")) > 1:
            self.migration_report.add_general_statistics(
                i18n_t("Bound-with items callnumber identified")
            )
            self.migration_report.add(
                "BoundWithMappings",
                i18n_t("Number of bib-level callnumbers in record")
                + f": {len(legacy_value.split(','))}",
            )
        if legacy_value.startswith("[") and len(legacy_value.split(",")) == 1:
            try:
                legacy_value = ast.literal_eval(str(legacy_value))[0]
            except (SyntaxError, ValueError):
                return legacy_value
        return legacy_value

    def get_location_id(
        self, legacy_item: dict, id_or_index, folio_prop_name, prevent_default=False
    ):
        return self.get_mapped_ref_data_value(
            self.location_mapping,
            legacy_item,
            id_or_index,
            folio_prop_name,
            prevent_default,
        )

    def get_call_number_type_id(self, legacy_item, folio_prop_name: str, id_or_index):
        if self.call_number_mapping is not None:
            return self.get_mapped_ref_data_value(
                self.call_number_mapping, legacy_item, id_or_index, folio_prop_name
            )
        self.migration_report.add("CallNumberTypeMapping", i18n_t("No Call Number Type Mapping"))
        return ""

    def get_instance_ids(self, legacy_value: str, index_or_id: str):
        # Returns a list of Id:s
        return_ids = []
        legacy_bib_ids = self.get_legacy_bib_ids(legacy_value, index_or_id)
        self.migration_report.add(
            "BoundWithMappings",
            i18n_t("Number of bib records referenced in item") + f": {len(legacy_bib_ids)}",
        )
        for legacy_instance_id in legacy_bib_ids:
            new_legacy_value = (
                f".{legacy_instance_id}"
                if legacy_instance_id.startswith("b")
                else legacy_instance_id
            )
            if (
                new_legacy_value not in self.instance_id_map
                and legacy_instance_id not in self.instance_id_map
            ):
                self.migration_report.add_general_statistics(
                    i18n_t("Records not matched to Instances")
                )
                raise TransformationRecordFailedError(
                    index_or_id, data_value=new_legacy_value, code="HOLD-BIB-ID-NOT-IN-MAP"
                )
            else:
                self.migration_report.add_general_statistics(
                    i18n_t("Records matched to Instances")
                )
                entry = self.instance_id_map.get(new_legacy_value, "") or self.instance_id_map.get(
                    legacy_instance_id
                )
                return_ids.append(entry[1])
        if any(return_ids):
            return return_ids
        else:
            raise TransformationRecordFailedError(
                index_or_id, data_value=legacy_value, code="HOLD-INSTANCE-ID-NOT-MAPPED"
            )

    def get_legacy_bib_ids(self, legacy_value: str, index_or_id: str) -> list[str]:
        if not legacy_value.startswith("["):
            return [legacy_value]
        try:
            new_legacy_values = ast.literal_eval(legacy_value)
            new_value_len = len(new_legacy_values)
            if new_value_len > 1:
                self.migration_report.add_general_statistics(
                    i18n_t("Bound-with items identified by bib id")
                )
                self.migration_report.add(
                    "GeneralStatistics",
                    i18n_t("Bib ids referenced in bound-with items"),
                    new_value_len,
                )
            return new_legacy_values
        except Exception as error:
            raise TransformationRecordFailedError(
                index_or_id,
                data_value=legacy_value,
                code="HOLD-INSTANCE-ID-PARSE-ERROR",
                error=str(error),
            ) from error
