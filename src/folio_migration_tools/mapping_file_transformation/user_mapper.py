"""Mapper for transforming user/patron data to FOLIO Users format.

Provides the UserMapper class for mapping legacy patron data to FOLIO User records
using configured mapping files.
"""

from __future__ import annotations

import csv
import json
import logging
import sys
from typing import TYPE_CHECKING

from dateutil.parser import parse
from folio_uuid.folio_namespaces import FOLIONamespaces
from folioclient import FolioClient

from folio_migration_tools.custom_exceptions import (
    TransformationProcessError,
    TransformationRecordFailedError,
)
from folio_migration_tools.helper import Helper
from folio_migration_tools.i18n_cache import i18n_t
from folio_migration_tools.mapping_file_transformation.mapping_file_mapper_base import (
    MappingFileMapperBase,
)
from folio_migration_tools.mapping_file_transformation.notes_mapper import NotesMapper
from folio_migration_tools.mapping_file_transformation.ref_data_mapping import (
    RefDataMapping,
)
from folio_migration_tools.report_store import without_current_record

if TYPE_CHECKING:
    from folio_migration_tools.migration_tasks.user_transformer import UserTransformer

logger = logging.getLogger(__name__)

DUPLICATE_ACTIONS = ("warn", "fail", "blank")
DUPLICATE_FIELD_CODES = {
    "barcode": "USER-BARCODE-DUPLICATE",
    "externalSystemId": "USER-EXTERNAL-SYSTEM-ID-DUPLICATE",
    "username": "USER-USERNAME-DUPLICATE",
}
DUPLICATE_CUSTOM_FIELD_CODE = "USER-CUSTOM-FIELD-DUPLICATE"


def _id_label(index_or_id) -> str:
    """A record's id(s) as text for a message parameter."""
    if isinstance(index_or_id, (list, tuple)):
        return ", ".join(str(i) for i in index_or_id if i not in (None, ""))
    return str(index_or_id)


class UserMapper(MappingFileMapperBase):
    task_config: "UserTransformer.TaskConfiguration"
    FAILED_RECORDS_MEASURE = "Records failed"

    def __init__(
        self,
        folio_client: FolioClient,
        task_config,
        library_config,
        user_map,
        departments_mapping,
        groups_map,
    ):
        """Initialize UserMapper for user transformations.

        Args:
            folio_client (FolioClient): FOLIO API client.
            task_config: Task configuration for users migration.
            library_config: Library configuration.
            user_map: Mapping configuration for user fields.
            departments_mapping: Mapping of legacy to FOLIO departments.
            groups_map: Mapping of legacy to FOLIO user groups.
        """
        try:
            user_schema = folio_client.get_from_github(
                "folio-org", "mod-user-import", "/ramls/schemas/userdataimport.json"
            )

            user_schema["properties"]["requestPreference"] = folio_client.get_from_github(
                "folio-org", "mod-user-import", "/ramls/schemas/userImportRequestPreference.json"
            )

            super().__init__(
                folio_client,
                user_schema,
                user_map,
                None,
                FOLIONamespaces.users,
                library_config,
                task_config,
            )
            self.task_config = task_config
            self.notes_mapper: NotesMapper = NotesMapper(
                self.library_configuration,
                None,
                self.folio_client,
                self.record_map,
                FOLIONamespaces.users,
                True,
            )
            self.notes_mapper.migration_report = self.migration_report
            self.departments_mapping = self.setup_departments_mapping(departments_mapping)
            self.groups_mapping = self.setup_groups_mapping(groups_map)

            for m in self.record_map["data"]:
                if m["folio_field"].startswith("customFields"):
                    if "properties" not in self.schema["properties"]["customFields"]:
                        self.schema["properties"]["customFields"]["properties"] = {}
                    custom_field_prop_name = m["folio_field"].split(".")[-1]
                    self.schema["properties"]["customFields"]["properties"][
                        custom_field_prop_name
                    ] = {"type": "string", "description": "dynamically added custom prop"}

            self.setup_duplicate_checks(task_config)

            logger.info("Init done.")
        except TransformationProcessError as tpe:
            logger.critical(tpe)
            print(f"\n{tpe.message}\t{tpe.data_value}")
            sys.exit(1)

    def setup_duplicate_checks(self, task_config):
        """Read the duplicate value settings and check that the custom fields are mapped.

        Raises:
            TransformationProcessError: If a configured custom field refId is not mapped.
        """
        # A task configuration without these options (a test double, for example) means
        # the defaults: warn, and no custom fields.
        action = getattr(task_config, "duplicate_value_action", "warn")
        self.duplicate_action = action if action in DUPLICATE_ACTIONS else "warn"
        ref_ids = getattr(task_config, "duplicate_check_custom_field_ref_ids", [])
        self.duplicate_custom_field_ref_ids = (
            list(ref_ids) if isinstance(ref_ids, (list, tuple)) else []
        )
        mapped_ref_ids = {
            m["folio_field"].split(".")[-1]
            for m in self.record_map["data"]
            if m["folio_field"].startswith("customFields")
        }
        unmapped = [r for r in self.duplicate_custom_field_ref_ids if r not in mapped_ref_ids]
        if unmapped:
            raise TransformationProcessError(
                "",
                "duplicateCheckCustomFieldRefIds contains custom fields that are not mapped"
                " in the user mapping file",
                ", ".join(unmapped),
            )
        # The first user to have each value of each checked field, to spot later duplicates:
        # {field: {normalized value: (legacy id, original value)}}
        self._first_seen: dict[str, dict[str, tuple]] = {}
        # (field, normalized value) pairs whose first user has already been flagged, so a
        # value shared by three or more users flags the first user only once
        self._first_flagged: set[tuple[str, str]] = set()

    def _duplicate_candidates(self, folio_user) -> list[tuple[str, str, str]]:
        """The (field, issue code, value) triples of a mapped user that are checked."""
        candidates = []
        for field, code in DUPLICATE_FIELD_CODES.items():
            if field == "username" and self.task_config.remove_username:
                continue
            if isinstance(value := folio_user.get(field), str):
                candidates.append((field, code, value))
        custom_fields = folio_user.get("customFields") or {}
        for ref_id in self.duplicate_custom_field_ref_ids:
            value = custom_fields.get(ref_id)
            if isinstance(value, (int, float)) and not isinstance(value, bool):
                value = str(value)
            if isinstance(value, str):
                candidates.append((ref_id, DUPLICATE_CUSTOM_FIELD_CODE, value))
        return candidates

    def check_duplicate_values(self, folio_user, index_or_id):
        """Flag a user's values that an earlier user already had.

        The values are the barcode, externalSystemId, username and the custom fields in
        duplicate_check_custom_field_ref_ids. They are compared ignoring case and surrounding
        whitespace, and empty values are ignored. A duplicate is logged for the user and, the
        first time a value repeats, for the earlier user that had it. The action is set by
        duplicate_value_action: warn keeps
        the values, blank removes the repeated values from this user, and fail raises
        TransformationRecordFailedError. A failed user does not claim any values.
        """
        collisions, new_values = self._split_duplicate_candidates(folio_user)
        self._log_duplicate_collisions(collisions, index_or_id)
        if collisions and self.duplicate_action == "fail":
            field, code, raw, _, (first_id, _) = collisions[0]
            raise TransformationRecordFailedError(
                index_or_id, data_value=raw, code=code, field=field, other=_id_label(first_id)
            )
        if collisions and self.duplicate_action == "blank":
            self._blank_duplicate_values(folio_user, collisions)
        for field, norm, raw in new_values:
            self._first_seen.setdefault(field, {})[norm] = (index_or_id, raw)

    def _split_duplicate_candidates(self, folio_user) -> tuple:
        """Split the user's values into (collisions, new values) against the values seen so far.

        A collision is (field, code, raw value, normalized value, (first user id, first raw
        value)); a new value is (field, normalized value, raw value). Empty values are skipped.
        """
        collisions = []
        new_values = []
        for field, code, raw in self._duplicate_candidates(folio_user):
            norm = raw.strip().lower()
            if not norm:
                continue
            if first := self._first_seen.get(field, {}).get(norm):
                collisions.append((field, code, raw, norm, first))
            else:
                new_values.append((field, norm, raw))
        return collisions, new_values

    def _log_duplicate_collisions(self, collisions: list, index_or_id):
        """Log each collision for this user, and once per value for the earlier user."""
        for field, code, raw, norm, (first_id, first_raw) in collisions:
            Helper.log_issue(code, index_or_id, raw, field=field, other=_id_label(first_id))
            if (field, norm) not in self._first_flagged:
                self._first_flagged.add((field, norm))
                with without_current_record():
                    Helper.log_issue(
                        code, first_id, first_raw, field=field, other=_id_label(index_or_id)
                    )

    def _blank_duplicate_values(self, folio_user, collisions: list):
        """Remove the repeated values from the user, and the custom fields if none is left."""
        custom_fields = folio_user.get("customFields", {})
        for field, _, _, _, _ in collisions:
            if field in DUPLICATE_FIELD_CODES:
                del folio_user[field]
            else:
                del custom_fields[field]
            self.migration_report.add_general_statistics(i18n_t("Duplicate values blanked"))
        if "customFields" in folio_user and not custom_fields:
            del folio_user["customFields"]

    def perform_additional_mapping(self, legacy_user, folio_user, index_or_id):
        self.notes_mapper.map_notes(
            legacy_user, index_or_id, folio_user["id"], FOLIONamespaces.users
        )
        if "personal" not in folio_user:
            folio_user["personal"] = {}
        folio_user["personal"]["preferredContactTypeId"] = "email"
        folio_user.setdefault("active", True)
        if folio_user.get("requestPreference"):
            folio_user["requestPreference"].update(
                {
                    "holdShelf": True,
                    "delivery": False,
                }
            )
        else:
            folio_user["requestPreference"] = {
                "holdShelf": True,
                "delivery": False,
            }

        clean_folio_object = self.validate_required_properties(
            index_or_id, folio_user, self.schema, FOLIONamespaces.users
        )
        if not clean_folio_object.get("personal", {}).get("lastName", ""):
            raise TransformationRecordFailedError(
                index_or_id, data_value="", code="USER-LAST-NAME-MISSING"
            )

        if "preferredFirstName" in clean_folio_object.get(
            "personal", {}
        ) and not clean_folio_object.get("personal", {}).get("preferredFirstName", ""):
            del clean_folio_object["personal"]["preferredFirstName"]

        self.check_duplicate_values(clean_folio_object, index_or_id)

        if self.task_config.remove_id_and_request_preferences:
            del clean_folio_object["id"]
            del clean_folio_object["requestPreference"]

        if self.task_config.remove_request_preferences:
            del clean_folio_object["requestPreference"]

        if self.task_config.remove_username:
            del clean_folio_object["username"]

        self.report_folio_mapping_no_schema(clean_folio_object)
        self.report_legacy_mapping_no_schema(legacy_user)

        return clean_folio_object

    @staticmethod
    def get_users(source_file, file_format: str):
        csv.register_dialect("tsv", delimiter="\t")
        if file_format == "tsv":
            reader = csv.DictReader(source_file, dialect="tsv")
        else:  # Assume csv
            reader = csv.DictReader(source_file)
        for idx, row in enumerate(reader):
            if len(row.keys()) < 3:
                raise TransformationProcessError(
                    idx, "something is wrong source file row", json.dumps(row)
                )
            yield row

    def get_prop(self, legacy_object, folio_prop_name, index_or_id, schema_default_value):
        mapped_value = super().get_prop(
            legacy_object, folio_prop_name, index_or_id, schema_default_value
        )
        if folio_prop_name == "personal.addresses.id":
            return ""
        elif folio_prop_name == "patronGroup":
            if self.groups_mapping:
                return self.get_mapped_name(
                    self.groups_mapping,
                    legacy_object,
                    index_or_id,
                    False,
                )
            else:
                return mapped_value
        elif folio_prop_name.startswith("departments"):
            if not self.departments_mapping:
                raise TransformationProcessError(
                    "",
                    "No Departments mapping set up. Set up a departments mapping file "
                    " or remove the mapping of the Departments field",
                )
            if len(
                self.departments_mapping.mapped_legacy_keys
            ) == 1 and self.library_configuration.multi_field_delimiter in legacy_object.get(
                self.departments_mapping.mapped_legacy_keys[0], ""
            ):
                split_departments = legacy_object.get(
                    self.departments_mapping.mapped_legacy_keys[0], ""
                ).split(self.library_configuration.multi_field_delimiter)
                return self.library_configuration.multi_field_delimiter.join(
                    [
                        self.get_mapped_name(
                            self.departments_mapping,
                            {self.departments_mapping.mapped_legacy_keys[0]: dept},
                            index_or_id,
                            True,
                        )
                        for dept in split_departments
                    ]
                )
            else:
                return self.get_mapped_name(
                    self.departments_mapping,
                    legacy_object,
                    index_or_id,
                    True,
                )
        elif folio_prop_name in ["expirationDate", "enrollmentDate", "personal.dateOfBirth"]:
            return self.get_parsed_date(mapped_value, folio_prop_name)
        return mapped_value

    def get_parsed_date(self, mapped_value, folio_prop_name: str):
        try:
            if not mapped_value.strip():
                return ""
            format_date = parse(mapped_value, fuzzy=True)
            return format_date.isoformat()
        except Exception as ee:
            v = mapped_value
            logger.exception(f"{folio_prop_name} {v} could not be parsed: {ee}")
            fmt_string = i18n_t(
                "Parsing error! %{prop_name}: %{value}. The empty string was returned",
                prop_name=folio_prop_name,
                value=v,
            )
            self.migration_report.add("DateTimeConversions", fmt_string)
            return ""

    def setup_groups_mapping(self, groups_map):
        return (
            RefDataMapping(
                self.folio_client,
                "/groups",
                "usergroups",
                groups_map,
                "group",
                "UserGroupMapping",
            )
            if groups_map
            else None
        )

    def setup_departments_mapping(self, departments_mapping):
        return (
            RefDataMapping(
                self.folio_client,
                "/departments",
                "departments",
                departments_mapping,
                "name",
                "DepartmentsMapping",
            )
            if departments_mapping
            else None
        )
