"""Mapper for transforming course data to FOLIO Course Reserves format.

Provides the CoursesMapper class for mapping legacy course data to FOLIO course
records using configured mapping files. Handles course listings, instructors, and
term/department references.
"""

from typing import Any, Dict

from folio_uuid.folio_uuid import FOLIONamespaces, FolioUUID
from folioclient import FolioClient

from folio_migration_tools.custom_exceptions import TransformationRecordFailedError
from folio_migration_tools.i18n_cache import i18n_t
from folio_migration_tools.library_configuration import LibraryConfiguration
from folio_migration_tools.mapping_file_transformation.mapping_file_mapper_base import (
    MappingFileMapperBase,
)
from folio_migration_tools.mapping_file_transformation.notes_mapper import NotesMapper
from folio_migration_tools.mapping_file_transformation.ref_data_mapping import (
    RefDataMapping,
)


class CoursesMapper(MappingFileMapperBase):
    def __init__(
        self,
        folio_client: FolioClient,
        course_map,
        terms_map,
        departments_map,
        library_configuration: LibraryConfiguration,
        task_configuration,
    ):
        """Initialize CoursesMapper with mapping configurations.

        Args:
            folio_client (FolioClient): FOLIO API client.
            course_map: Course mapping configuration.
            terms_map: Academic terms mapping configuration.
            departments_map: Department mapping configuration.
            library_configuration (LibraryConfiguration): Library configuration.
            task_configuration: Task configuration for course migration.
        """
        self.folio_client: FolioClient = folio_client
        self.user_cache: dict = {}
        self.notes_mapper: NotesMapper = NotesMapper(
            library_configuration,
            None,
            self.folio_client,
            course_map,
            FOLIONamespaces.note,
            True,
        )
        self.composite_course_schema = self.get_composite_course_schema()
        super().__init__(
            folio_client,
            self.composite_course_schema,
            course_map,
            None,
            FOLIONamespaces.course,
            library_configuration,
            task_configuration,
        )
        self.notes_mapper.migration_report = self.migration_report
        self.course_map = course_map
        if terms_map:
            self.terms_map = RefDataMapping(
                self.folio_client,
                "/coursereserves/terms",
                "terms",
                terms_map,
                "name",
                "TermsMapping",
            )
        else:
            self.terms_map = None

        if departments_map:
            self.departments_map = RefDataMapping(
                self.folio_client,
                "/coursereserves/departments",
                "departments",
                departments_map,
                "name",
                "DepartmentsMapping",
            )
        else:
            self.departments_map = None

    def store_objects(self, composite_course):
        try:
            self.extradata_writer.write("courselisting", composite_course[0]["courselisting"])
            self.migration_report.add_general_statistics(i18n_t("Stored courselistings"))
            self.extradata_writer.write("course", composite_course[0]["course"])
            self.migration_report.add_general_statistics(i18n_t("Stored courses"))
            if "instructors" in composite_course[0] and any(composite_course[0]["instructors"]):
                for instructor in composite_course[0]["instructors"]:
                    self.extradata_writer.write("instructor", instructor)
                    self.migration_report.add_general_statistics(i18n_t("Stored instructors"))

        except Exception as ee:
            raise TransformationRecordFailedError(
                composite_course[1], data_value=ee, code="COURSE-STORE-FAILED"
            ) from ee

    def perform_additional_mappings(self, composite_course):
        try:
            # Assign deterministic ids to every object
            composite_course[0]["course"]["id"] = self.get_uuid(
                composite_course, FOLIONamespaces.course
            )
            composite_course[0]["courselisting"]["id"] = self.get_uuid(
                composite_course, FOLIONamespaces.course_listing
            )
            if "instructors" in composite_course[0] and any(composite_course[0]["instructors"]):
                for idx, instructor in enumerate(composite_course[0]["instructors"]):
                    instructor["id"] = self.get_uuid(
                        composite_course, FOLIONamespaces.instructor, idx
                    )
                    # Link instructor to course listing
                    instructor["courseListingId"] = composite_course[0]["courselisting"]["id"]
                    if self.task_configuration.look_up_instructor:
                        self.populate_instructor_from_users(instructor)
            else:
                self.migration_report.add_general_statistics(i18n_t("Missing Instructors"))

            # Link course to courselisting
            composite_course[0]["course"]["courseListingId"] = composite_course[0][
                "courselisting"
            ]["id"]

        except Exception as ee:
            raise TransformationRecordFailedError(
                composite_course[1], data_value=ee, code="COURSE-LINK-IDS-FAILED"
            ) from ee

    def get_uuid(self, composite_course, object_type: FOLIONamespaces, idx: int = 0):
        return str(
            FolioUUID(
                self.base_string_for_folio_uuid,
                object_type,
                composite_course[1] if idx == 0 else f"{composite_course[1]}_{idx}",
            )
        )

    def populate_instructor_from_users(self, instructor: dict):
        if instructor["userId"] not in self.user_cache:
            path = "/users"
            query = f'?query=(externalSystemId=="{instructor["userId"]}")'
            if user := next(self.folio_client.folio_get_all(path, "users", query), None):
                self.user_cache[instructor["userId"]] = user
        if user := self.user_cache.get(instructor["userId"], {}):
            instructor["userId"] = user.get("id", "")
            instructor["barcode"] = user.get("barcode", "")
            instructor["patronGroup"] = user.get("patronGroup", "")
        else:
            del instructor["userId"]

    def get_prop(self, legacy_item, folio_prop_name, index_or_id, schema_default_value):
        if folio_prop_name == "courselisting.termId":
            return self.get_mapped_ref_data_value(
                self.terms_map,
                legacy_item,
                folio_prop_name,
                index_or_id,
                False,
            )
        elif folio_prop_name == "course.departmentId":
            return self.get_mapped_ref_data_value(
                self.departments_map,
                legacy_item,
                folio_prop_name,
                index_or_id,
                False,
            )
        elif mapped_value := super().get_prop(
            legacy_item, folio_prop_name, index_or_id, schema_default_value
        ):
            return mapped_value
        else:
            self.migration_report.add("UnmappedProperties", f"{folio_prop_name}")
            return ""

    def get_composite_course_schema(self) -> Dict[str, Any]:
        if self:
            return {
                "properties": {
                    "course": self.folio_client.get_from_github(
                        "folio-org", "mod-courses", "/ramls/course.json"
                    ),
                    "courselisting": self.folio_client.get_from_github(
                        "folio-org", "mod-courses", "/ramls/courselisting.json"
                    ),
                    "instructors": {
                        "type": "array",
                        "items": self.folio_client.get_from_github(
                            "folio-org", "mod-courses", "/ramls/instructor.json"
                        ),
                    },
                }
            }
        else:
            return {
                "properties": {
                    "course": FolioClient.get_latest_from_github(
                        "folio-org", "mod-courses", "/ramls/course.json"
                    ),
                    "courselisting": FolioClient.get_latest_from_github(
                        "folio-org", "mod-courses", "/ramls/courselisting.json"
                    ),
                    "instructors": {
                        "type": "array",
                        "items": FolioClient.get_latest_from_github(
                            "folio-org", "mod-courses", "/ramls/instructor.json"
                        ),
                    },
                }
            }
