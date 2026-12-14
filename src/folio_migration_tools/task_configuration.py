"""Base task configuration model.

Defines the abstract AbstractTaskConfiguration class that all migration task
configurations inherit from. Provides common configuration fields and utilities
for camelCase conversion for FOLIO API compatibility.
"""

from typing import Annotated

from humps import camelize
from pydantic import BaseModel, ConfigDict, Field, model_validator


def to_camel(string):
    return camelize(string)


class ReportDatabase(BaseModel):
    """Controls what the report database stores: legacy records, masking and search."""

    capture_legacy_records: Annotated[
        bool | None,
        Field(
            title="Capture legacy records",
            description=(
                "Store the legacy record (MARC record, delimited row or JSON object) for "
                "each record that has a data issue, so that issues can be reviewed in context. "
                "Leave unset to use the task's default: off for tasks that handle personal "
                "data (users, loans, requests, fees/fines and reserves), on for the rest. "
                "Set to true to store the records of a personal-data task, for "
                "troubleshooting; the database must then be treated as holding personal data. "
                "Set to false to store no legacy record data. The id, message and value of "
                "each data issue are stored either way, and masked fields apply to them."
            ),
        ),
    ] = None
    search_index: Annotated[
        bool,
        Field(
            title="Search index",
            description=(
                "Build a full-text search table (issue_fts) over the record ids, legacy "
                "values and messages of the data issues when the run finishes. Off by "
                "default. The table is dropped again if it would grow the database by "
                "more than 15%, or if the SQLite build has no FTS5."
            ),
        ),
    ] = False
    mask_fields: Annotated[
        list[str],
        Field(
            title="Mask fields",
            description=(
                "Fields to mask in stored data. For delimited and JSON data, list the column "
                "or key names. For MARC data, list tags or tag and subfield codes, such as "
                "'100', '245$a' or '008'. Masked values are replaced with a fixed token "
                "before anything is written to the database, including the legacy value of "
                "data issues raised for those fields. Legacy ids are never masked: a "
                "field used as the record id is stored as it is."
            ),
        ),
    ] = []
    capture_info_issue_records: Annotated[
        bool,
        Field(
            title="Capture records with info issues",
            description=(
                "Store the legacy record of a record whose only data issues have the "
                "severity info, notices where nothing from the source record was lost (such "
                "as a MARC relator term with no matching contributor type, which is still "
                "kept as text). On by default. Set to false to keep the database smaller "
                "and faster to write when many records have such notices: the "
                "record is still listed with its ids, so its issues link to it, but its "
                "legacy record data is stored only if it also has an issue of another "
                "severity, or one without a code. Has no effect if legacy records are not "
                "captured."
            ),
        ),
    ] = True

    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True)


class AbstractTaskConfiguration(BaseModel):
    """Abstract class for task configuration."""

    name: Annotated[
        str,
        Field(
            description=(
                "Name of this migration task. The name is being used to call the specific "
                "task, and to distinguish tasks of similar types"
            )
        ),
    ]
    migration_task_type: Annotated[
        str,
        Field(
            title="Migration task type",
            description=("The type of migration task you want to perform."),
        ),
    ]
    ecs_tenant_id: Annotated[
        str,
        Field(
            title="ECS tenant ID",
            description=(
                "The tenant ID to use when making requests to FOLIO APIs "
                "for this task, if different from library configuration",
            ),
        ),
    ] = ""
    log_issue_codes: Annotated[
        bool,
        Field(
            title="Log issue codes",
            description=(
                "Add the issue code as a fifth tab-separated column to the lines of the "
                "data issues log. Off by default, so that the log keeps its four columns."
            ),
        ),
    ] = False
    report_database: Annotated[
        ReportDatabase,
        Field(
            title="Report database",
            description=(
                "Controls what the report database stores: legacy records, masking of "
                "fields and the optional search index."
            ),
        ),
    ] = ReportDatabase()

    model_config = ConfigDict(
        alias_generator=to_camel,
        populate_by_name=True,
    )

    @model_validator(mode="before")
    @classmethod
    def reject_renamed_report_privacy(cls, data):
        """Refuse the old reportPrivacy key, which would otherwise be ignored silently.

        Ignoring it would drop its maskFields, and with them the masking of personal data.
        """
        if isinstance(data, dict) and ("reportPrivacy" in data or "report_privacy" in data):
            raise ValueError(
                "The task option reportPrivacy was renamed to reportDatabase. Rename it in the"
                " task configuration; its settings are unchanged."
            )
        return data
