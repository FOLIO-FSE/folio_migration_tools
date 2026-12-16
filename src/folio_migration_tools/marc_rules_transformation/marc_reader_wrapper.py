"""MARC record reader wrapper.

Provides a wrapper around pymarc's MARCReader with enhanced error handling,
encoding detection, and record validation. Supports multiple MARC file formats
and handles corrupted records gracefully.
"""

import json
import logging
import re
import sys
from contextlib import redirect_stderr
from io import IOBase, StringIO
from itertools import count
from pathlib import Path
from typing import List

from folio_data_import.marc_preprocessors import MARCPreprocessor
from pymarc import Leader, MARCReader, Record

from folio_migration_tools.custom_exceptions import (
    TransformationProcessError,
    TransformationRecordFailedError,
)
from folio_migration_tools.folder_structure import FolderStructure
from folio_migration_tools.report_store import (
    capture_reference_file,
    get_active_store,
    set_current_position,
)
from folio_migration_tools.helper import Helper
from folio_migration_tools.i18n_cache import i18n_t
from folio_migration_tools.library_configuration import FileDefinition
from folio_migration_tools.marc_rules_transformation.marc_file_processor import (
    MarcFileProcessor,
)
from folio_migration_tools.migration_report import MigrationReport

logger = logging.getLogger(__name__)

MARC8_SIGNAL_BYTES = (b"\x8e", b"\x8f")
MARC8_WARNING_PREFIX = "Multi-byte position "
MARC8_UNPARSEABLE_PREFIX = "Unable to parse character"
# pymarc has no mapping for a space inside a non-ASCII G0 set (Hebrew, Cyrillic, Arabic...)
# and warns about it, but the space it substitutes is the correct result.
MARC8_UNPARSEABLE_SPACE_PREFIX = "Unable to parse character 0x20 "
# Character set escape sequences the MARC-8 decoder can translate: ESC b/p/g/s
# (subscripts, superscripts, Greek symbols, ASCII), G0/G1 designations of the
# single-byte sets (Hebrew, Arabic, ASCII, ANSEL, Cyrillic, Greek) and EACC.
# A CJK character touching an ASCII letter, or a {uXXXX} placeholder, means the EACC codes were
# a mangled Latin letter (e.g. "Sch\u8bf0fer"), not real CJK text.
CJK_RANGES = "\u2e80-\u9fff\uac00-\ud7af\uf900-\ufaff\U00020000-\U0002fa1f"
MARC8_FALSE_EACC_TRANSLATION = re.compile(
    f"[A-Za-z][{CJK_RANGES}]|[{CJK_RANGES}][A-Za-z]|\\{{u[0-9A-Fa-f]{{4,6}}\\}}"
)
MARC8_ESCAPE_SEQUENCE = re.compile(rb"\x1b(?:[bpgs]|[(),-][2-4BENQS]|\$[,-]?1)")
RECOVERY_ACTIONS = {
    "marc8_leader_heuristic": (
        "leader/09 changed from 'a' to blank and the record re-decoded as MARC-8 "
        "(ISO-8859-1 byte mapping)"
    ),
    "dagger_subfield_heuristic": (
        "MARCMaker dagger (U+2021) replaced with the subfield delimiter and the record re-decoded"
    ),
    "latin1_leader_heuristic": (
        "leader/09 changed from 'a' to blank and the record re-decoded as ISO-8859-1 (Latin-1)"
    ),
}

TEXT_FIDELITY_CHECK_STRATEGIES = {
    "marc8_leader_heuristic",
    "latin1_leader_heuristic",
}
REPLACEMENT_CHAR = "\ufffd"
# "Ã" and "Â" are also real letters (Moyen Âge, AÇÃO), so they only count when not followed by
# an ASCII letter. Mojibake continuation characters (Ã©, Â°) are never ASCII letters.
MOJIBAKE_LETTER_PATTERNS = {
    "Ã": re.compile(r"Ã(?![A-Za-z])"),
    "Â": re.compile(r"Â(?![A-Za-z])"),
}
MOJIBAKE_PATTERNS = (
    "â€™",
    "â€œ",
    "â€",
    "â€“",
    "â€”",
    "ı̉",
)
WEAK_MOJIBAKE_PATTERNS = {
    "©",
    "♭",
    "ʹ",
}

DEFAULT_MARC_RECORD_PREPROCESSORS = [
    "folio_migration_tools.marc_rules_transformation.marc_reader_wrapper.set_leader"
]


def set_leader(
    marc_record: Record,
    migration_report: MigrationReport | None = None,
    **kwargs,
) -> Record:
    migration_report = migration_report or kwargs.get("migration_report")

    if marc_record.leader[9] != "a":
        if migration_report is not None:
            migration_report.add(
                "LeaderManipulation",
                i18n_t(
                    "Set leader 09 (Character coding scheme) from %{field} to a",
                    field=marc_record.leader[9],
                ),
            )
        marc_record.leader = Leader(f"{marc_record.leader[:9]}a{marc_record.leader[10:]}")

    if not str(marc_record.leader).endswith("4500"):
        if migration_report is not None:
            migration_report.add(
                "LeaderManipulation",
                i18n_t(
                    "Set leader 20-23 from %{field} to 4500",
                    field=marc_record.leader[-4:],
                ),
            )
        marc_record.leader = Leader(f"{marc_record.leader[:-4]}4500")

    if marc_record.leader[10] != "2":
        if migration_report is not None:
            migration_report.add(
                "LeaderManipulation",
                i18n_t(
                    "Set leader 10 (Indicator count) from %{field} to 2",
                    field=marc_record.leader[10],
                ),
            )
        marc_record.leader = Leader(f"{marc_record.leader[:10]}2{marc_record.leader[11:]}")

    if marc_record.leader[11] != "2":
        if migration_report is not None:
            migration_report.add(
                "LeaderManipulation",
                i18n_t(
                    "Set leader 11 (Subfield code count) from %{record} to 2",
                    record=marc_record.leader[11],
                ),
            )
        marc_record.leader = Leader(f"{marc_record.leader[:11]}2{marc_record.leader[12:]}")

    return marc_record


class MARCReaderWrapper:
    @staticmethod
    def get_marc_record_preprocessor(processor: MarcFileProcessor) -> MARCPreprocessor:
        task_config = processor.mapper.task_configuration
        preprocessors = (
            getattr(task_config, "marc_record_preprocessors", None)
            or DEFAULT_MARC_RECORD_PREPROCESSORS
        )
        if isinstance(preprocessors, list):
            preprocessors = ",".join(preprocessors)
        preprocessors_args = MARCReaderWrapper.load_preprocessors_args(
            task_config,
            processor.folder_structure,
        )
        default_args = dict(preprocessors_args.get("default", {}))
        default_args["migration_report"] = processor.mapper.migration_report
        preprocessors_args["default"] = default_args
        return MARCPreprocessor(preprocessors, **preprocessors_args)

    @staticmethod
    def load_preprocessors_args(task_config, folder_structure: FolderStructure) -> dict:
        preprocessors_args = getattr(task_config, "preprocessors_args", {}) or {}
        if isinstance(preprocessors_args, str):
            preprocessors_path = folder_structure.mapping_files_folder / preprocessors_args
            capture_reference_file("preprocessors_args", preprocessors_path)
            with open(preprocessors_path, "r") as f:
                return json.load(f)
        return dict(preprocessors_args)

    @staticmethod
    def preprocess_record(
        marc_record: Record,
        marc_record_preprocessor: MARCPreprocessor,
    ) -> Record:
        try:
            return marc_record_preprocessor.do_work(marc_record)
        except TypeError as error:
            logger.warning(
                "Skipping MARC record preprocessing: preprocessors must accept **kwargs (%s)",
                error,
            )
            return marc_record

    @staticmethod
    def process_single_file(
        file_def: FileDefinition,
        processor,
        failed_records_path: Path,
        folder_structure: FolderStructure,
    ):
        try:
            with open(failed_records_path, "ab") as failed_marc_records_file:
                with open(
                    folder_structure.legacy_records_folder / file_def.file_name,
                    "rb",
                ) as marc_file:
                    reader = MARCReader(
                        marc_file, to_unicode=True, permissive=True, utf8_handling="strict"
                    )
                    reader.hide_utf8_warnings = False
                    reader.force_utf8 = True
                    logger.info("Running %s", file_def.file_name)
                    MARCReaderWrapper.read_records(
                        reader, file_def, failed_marc_records_file, processor
                    )
        except TransformationProcessError as tpe:
            logger.critical(tpe)
            sys.exit(1)
        except Exception:
            logger.exception("Failure in Main: %s", file_def.file_name, stack_info=True)

    @staticmethod
    def read_records(
        reader,
        source_file: FileDefinition,
        failed_records_file: IOBase,
        processor: MarcFileProcessor,
    ):
        """Read and process records while preserving per-record parser diagnostics.

        We intentionally call ``next(reader)`` inside ``redirect_stderr`` so we can
        capture pymarc MARC-8 decode warnings emitted to stderr and associate each
        warning with the specific record index.
        """
        marc_record_preprocessor = MARCReaderWrapper.get_marc_record_preprocessor(processor)
        for idx in count():
            stderr_buffer = StringIO()
            # Pull exactly one record per iteration so warning output stays scoped
            # to this record index.
            with redirect_stderr(stderr_buffer):
                try:
                    record = next(reader)
                except StopIteration:
                    break
            processor.mapper.migration_report.add_general_statistics(
                i18n_t("Records in file before parsing")
            )
            # Counted per record even without a report database
            set_current_position(source_file.file_name, idx)
            store = get_active_store()
            if store:
                # Until a legacy id is known, issues are attached to the raw source bytes.
                # The file:index label is a position, not a legacy id: it must not become the
                # record's id, or be stored with its legacy ids, once the real id is added.
                raw_chunk = getattr(reader, "current_chunk", None)
                label = f"{source_file.file_name}:{idx}"
                store.set_current_record(
                    label,
                    source_file.file_name,
                    idx,
                    "marc",
                    lambda chunk=raw_chunk: chunk,
                    kind="file_index",
                    synthetic_ids=[label],
                )
            try:
                recovery_strategy = "none"
                # A permissive MARCReader yields None when parsing fails.
                if record is None:
                    recovered_record, recovery_strategy = MARCReaderWrapper.recover_failed_record(
                        reader
                    )
                    MARCReaderWrapper.log_parsing_issue(
                        reader,
                        source_file,
                        idx,
                        processor.mapper.migration_report,
                        recovered=bool(recovered_record),
                        recovery_strategy=recovery_strategy,
                        record_label=MARCReaderWrapper.get_record_label(
                            processor, recovered_record, source_file, idx
                        ),
                        recovered_record=recovered_record,
                    )
                    if recovered_record is None:
                        report_failed_parsing(
                            reader,
                            source_file,
                            failed_records_file,
                            idx,
                            processor.mapper.migration_report,
                        )
                    record = recovered_record
                # Forced UTF-8 decoding never raises for MARC-8 records whose special
                # characters use ESC-based character sets (e.g. superscripts), so the
                # escape sequences would otherwise be passed through untranslated.
                if record is not None and recovery_strategy == "none":
                    redecoded_record = MARCReaderWrapper.redecode_marc8_escape_sequences(
                        getattr(reader, "current_chunk", b"")
                    )
                    if redecoded_record is not None:
                        MARCReaderWrapper.log_marc8_escape_redecode(
                            source_file,
                            idx,
                            record,
                            redecoded_record,
                            processor.mapper.migration_report,
                            record_label=MARCReaderWrapper.get_record_label(
                                processor, redecoded_record, source_file, idx
                            ),
                        )
                        record = redecoded_record
                    elif MARCReaderWrapper.has_escape_characters(record):
                        MARCReaderWrapper.log_untranslated_marc8_escape_sequences(
                            source_file,
                            idx,
                            record,
                            processor.mapper.migration_report,
                            record_label=MARCReaderWrapper.get_record_label(
                                processor, record, source_file, idx
                            ),
                        )
                # Normal successful decode path.
                if record is not None:
                    # Log MARC-8 truncation warnings, but do not alter decoding.
                    stderr_output = stderr_buffer.getvalue()
                    MARCReaderWrapper.log_marc8_decoding_warnings(
                        source_file,
                        idx,
                        stderr_output,
                        record_label=(
                            MARCReaderWrapper.get_record_label(processor, record, source_file, idx)
                            if MARC8_WARNING_PREFIX in stderr_output
                            else None
                        ),
                    )
                    if recovery_strategy in TEXT_FIDELITY_CHECK_STRATEGIES:
                        MARCReaderWrapper.log_record_text_fidelity_warnings(
                            source_file,
                            idx,
                            record,
                            processor.mapper.migration_report,
                            recovery_strategy,
                            record_label=MARCReaderWrapper.get_record_label(
                                processor, record, source_file, idx
                            ),
                        )
                    record = MARCReaderWrapper.preprocess_record(
                        record,
                        marc_record_preprocessor,
                    )
                    processor.mapper.migration_report.add_general_statistics(
                        i18n_t("Records successfully decoded from MARC21"),
                    )
                    processor.process_record(idx, record, source_file)
            except TransformationRecordFailedError as error:
                error.log_it()  # also counts the failed record
            except ValueError as error:
                logger.exception(error)
        # Issues logged after the file (in wrap_up, for example) are not the last record's
        set_current_position(None)
        logger.info("Done reading %s records from file", idx + 1)

    @staticmethod
    def get_record_label(
        processor: MarcFileProcessor,
        record: Record | None,
        source_file: FileDefinition,
        idx: int,
    ) -> str:
        """Identify a record in data issue logs by its legacy ID(s), if it can be resolved.

        Falls back to ``file_name:idx`` when there is no decoded record or no legacy ID.
        """
        fallback = f"{source_file.file_name}:{idx}"
        if record is None:
            return fallback
        mapper = processor.mapper
        # Some mappers count the source of the legacy ID; do not count it twice.
        report = mapper.migration_report.report
        # The section maps measures to counts, so a shallow copy is a full snapshot. A deep
        # copy is slow for translated keys, and this runs for every record.
        general = report.get("GeneralStatistics")
        stats_snapshot = None if general is None else dict(general)
        try:
            legacy_ids = mapper.get_legacy_ids(record, idx)
        except Exception:
            return fallback
        finally:
            if stats_snapshot is None:
                report.pop("GeneralStatistics", None)
            else:
                report["GeneralStatistics"] = stats_snapshot
        if getattr(mapper.task_configuration, "ils_flavour", None) == "none":
            return fallback
        legacy_ids = [str(legacy_id) for legacy_id in legacy_ids or [] if legacy_id]
        return "-".join(legacy_ids) if legacy_ids else fallback

    @staticmethod
    def set_leader(marc_record: Record, migration_report: MigrationReport):
        return set_leader(marc_record, migration_report)

    @staticmethod
    def decode_candidate_chunk(
        candidate_chunk: bytes,
        strategy: str,
        hide_utf8_warnings: bool = True,
        encoding: str = "iso8859-1",
    ) -> tuple[Record | None, str]:
        try:
            recovered_record = Record()
            recovered_record.decode_marc(
                candidate_chunk,
                to_unicode=True,
                force_utf8=False,
                hide_utf8_warnings=hide_utf8_warnings,
                utf8_handling="strict",
                encoding=encoding,
            )
            return recovered_record, strategy
        except Exception:
            logger.debug(
                "Unable to recover MARC record using strategy '%s'",
                strategy,
                exc_info=True,
            )
            return None, strategy

    @staticmethod
    def redecode_marc8_escape_sequences(chunk: bytes) -> Record | None:
        """Re-decode a MARC-8 record (leader/09 blank) that still contains ESC characters.

        Forced UTF-8 decoding succeeded for this chunk, so the re-decode must not make it
        worse. Returns None, keeping the forced UTF-8 result, if:

        * the record has bytes >= 0x80, i.e. it contains real UTF-8 that MARC-8 would mangle;
        * any ESC is not a recognized MARC-8 escape sequence;
        * the MARC-8 decoder could not translate part of the record. A space that pymarc
          cannot map inside a non-ASCII character set does not count, as it decodes correctly;
        * the result has a CJK character touching an ASCII letter, or a ``{uXXXX}`` placeholder.
          Some source systems wrote a Latin letter with a diacritic as a bogus EACC code that
          pymarc maps to an unrelated ideograph without any warning.
        """
        if not isinstance(chunk, bytes) or len(chunk) < 10 or chunk[9:10] != b" ":
            return None
        if b"\x1b" not in chunk:
            return None
        if any(byte >= 0x80 for byte in chunk):
            return None
        if len(MARC8_ESCAPE_SEQUENCE.findall(chunk)) != chunk.count(b"\x1b"):
            return None
        stderr_buffer = StringIO()
        with redirect_stderr(stderr_buffer):
            redecoded_record, _ = MARCReaderWrapper.decode_candidate_chunk(
                chunk, "marc8_escape_sequence_redecode", hide_utf8_warnings=False
            )
        if redecoded_record is None or any(
            line.startswith((MARC8_WARNING_PREFIX, MARC8_UNPARSEABLE_PREFIX))
            and not line.startswith(MARC8_UNPARSEABLE_SPACE_PREFIX)
            for line in stderr_buffer.getvalue().splitlines()
        ):
            return None
        if any("\x1b" in value for value in MARCReaderWrapper.iter_text_values(redecoded_record)):
            return None
        if any(
            MARC8_FALSE_EACC_TRANSLATION.search(value)
            for value in MARCReaderWrapper.iter_text_values(redecoded_record)
        ):
            return None
        return redecoded_record

    @staticmethod
    def log_marc8_escape_redecode(
        source_file: FileDefinition,
        idx: int,
        original_record: Record,
        redecoded_record: Record,
        migration_report: MigrationReport,
        record_label: str | None = None,
    ):
        migration_report.add(
            "GeneralStatistics",
            i18n_t("Records with encoding errors - repaired"),
            code="MARC-8-ESCAPES-TRANSLATED",
        )
        original_values = list(MARCReaderWrapper.iter_text_values(original_record))
        redecoded_values = list(MARCReaderWrapper.iter_text_values(redecoded_record))
        changed = [
            (before, after)
            for before, after in zip(original_values, redecoded_values, strict=False)
            if before != after
        ]
        before, after = changed[0] if changed else ("", "")
        Helper.log_issue(
            "MARC-8-ESCAPES-TRANSLATED",
            record_label or f"{source_file.file_name}:{idx}",
            f"subfields_changed={len(changed)}; first_before={before[:80]!r}; "
            f"first_after={after[:80]!r}; source={source_file.file_name}:{idx}",
        )

    @staticmethod
    def has_escape_characters(record: Record) -> bool:
        return any("\x1b" in value for value in MARCReaderWrapper.iter_text_values(record))

    @staticmethod
    def log_untranslated_marc8_escape_sequences(
        source_file: FileDefinition,
        idx: int,
        record: Record,
        migration_report: MigrationReport,
        record_label: str | None = None,
    ):
        """Log a record whose MARC-8 escape sequences could not be safely translated.

        The text is passed on unchanged, so the escape characters end up in the FOLIO record.
        """
        migration_report.add_general_statistics(
            i18n_t("Records with untranslated MARC-8 escape sequences"),
        )
        affected = [
            value for value in MARCReaderWrapper.iter_text_values(record) if "\x1b" in value
        ]
        Helper.log_issue(
            "MARC-8-ESCAPES-UNTRANSLATED",
            record_label or f"{source_file.file_name}:{idx}",
            f"subfields_affected={len(affected)}; first={affected[0][:80]!r}; "
            f"source={source_file.file_name}:{idx}",
        )

    @staticmethod
    def recover_failed_record(reader) -> tuple[Record | None, str]:
        current_exception = getattr(reader, "current_exception", None)
        current_chunk = getattr(reader, "current_chunk", b"") or b""

        strategies = [
            (
                "marc8_leader_heuristic",
                MARCReaderWrapper.should_attempt_marc8_redecode(
                    current_exception,
                    current_chunk,
                ),
                MARCReaderWrapper.get_non_utf8_candidate_chunk(current_chunk),
                "iso8859-1",
            ),
            (
                "dagger_subfield_heuristic",
                MARCReaderWrapper.should_attempt_dagger_subfield_fix(
                    current_exception,
                    current_chunk,
                ),
                MARCReaderWrapper.repair_dagger_subfield_markers(current_chunk),
                "iso8859-1",
            ),
            (
                "latin1_leader_heuristic",
                MARCReaderWrapper.should_attempt_latin1_redecode(
                    current_exception,
                    current_chunk,
                ),
                MARCReaderWrapper.get_non_utf8_candidate_chunk(current_chunk),
                "iso8859-1",
            ),
        ]

        for strategy, should_attempt, candidate_chunk, encoding in strategies:
            if not should_attempt or candidate_chunk is None:
                continue
            recovered_record, _ = MARCReaderWrapper.decode_candidate_chunk(
                candidate_chunk,
                strategy,
                encoding=encoding,
            )
            if recovered_record is not None:
                return recovered_record, strategy

        return None, "none"

    @staticmethod
    def should_attempt_marc8_redecode(current_exception, current_chunk: bytes) -> bool:
        if not isinstance(current_exception, UnicodeDecodeError):
            return False
        if len(current_chunk) < 10:
            return False
        return any(signal in current_chunk for signal in MARC8_SIGNAL_BYTES)

    @staticmethod
    def should_attempt_latin1_redecode(current_exception, current_chunk: bytes) -> bool:
        if not isinstance(current_exception, UnicodeDecodeError):
            return False
        if len(current_chunk) < 10:
            return False
        if any(signal in current_chunk for signal in MARC8_SIGNAL_BYTES):
            return False
        return True

    @staticmethod
    def should_attempt_dagger_subfield_fix(current_exception, current_chunk: bytes) -> bool:
        if not isinstance(current_exception, UnicodeDecodeError):
            return False
        if len(current_chunk) < 24:
            return False
        if b"\xe2\x80\xa1" not in current_chunk:
            return False
        return True

    @staticmethod
    def parse_directory_entries(
        chunk: bytes,
    ) -> tuple[bytes, int, List[tuple[str, int, int]]] | None:
        leader = chunk[:24]
        try:
            base_addr = int(leader[12:17].decode("ascii"))
        except Exception:
            return None

        if base_addr <= 25 or base_addr > len(chunk):
            return None

        directory = chunk[24 : base_addr - 1]
        entries = []
        for i in range(0, len(directory), 12):
            entry = directory[i : i + 12]
            if len(entry) < 12:
                continue
            try:
                tag = entry[:3].decode("ascii")
                length = int(entry[3:7].decode("ascii"))
                offset = int(entry[7:12].decode("ascii"))
            except Exception:
                return None
            entries.append((tag, length, offset))
        return leader, base_addr, entries

    @staticmethod
    def repair_dagger_subfield_markers(current_chunk: bytes) -> bytes | None:
        parsed = MARCReaderWrapper.parse_directory_entries(current_chunk)
        if parsed is None:
            return None

        leader, base_addr, entries = parsed
        data = current_chunk[base_addr:]
        if not data.endswith(b"\x1d"):
            return None

        new_entries = []
        new_fields = []
        running_offset = 0
        replacements = 0

        for tag, length, offset in entries:
            field = data[offset : offset + length]
            if len(field) != length or not field.endswith(b"\x1e"):
                return None

            body = field[:-1]
            if (
                tag >= "010"
                and len(body) >= 6
                and body[2:5] == b"\xe2\x80\xa1"
                and b"\x1f" not in body[2:]
            ):
                body = body[:2] + b"\x1f" + body[5:]
                replacements += 1

            new_field = body + b"\x1e"
            new_fields.append(new_field)
            new_entries.append((tag, len(new_field), running_offset))
            running_offset += len(new_field)

        if replacements == 0:
            return None

        new_data = b"".join(new_fields) + b"\x1d"
        new_base_addr = 24 + 12 * len(new_entries) + 1
        new_record_len = new_base_addr + len(new_data)

        new_leader = bytearray(leader)
        new_leader[0:5] = f"{new_record_len:05d}".encode("ascii")
        new_leader[12:17] = f"{new_base_addr:05d}".encode("ascii")

        new_directory = (
            b"".join(
                tag.encode("ascii") + f"{length:04d}{offset:05d}".encode("ascii")
                for tag, length, offset in new_entries
            )
            + b"\x1e"
        )

        repaired_chunk = bytes(new_leader) + new_directory + new_data
        if len(repaired_chunk) != new_record_len:
            return None
        return repaired_chunk

    @staticmethod
    def get_non_utf8_candidate_chunk(current_chunk: bytes) -> bytes | None:
        if len(current_chunk) < 10:
            return None
        if current_chunk[9:10] == b"a":
            return current_chunk[:9] + b" " + current_chunk[10:]
        return current_chunk

    @staticmethod
    def build_parsing_issue_context(reader) -> str:
        current_chunk = getattr(reader, "current_chunk", b"") or b""
        leader_preview = current_chunk[:24].decode("ascii", errors="replace")
        return (
            f"exception={reader.current_exception}; "
            f"leader={leader_preview!r}; "
            f"chunk_len={len(current_chunk)}; "
            f"chunk_hex={current_chunk[:32].hex()}"
        )

    @staticmethod
    def describe_parsing_problem(reader) -> str:
        current_chunk = getattr(reader, "current_chunk", b"") or b""
        leader_09 = current_chunk[9:10].decode("ascii", errors="replace")
        declared = {"a": "UTF-8 (Unicode)", " ": "MARC-8 (blank)"}.get(
            leader_09, f"unrecognized ({leader_09!r})"
        )
        return (
            f"record is not valid UTF-8 ({reader.current_exception}); "
            f"leader/09 declares {declared}; record_length={len(current_chunk)}"
        )

    @staticmethod
    def describe_non_ascii_content(record: Record | None, max_samples: int = 3) -> str:
        """Summarize where non-ASCII text ended up after a repair, so it can be spot-checked."""
        if record is None:
            return "no record"
        samples: list[str] = []
        total = 0
        for field in record.get_fields():
            if field.is_control_field():
                continue
            for subfield in getattr(field, "subfields", []) or []:
                code = getattr(subfield, "code", None)
                value = getattr(subfield, "value", None)
                if not isinstance(value, str) or value.isascii():
                    continue
                total += 1
                if len(samples) < max_samples:
                    samples.append(f"{field.tag}${code}={value[:60]!r}")
        if total == 0:
            return "no non-ASCII subfield text in repaired record"
        return f"{total} subfield(s) with non-ASCII text, e.g. {'; '.join(samples)}"

    @staticmethod
    def log_parsing_issue(
        reader,
        source_file: FileDefinition,
        idx: int,
        migration_report: MigrationReport,
        recovered: bool,
        recovery_strategy: str,
        record_label: str | None = None,
        recovered_record: Record | None = None,
    ):
        legacy_id = record_label or f"{source_file.file_name}:{idx}"
        if recovered:
            context = (
                f"problem={MARCReaderWrapper.describe_parsing_problem(reader)}; "
                f"action={RECOVERY_ACTIONS.get(recovery_strategy, 'record re-decoded')}; "
                f"result={MARCReaderWrapper.describe_non_ascii_content(recovered_record)}; "
                f"source={source_file.file_name}:{idx}"
            )
        else:
            context = (
                f"{MARCReaderWrapper.build_parsing_issue_context(reader)}; "
                f"source={source_file.file_name}:{idx}"
            )
        if recovered:
            recovery_code = {
                "marc8_leader_heuristic": "MARC-PARSE-REPAIRED-MARC8",
                "dagger_subfield_heuristic": "MARC-PARSE-REPAIRED-DAGGER",
                "latin1_leader_heuristic": "MARC-PARSE-REPAIRED-LATIN1",
            }.get(recovery_strategy, "MARC-PARSE-REPAIRED")
            migration_report.add(
                "GeneralStatistics",
                i18n_t("Records with encoding errors - repaired"),
                code=recovery_code,
            )
            Helper.log_issue(recovery_code, legacy_id, context)
        else:
            migration_report.add(
                "GeneralStatistics",
                i18n_t("Records with encoding errors - parsing failed"),
                code="MARC-PARSE-NOT-REPAIRED",
            )
            Helper.log_issue("MARC-PARSE-NOT-REPAIRED", legacy_id, context)

    @staticmethod
    def log_marc8_decoding_warnings(
        source_file: FileDefinition,
        idx: int,
        stderr_output: str,
        record_label: str | None = None,
    ):
        for line in stderr_output.splitlines():
            if not line.startswith(MARC8_WARNING_PREFIX):
                continue
            Helper.log_issue(
                "MARC-8-DECODING-WARNING",
                record_label or f"{source_file.file_name}:{idx}",
                f"{line}; source={source_file.file_name}:{idx}",
            )

    @staticmethod
    def iter_text_values(record: Record):
        for field in record.get_fields():
            if field.is_control_field():
                continue
            subfields = getattr(field, "subfields", [])
            if not subfields:
                continue
            first = subfields[0]
            if hasattr(first, "value"):
                for subfield in subfields:
                    value = getattr(subfield, "value", None)
                    if isinstance(value, str):
                        yield value
                continue
            for value in subfields[1::2]:
                if isinstance(value, str):
                    yield value

    @staticmethod
    def detect_text_fidelity_signals(record: Record) -> list[str]:
        replacement_found = False
        strong_mojibake_hits: set[str] = set()
        weak_mojibake_hits: set[str] = set()
        for value in MARCReaderWrapper.iter_text_values(record):
            if REPLACEMENT_CHAR in value:
                replacement_found = True
            for token in MOJIBAKE_PATTERNS:
                if token in value:
                    strong_mojibake_hits.add(token)
            for token, pattern in MOJIBAKE_LETTER_PATTERNS.items():
                if pattern.search(value):
                    strong_mojibake_hits.add(token)
            for token in WEAK_MOJIBAKE_PATTERNS:
                if token in value:
                    weak_mojibake_hits.add(token)

        mojibake_hits = set(strong_mojibake_hits)
        # Weak symbols like copyright/music marks are only suspicious when they
        # co-occur with stronger mojibake indicators in the same record.
        if strong_mojibake_hits:
            mojibake_hits.update(weak_mojibake_hits)

        signals: list[str] = []
        if replacement_found:
            signals.append("replacement_character_detected")
        if mojibake_hits:
            signals.append(f"possible_mojibake_detected(tokens={','.join(sorted(mojibake_hits))})")
        return signals

    @staticmethod
    def log_record_text_fidelity_warnings(
        source_file: FileDefinition,
        idx: int,
        record: Record,
        migration_report: MigrationReport,
        recovery_strategy: str,
        record_label: str | None = None,
    ):
        signals = MARCReaderWrapper.detect_text_fidelity_signals(record)
        if not signals:
            return

        migration_report.add_general_statistics(
            i18n_t("Records with text fidelity warnings"),
        )
        legacy_id = record_label or f"{source_file.file_name}:{idx}"
        # A replacement character means bytes were lost when the record was decoded, so it
        # gets its own code (an error). Possible mojibake is only a pattern match (a warning).
        lost = [s for s in signals if s == "replacement_character_detected"]
        suspect = [s for s in signals if s != "replacement_character_detected"]
        for code, found in (
            ("MARC-TEXT-REPLACEMENT-CHARACTER", lost),
            ("MARC-TEXT-FIDELITY-WARNING", suspect),
        ):
            if found:
                Helper.log_issue(
                    code,
                    legacy_id,
                    f"recovery_strategy={recovery_strategy}; signals={'; '.join(found)}; "
                    f"source={source_file.file_name}:{idx}",
                )


def report_failed_parsing(
    reader, source_file, failed_bibs_file, idx, migration_report: MigrationReport
):
    failed_bibs_file.write(reader.current_chunk)
    raise TransformationRecordFailedError(
        f"Index in {source_file.file_name}:{idx}",
        code="MARC-PARSE-ERROR",
        error=reader.current_exception,
        data_value=(
            "Failed records stored in results/failed_bib_records.mrc; "
            f"{MARCReaderWrapper.build_parsing_issue_context(reader)}"
        ),
    )
