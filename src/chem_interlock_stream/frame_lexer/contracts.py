from __future__ import annotations

from dataclasses import dataclass
from enum import Enum


class LexerErrorCode(str, Enum):
    FRAME_TOO_LARGE = "FRAME_TOO_LARGE"
    MALFORMED_HEADER = "MALFORMED_HEADER"
    UNTERMINATED_STRING = "UNTERMINATED_STRING"
    UNTERMINATED_NESTED = "UNTERMINATED_NESTED"
    MALFORMED_PARAM = "MALFORMED_PARAM"
    TOO_MANY_PARAMS = "TOO_MANY_PARAMS"
    INVALID_CRC_SYNTAX = "INVALID_CRC_SYNTAX"
    TRUNCATED_FRAME_AT_EOF = "TRUNCATED_FRAME_AT_EOF"
    UNEXPECTED_NEWLINE = "UNEXPECTED_NEWLINE"


class LexerStateName(str, Enum):
    SEEK_START = "SEEK_START"
    READ_SEQ = "READ_SEQ"
    READ_CMD = "READ_CMD"
    READ_PARAMS = "READ_PARAMS"
    READ_CRC = "READ_CRC"
    EXPECT_CLOSE = "EXPECT_CLOSE"


@dataclass(frozen=True)
class LexerConfig:
    max_frame_bytes: int = 4096
    max_params_per_frame: int = 32


@dataclass(frozen=True)
class ParamValue:
    key: str
    raw_value: str
    parsed_value: str | dict[str, str]
    quoted: bool
    nested: bool


@dataclass(frozen=True)
class PreviewHeader:
    session_id: str
    seq_text: str
    command_text: str
    byte_offset: int


@dataclass(frozen=True)
class RawActionFrame:
    session_id: str
    seq_text: str
    command_text: str
    raw_body: str
    params: tuple[ParamValue, ...]
    crc_hex: str
    computed_crc_hex: str
    crc_valid: bool
    byte_start: int
    byte_end: int
    codepoint_start: int
    codepoint_end: int

    def params_dict(self) -> dict[str, str | dict[str, str]]:
        return {item.key: item.parsed_value for item in self.params}


@dataclass(frozen=True)
class LexerAnomaly:
    session_id: str
    code: LexerErrorCode
    raw_fragment: str
    byte_start: int
    byte_end: int
    codepoint_start: int
    codepoint_end: int
    resynced: bool


@dataclass(frozen=True)
class LexerBatch:
    frames: tuple[RawActionFrame, ...]
    anomalies: tuple[LexerAnomaly, ...]
    previews: tuple[PreviewHeader, ...]
