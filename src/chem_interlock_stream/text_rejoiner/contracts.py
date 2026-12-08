from __future__ import annotations

from dataclasses import dataclass
from enum import Enum


class DecodeIssueCode(str, Enum):
    INVALID_UTF8_SEQUENCE = "INVALID_UTF8_SEQUENCE"
    TRUNCATED_UTF8_AT_EOF = "TRUNCATED_UTF8_AT_EOF"
    BOM_STRIPPED = "BOM_STRIPPED"
    OVERLONG_OR_SURROGATE = "OVERLONG_OR_SURROGATE"


@dataclass(frozen=True)
class DecodeIssue:
    code: DecodeIssueCode
    byte_offset: int
    codepoint_offset: int
    bad_bytes_hex: str
    detail: str


@dataclass(frozen=True)
class CharSpan:
    char: str
    byte_start: int
    byte_end: int
    codepoint_index: int


@dataclass(frozen=True)
class RejoinedSlice:
    session_id: str
    text: str
    spans: tuple[CharSpan, ...]
    byte_start: int
    byte_end: int
    codepoint_start: int
    codepoint_end: int
    bom_stripped: bool
    issues: tuple[DecodeIssue, ...]


@dataclass(frozen=True)
class RejoinerState:
    session_id: str
    pending_byte_count: int
    total_bytes_consumed: int
    total_codepoints_emitted: int
    bom_checked: bool
    issue_count: int
