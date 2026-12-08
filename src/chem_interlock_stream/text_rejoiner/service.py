from __future__ import annotations

from dataclasses import dataclass, field

from chem_interlock_stream.text_rejoiner.contracts import (
    CharSpan,
    DecodeIssue,
    DecodeIssueCode,
    RejoinedSlice,
    RejoinerState,
)

_UTF8_BOM = b"\xef\xbb\xbf"
_REPLACEMENT = "\ufffd"


@dataclass
class _DecoderCursor:
    pending: bytearray = field(default_factory=bytearray)
    pending_start_byte: int = 0
    total_bytes_received: int = 0
    total_bytes_consumed: int = 0
    total_codepoints: int = 0
    bom_checked: bool = False
    issue_count: int = 0


class TextRejoinerService:
    """Incremental UTF-8 and BOM decoder preserving exact byte and codepoint spans."""

    def __init__(self) -> None:
        self._cursors: dict[str, _DecoderCursor] = {}

    def _get_cursor(self, session_id: str) -> _DecoderCursor:
        cursor = self._cursors.get(session_id)
        if cursor is None:
            cursor = _DecoderCursor()
            self._cursors[session_id] = cursor
        return cursor

    def reset_session(self, session_id: str) -> None:
        self._cursors.pop(session_id, None)

    def get_state(self, session_id: str) -> RejoinerState:
        cursor = self._get_cursor(session_id)
        return RejoinerState(
            session_id=session_id,
            pending_byte_count=len(cursor.pending),
            total_bytes_consumed=cursor.total_bytes_consumed,
            total_codepoints_emitted=cursor.total_codepoints,
            bom_checked=cursor.bom_checked,
            issue_count=cursor.issue_count,
        )

    @staticmethod
    def _expected_length(lead: int) -> int:
        if lead < 0x80:
            return 1
        if 0xC2 <= lead <= 0xDF:
            return 2
        if 0xE0 <= lead <= 0xEF:
            return 3
        if 0xF0 <= lead <= 0xF4:
            return 4
        return 0

    @staticmethod
    def _is_valid_continuation(lead: int, seq: bytes, pos: int) -> bool:
        b = seq[pos]
        if not (0x80 <= b <= 0xBF):
            return False
        if pos == 1:
            if lead == 0xE0 and b < 0xA0:
                return False
            if lead == 0xED and b > 0x9F:
                return False
            if lead == 0xF0 and b < 0x90:
                return False
            if lead == 0xF4 and b > 0x8F:
                return False
        return True

    def feed(
        self,
        session_id: str,
        chunk: bytes,
        final: bool = False,
    ) -> RejoinedSlice:
        cursor = self._get_cursor(session_id)
        if not cursor.pending:
            cursor.pending_start_byte = cursor.total_bytes_received
        cursor.pending.extend(chunk)
        cursor.total_bytes_received += len(chunk)

        buf = bytes(cursor.pending)
        base_offset = cursor.pending_start_byte
        slice_byte_start = cursor.total_bytes_consumed
        slice_cp_start = cursor.total_codepoints

        spans: list[CharSpan] = []
        issues: list[DecodeIssue] = []
        bom_stripped = False
        idx = 0
        total_len = len(buf)

        if not cursor.bom_checked:
            if total_len >= 3:
                cursor.bom_checked = True
                if buf[:3] == _UTF8_BOM:
                    bom_stripped = True
                    issues.append(
                        DecodeIssue(
                            code=DecodeIssueCode.BOM_STRIPPED,
                            byte_offset=base_offset,
                            codepoint_offset=cursor.total_codepoints,
                            bad_bytes_hex="efbbbf",
                            detail="Leading UTF-8 BOM stripped cleanly",
                        )
                    )
                    idx = 3
                    cursor.total_bytes_consumed = base_offset + 3
            elif not final and buf == _UTF8_BOM[:total_len]:
                return RejoinedSlice(
                    session_id=session_id,
                    text="",
                    spans=(),
                    byte_start=slice_byte_start,
                    byte_end=cursor.total_bytes_consumed,
                    codepoint_start=slice_cp_start,
                    codepoint_end=cursor.total_codepoints,
                    bom_stripped=False,
                    issues=(),
                )
            elif total_len > 0:
                # First bytes cannot match BOM; proceed immediately.
                cursor.bom_checked = True

        while idx < total_len:
            lead = buf[idx]
            expected = self._expected_length(lead)
            char_byte_start = base_offset + idx

            if expected == 1:
                ch = chr(lead)
                spans.append(
                    CharSpan(
                        char=ch,
                        byte_start=char_byte_start,
                        byte_end=char_byte_start + 1,
                        codepoint_index=cursor.total_codepoints,
                    )
                )
                cursor.total_codepoints += 1
                idx += 1
                cursor.total_bytes_consumed = base_offset + idx
                continue

            if expected == 0:
                bad_hex = f"{lead:02x}"
                issue_code = (
                    DecodeIssueCode.OVERLONG_OR_SURROGATE
                    if lead in (0xC0, 0xC1)
                    else DecodeIssueCode.INVALID_UTF8_SEQUENCE
                )
                issues.append(
                    DecodeIssue(
                        code=issue_code,
                        byte_offset=char_byte_start,
                        codepoint_offset=cursor.total_codepoints,
                        bad_bytes_hex=bad_hex,
                        detail=f"Invalid UTF-8 lead byte 0x{bad_hex}",
                    )
                )
                cursor.issue_count += 1
                spans.append(
                    CharSpan(
                        char=_REPLACEMENT,
                        byte_start=char_byte_start,
                        byte_end=char_byte_start + 1,
                        codepoint_index=cursor.total_codepoints,
                    )
                )
                cursor.total_codepoints += 1
                idx += 1
                cursor.total_bytes_consumed = base_offset + idx
                continue

            avail = total_len - idx
            check_len = min(avail, expected)
            invalid_at = -1
            for pos in range(1, check_len):
                if not self._is_valid_continuation(lead, buf[idx : idx + check_len], pos):
                    invalid_at = pos
                    break

            if invalid_at != -1:
                bad_seq = buf[idx : idx + invalid_at]
                issues.append(
                    DecodeIssue(
                        code=DecodeIssueCode.INVALID_UTF8_SEQUENCE,
                        byte_offset=char_byte_start,
                        codepoint_offset=cursor.total_codepoints,
                        bad_bytes_hex=bad_seq.hex(),
                        detail=f"Malformed UTF-8 continuation after lead 0x{lead:02x}",
                    )
                )
                cursor.issue_count += 1
                spans.append(
                    CharSpan(
                        char=_REPLACEMENT,
                        byte_start=char_byte_start,
                        byte_end=char_byte_start + invalid_at,
                        codepoint_index=cursor.total_codepoints,
                    )
                )
                cursor.total_codepoints += 1
                idx += invalid_at
                cursor.total_bytes_consumed = base_offset + idx
                continue

            if avail < expected:
                if not final:
                    break
                tail = buf[idx:total_len]
                issues.append(
                    DecodeIssue(
                        code=DecodeIssueCode.TRUNCATED_UTF8_AT_EOF,
                        byte_offset=char_byte_start,
                        codepoint_offset=cursor.total_codepoints,
                        bad_bytes_hex=tail.hex(),
                        detail=f"Truncated {expected}-byte UTF-8 sequence at EOF",
                    )
                )
                cursor.issue_count += 1
                spans.append(
                    CharSpan(
                        char=_REPLACEMENT,
                        byte_start=char_byte_start,
                        byte_end=base_offset + total_len,
                        codepoint_index=cursor.total_codepoints,
                    )
                )
                cursor.total_codepoints += 1
                idx = total_len
                cursor.total_bytes_consumed = base_offset + idx
                break

            raw_seq = buf[idx : idx + expected]
            ch = raw_seq.decode("utf-8")
            spans.append(
                CharSpan(
                    char=ch,
                    byte_start=char_byte_start,
                    byte_end=char_byte_start + expected,
                    codepoint_index=cursor.total_codepoints,
                )
            )
            cursor.total_codepoints += 1
            idx += expected
            cursor.total_bytes_consumed = base_offset + idx

        remainder = buf[idx:]
        cursor.pending = bytearray(remainder)
        cursor.pending_start_byte = base_offset + idx

        text = "".join(span.char for span in spans)
        return RejoinedSlice(
            session_id=session_id,
            text=text,
            spans=tuple(spans),
            byte_start=slice_byte_start,
            byte_end=cursor.total_bytes_consumed,
            codepoint_start=slice_cp_start,
            codepoint_end=cursor.total_codepoints,
            bom_stripped=bom_stripped,
            issues=tuple(issues),
        )

    def flush(self, session_id: str) -> RejoinedSlice:
        return self.feed(session_id, b"", final=True)
