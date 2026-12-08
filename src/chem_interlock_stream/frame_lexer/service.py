from __future__ import annotations

from dataclasses import dataclass, field
import zlib

from chem_interlock_stream.frame_lexer.contracts import (
    LexerAnomaly,
    LexerBatch,
    LexerConfig,
    LexerErrorCode,
    LexerStateName,
    ParamValue,
    PreviewHeader,
    RawActionFrame,
)
from chem_interlock_stream.text_rejoiner.contracts import CharSpan, RejoinedSlice

_FRAME_PREFIX = "[ACT:"
_HEX_DIGITS = frozenset("0123456789abcdefABCDEF")
_NEEDS_QUOTE_CHARS = frozenset(' ;|#=[]{}\\" \t\r\n')


def compute_frame_crc(raw_body: str) -> str:
    crc = zlib.crc32(raw_body.encode("utf-8")) & 0xFFFF
    return f"{crc:04X}"


def _escape_quoted(val: str) -> str:
    escaped = val.replace("\\", "\\\\").replace('"', '\\"')
    return f'"{escaped}"'


def _format_scalar(val: object) -> str:
    text = str(val)
    if not text or any(ch in _NEEDS_QUOTE_CHARS for ch in text):
        return _escape_quoted(text)
    return text


def encode_action_frame(
    seq: int,
    command: str,
    params: dict[str, object],
    override_crc: str | None = None,
) -> str:
    parts: list[str] = []
    for key, val in params.items():
        if isinstance(val, dict):
            sub_items: list[str] = []
            for sk, sv in val.items():
                sub_val = str(sv)
                if any(ch in ',:}"\\ ' for ch in sub_val) or not sub_val:
                    sub_val = _escape_quoted(sub_val)
                sub_items.append(f"{sk}:{sub_val}")
            parts.append(f"{key}={{{','.join(sub_items)}}}")
        else:
            parts.append(f"{key}={_format_scalar(val)}")
    raw_body = f"{seq}|{command.strip().lower()}|{';'.join(parts)}"
    crc = override_crc if override_crc is not None else compute_frame_crc(raw_body)
    return f"{_FRAME_PREFIX}{raw_body}#{crc}]"


@dataclass
class _LexerSession:
    state: LexerStateName = LexerStateName.SEEK_START
    prefix_buf: str = ""
    frame_byte_start: int = 0
    frame_cp_start: int = 0
    last_byte_end: int = 0
    last_cp_end: int = 0
    seq_chars: list[str] = field(default_factory=list)
    cmd_chars: list[str] = field(default_factory=list)
    param_chars: list[str] = field(default_factory=list)
    crc_chars: list[str] = field(default_factory=list)
    in_quote: bool = False
    escape_next: bool = False
    brace_depth: int = 0

    def reset_frame(self) -> None:
        self.state = LexerStateName.SEEK_START
        self.prefix_buf = ""
        self.seq_chars.clear()
        self.cmd_chars.clear()
        self.param_chars.clear()
        self.crc_chars.clear()
        self.in_quote = False
        self.escape_next = False
        self.brace_depth = 0

    def fragment(self) -> str:
        raw = "".join(self.seq_chars)
        if self.cmd_chars:
            raw += "|" + "".join(self.cmd_chars)
        if self.param_chars:
            raw += "|" + "".join(self.param_chars)
        if self.crc_chars:
            raw += "#" + "".join(self.crc_chars)
        return (_FRAME_PREFIX + raw)[:200]


class FrameLexerService:
    """Chunk-invariant incremental tokenizer for chemical interlock action frames."""

    def __init__(self, config: LexerConfig | None = None) -> None:
        self._config = config or LexerConfig()
        self._sessions: dict[str, _LexerSession] = {}

    def _session(self, session_id: str) -> _LexerSession:
        sess = self._sessions.get(session_id)
        if sess is None:
            sess = _LexerSession()
            self._sessions[session_id] = sess
        return sess

    def reset_session(self, session_id: str) -> None:
        self._sessions.pop(session_id, None)

    def get_state_name(self, session_id: str) -> LexerStateName:
        return self._session(session_id).state

    @staticmethod
    def _unescape_text(raw: str) -> str:
        out: list[str] = []
        idx = 0
        length = len(raw)
        while idx < length:
            ch = raw[idx]
            if ch == "\\" and idx + 1 < length:
                out.append(raw[idx + 1])
                idx += 2
            else:
                out.append(ch)
                idx += 1
        return "".join(out)

    @classmethod
    def _parse_nested_block(cls, raw_block: str) -> dict[str, str] | None:
        inner = raw_block[1:-1].strip()
        if not inner:
            return {}
        entries: list[str] = []
        buf: list[str] = []
        in_q = False
        esc = False
        for ch in inner:
            if esc:
                buf.append(ch)
                esc = False
                continue
            if ch == "\\":
                buf.append(ch)
                esc = True
                continue
            if ch == '"':
                in_q = not in_q
                buf.append(ch)
                continue
            if ch == "," and not in_q:
                entries.append("".join(buf))
                buf.clear()
                continue
            buf.append(ch)
        if in_q or esc:
            return None
        if buf:
            entries.append("".join(buf))

        parsed: dict[str, str] = {}
        for item in entries:
            item = item.strip()
            if not item:
                continue
            colon_idx = -1
            in_q = False
            esc = False
            for idx, ch in enumerate(item):
                if esc:
                    esc = False
                    continue
                if ch == "\\":
                    esc = True
                    continue
                if ch == '"':
                    in_q = not in_q
                    continue
                if ch == ":" and not in_q:
                    colon_idx = idx
                    break
            if colon_idx <= 0:
                return None
            k = item[:colon_idx].strip()
            v = item[colon_idx + 1 :].strip()
            if not k:
                return None
            if len(v) >= 2 and v[0] == '"' and v[-1] == '"':
                v = cls._unescape_text(v[1:-1])
            else:
                v = cls._unescape_text(v)
            parsed[k] = v
        return parsed

    @classmethod
    def _parse_params(
        cls,
        params_raw: str,
        max_params: int,
    ) -> tuple[tuple[ParamValue, ...] | None, LexerErrorCode | None]:
        if not params_raw.strip():
            return (), None
        tokens: list[str] = []
        buf: list[str] = []
        in_q = False
        esc = False
        depth = 0
        for ch in params_raw:
            if esc:
                buf.append(ch)
                esc = False
                continue
            if ch == "\\":
                buf.append(ch)
                esc = True
                continue
            if in_q:
                buf.append(ch)
                if ch == '"':
                    in_q = False
                continue
            if ch == '"':
                in_q = True
                buf.append(ch)
                continue
            if ch == "{":
                depth += 1
                buf.append(ch)
                continue
            if ch == "}":
                depth -= 1
                if depth < 0:
                    return None, LexerErrorCode.UNTERMINATED_NESTED
                buf.append(ch)
                continue
            if ch == ";" and depth == 0:
                tokens.append("".join(buf))
                buf.clear()
                continue
            buf.append(ch)
        if in_q:
            return None, LexerErrorCode.UNTERMINATED_STRING
        if depth != 0 or esc:
            return None, LexerErrorCode.UNTERMINATED_NESTED
        if buf:
            tokens.append("".join(buf))

        if len(tokens) > max_params:
            return None, LexerErrorCode.TOO_MANY_PARAMS

        results: list[ParamValue] = []
        for token in tokens:
            item = token.strip()
            if not item:
                continue
            eq_idx = -1
            in_q = False
            esc = False
            for idx, ch in enumerate(item):
                if esc:
                    esc = False
                    continue
                if ch == "\\":
                    esc = True
                    continue
                if ch == '"':
                    in_q = not in_q
                    continue
                if ch == "=" and not in_q:
                    eq_idx = idx
                    break
            if eq_idx <= 0:
                return None, LexerErrorCode.MALFORMED_PARAM
            key = item[:eq_idx].strip()
            val_raw = item[eq_idx + 1 :].strip()
            if not key or not val_raw:
                return None, LexerErrorCode.MALFORMED_PARAM
            if len(val_raw) >= 2 and val_raw[0] == '"' and val_raw[-1] == '"':
                results.append(
                    ParamValue(
                        key=key,
                        raw_value=val_raw,
                        parsed_value=cls._unescape_text(val_raw[1:-1]),
                        quoted=True,
                        nested=False,
                    )
                )
            elif len(val_raw) >= 2 and val_raw[0] == "{" and val_raw[-1] == "}":
                nested_map = cls._parse_nested_block(val_raw)
                if nested_map is None:
                    return None, LexerErrorCode.MALFORMED_PARAM
                results.append(
                    ParamValue(
                        key=key,
                        raw_value=val_raw,
                        parsed_value=nested_map,
                        quoted=False,
                        nested=True,
                    )
                )
            else:
                results.append(
                    ParamValue(
                        key=key,
                        raw_value=val_raw,
                        parsed_value=cls._unescape_text(val_raw),
                        quoted=False,
                        nested=False,
                    )
                )
        return tuple(results), None

    def _emit_anomaly(
        self,
        session_id: str,
        sess: _LexerSession,
        code: LexerErrorCode,
        byte_end: int,
        cp_end: int,
        resynced: bool,
    ) -> LexerAnomaly:
        anomaly = LexerAnomaly(
            session_id=session_id,
            code=code,
            raw_fragment=sess.fragment(),
            byte_start=sess.frame_byte_start,
            byte_end=byte_end,
            codepoint_start=sess.frame_cp_start,
            codepoint_end=cp_end,
            resynced=resynced,
        )
        sess.reset_frame()
        return anomaly

    def _start_prefix_resync(self, sess: _LexerSession, span: CharSpan) -> None:
        sess.prefix_buf = "["
        sess.frame_byte_start = span.byte_start
        sess.frame_cp_start = span.codepoint_index

    def feed(self, rejoined: RejoinedSlice) -> LexerBatch:
        session_id = rejoined.session_id
        sess = self._session(session_id)
        frames: list[RawActionFrame] = []
        anomalies: list[LexerAnomaly] = []
        previews: list[PreviewHeader] = []

        for span in rejoined.spans:
            ch = span.char
            sess.last_byte_end = span.byte_end
            sess.last_cp_end = span.codepoint_index + 1

            if sess.state == LexerStateName.SEEK_START:
                expected_char = _FRAME_PREFIX[len(sess.prefix_buf)]
                if ch == expected_char:
                    if not sess.prefix_buf:
                        sess.frame_byte_start = span.byte_start
                        sess.frame_cp_start = span.codepoint_index
                    sess.prefix_buf += ch
                    if sess.prefix_buf == _FRAME_PREFIX:
                        sess.state = LexerStateName.READ_SEQ
                        sess.prefix_buf = ""
                elif ch == "[":
                    self._start_prefix_resync(sess, span)
                else:
                    sess.prefix_buf = ""
                continue

            if span.byte_end - sess.frame_byte_start > self._config.max_frame_bytes:
                anomalies.append(
                    self._emit_anomaly(
                        session_id,
                        sess,
                        LexerErrorCode.FRAME_TOO_LARGE,
                        span.byte_end,
                        span.codepoint_index + 1,
                        resynced=(ch == "["),
                    )
                )
                if ch == "[":
                    self._start_prefix_resync(sess, span)
                continue

            if ch in ("\n", "\r"):
                err = (
                    LexerErrorCode.UNTERMINATED_STRING
                    if sess.in_quote
                    else LexerErrorCode.UNEXPECTED_NEWLINE
                )
                anomalies.append(
                    self._emit_anomaly(
                        session_id,
                        sess,
                        err,
                        span.byte_end,
                        span.codepoint_index + 1,
                        resynced=False,
                    )
                )
                continue

            if sess.state == LexerStateName.READ_SEQ:
                if ch == "|":
                    if not sess.seq_chars:
                        anomalies.append(
                            self._emit_anomaly(
                                session_id,
                                sess,
                                LexerErrorCode.MALFORMED_HEADER,
                                span.byte_end,
                                span.codepoint_index + 1,
                                resynced=False,
                            )
                        )
                    else:
                        sess.state = LexerStateName.READ_CMD
                elif ch == "[":
                    anomalies.append(
                        self._emit_anomaly(
                            session_id,
                            sess,
                            LexerErrorCode.MALFORMED_HEADER,
                            span.byte_start,
                            span.codepoint_index,
                            resynced=True,
                        )
                    )
                    self._start_prefix_resync(sess, span)
                elif ch in ("#", "]"):
                    anomalies.append(
                        self._emit_anomaly(
                            session_id,
                            sess,
                            LexerErrorCode.MALFORMED_HEADER,
                            span.byte_end,
                            span.codepoint_index + 1,
                            resynced=False,
                        )
                    )
                else:
                    sess.seq_chars.append(ch)
                continue

            if sess.state == LexerStateName.READ_CMD:
                if ch == "|":
                    if not sess.cmd_chars:
                        anomalies.append(
                            self._emit_anomaly(
                                session_id,
                                sess,
                                LexerErrorCode.MALFORMED_HEADER,
                                span.byte_end,
                                span.codepoint_index + 1,
                                resynced=False,
                            )
                        )
                    else:
                        previews.append(
                            PreviewHeader(
                                session_id=session_id,
                                seq_text="".join(sess.seq_chars).strip(),
                                command_text="".join(sess.cmd_chars).strip().lower(),
                                byte_offset=span.byte_end,
                            )
                        )
                        sess.state = LexerStateName.READ_PARAMS
                elif ch == "[":
                    anomalies.append(
                        self._emit_anomaly(
                            session_id,
                            sess,
                            LexerErrorCode.MALFORMED_HEADER,
                            span.byte_start,
                            span.codepoint_index,
                            resynced=True,
                        )
                    )
                    self._start_prefix_resync(sess, span)
                elif ch in ("#", "]"):
                    anomalies.append(
                        self._emit_anomaly(
                            session_id,
                            sess,
                            LexerErrorCode.MALFORMED_HEADER,
                            span.byte_end,
                            span.codepoint_index + 1,
                            resynced=False,
                        )
                    )
                else:
                    sess.cmd_chars.append(ch)
                continue

            if sess.state == LexerStateName.READ_PARAMS:
                if sess.escape_next:
                    sess.param_chars.append(ch)
                    sess.escape_next = False
                    continue
                if ch == "\\":
                    sess.param_chars.append(ch)
                    sess.escape_next = True
                    continue
                if sess.in_quote:
                    sess.param_chars.append(ch)
                    if ch == '"':
                        sess.in_quote = False
                    continue
                if ch == '"':
                    sess.in_quote = True
                    sess.param_chars.append(ch)
                    continue
                if ch == "{":
                    sess.brace_depth += 1
                    sess.param_chars.append(ch)
                    continue
                if ch == "}":
                    if sess.brace_depth == 0:
                        anomalies.append(
                            self._emit_anomaly(
                                session_id,
                                sess,
                                LexerErrorCode.UNTERMINATED_NESTED,
                                span.byte_end,
                                span.codepoint_index + 1,
                                resynced=False,
                            )
                        )
                        continue
                    sess.brace_depth -= 1
                    sess.param_chars.append(ch)
                    continue
                if ch == "#" and sess.brace_depth == 0:
                    sess.state = LexerStateName.READ_CRC
                    continue
                if ch == "[" and sess.brace_depth == 0:
                    anomalies.append(
                        self._emit_anomaly(
                            session_id,
                            sess,
                            LexerErrorCode.MALFORMED_HEADER,
                            span.byte_start,
                            span.codepoint_index,
                            resynced=True,
                        )
                    )
                    self._start_prefix_resync(sess, span)
                    continue
                if ch == "]" and sess.brace_depth == 0:
                    anomalies.append(
                        self._emit_anomaly(
                            session_id,
                            sess,
                            LexerErrorCode.INVALID_CRC_SYNTAX,
                            span.byte_end,
                            span.codepoint_index + 1,
                            resynced=False,
                        )
                    )
                    continue
                sess.param_chars.append(ch)
                continue

            if sess.state == LexerStateName.READ_CRC:
                if ch == "[":
                    anomalies.append(
                        self._emit_anomaly(
                            session_id,
                            sess,
                            LexerErrorCode.INVALID_CRC_SYNTAX,
                            span.byte_start,
                            span.codepoint_index,
                            resynced=True,
                        )
                    )
                    self._start_prefix_resync(sess, span)
                    continue
                if ch not in _HEX_DIGITS:
                    anomalies.append(
                        self._emit_anomaly(
                            session_id,
                            sess,
                            LexerErrorCode.INVALID_CRC_SYNTAX,
                            span.byte_end,
                            span.codepoint_index + 1,
                            resynced=False,
                        )
                    )
                    continue
                sess.crc_chars.append(ch.upper())
                if len(sess.crc_chars) == 4:
                    sess.state = LexerStateName.EXPECT_CLOSE
                continue

            if sess.state == LexerStateName.EXPECT_CLOSE:
                if ch == "]":
                    seq_text = "".join(sess.seq_chars).strip()
                    cmd_text = "".join(sess.cmd_chars).strip()
                    params_raw = "".join(sess.param_chars)
                    crc_hex = "".join(sess.crc_chars)
                    raw_body = f"{seq_text}|{cmd_text}|{params_raw}"
                    computed = compute_frame_crc(raw_body)
                    parsed_params, param_err = self._parse_params(
                        params_raw,
                        self._config.max_params_per_frame,
                    )
                    if param_err is not None or parsed_params is None:
                        anomalies.append(
                            self._emit_anomaly(
                                session_id,
                                sess,
                                param_err or LexerErrorCode.MALFORMED_PARAM,
                                span.byte_end,
                                span.codepoint_index + 1,
                                resynced=False,
                            )
                        )
                        continue
                    frames.append(
                        RawActionFrame(
                            session_id=session_id,
                            seq_text=seq_text,
                            command_text=cmd_text.lower(),
                            raw_body=raw_body,
                            params=parsed_params,
                            crc_hex=crc_hex,
                            computed_crc_hex=computed,
                            crc_valid=(crc_hex == computed),
                            byte_start=sess.frame_byte_start,
                            byte_end=span.byte_end,
                            codepoint_start=sess.frame_cp_start,
                            codepoint_end=span.codepoint_index + 1,
                        )
                    )
                    sess.reset_frame()
                elif ch == "[":
                    anomalies.append(
                        self._emit_anomaly(
                            session_id,
                            sess,
                            LexerErrorCode.INVALID_CRC_SYNTAX,
                            span.byte_start,
                            span.codepoint_index,
                            resynced=True,
                        )
                    )
                    self._start_prefix_resync(sess, span)
                else:
                    anomalies.append(
                        self._emit_anomaly(
                            session_id,
                            sess,
                            LexerErrorCode.INVALID_CRC_SYNTAX,
                            span.byte_end,
                            span.codepoint_index + 1,
                            resynced=False,
                        )
                    )

        return LexerBatch(
            frames=tuple(frames),
            anomalies=tuple(anomalies),
            previews=tuple(previews),
        )

    def flush(self, session_id: str) -> LexerBatch:
        sess = self._session(session_id)
        if sess.state == LexerStateName.SEEK_START and not sess.prefix_buf:
            return LexerBatch(frames=(), anomalies=(), previews=())
        if sess.state == LexerStateName.SEEK_START and sess.prefix_buf:
            sess.reset_frame()
            return LexerBatch(frames=(), anomalies=(), previews=())
        anomaly = self._emit_anomaly(
            session_id,
            sess,
            LexerErrorCode.TRUNCATED_FRAME_AT_EOF,
            sess.last_byte_end,
            sess.last_cp_end,
            resynced=False,
        )
        return LexerBatch(frames=(), anomalies=(anomaly,), previews=())
