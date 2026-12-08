from __future__ import annotations

import random
import unittest

from chem_interlock_stream.frame_lexer import (
    FrameLexerService,
    LexerConfig,
    LexerErrorCode,
    encode_action_frame,
)
from chem_interlock_stream.text_rejoiner import TextRejoinerService


class TestFrameLexer(unittest.TestCase):
    def _lex_chunks(
        self,
        chunks: list[bytes],
        config: LexerConfig | None = None,
    ) -> tuple[list, list]:
        rejoiner = TextRejoinerService()
        lexer = FrameLexerService(config or LexerConfig())
        frames = []
        anomalies = []
        for piece in chunks:
            sl = rejoiner.feed("s1", piece)
            batch = lexer.feed(sl)
            frames.extend(batch.frames)
            anomalies.extend(batch.anomalies)
        tail = rejoiner.flush("s1")
        if tail.spans:
            b1 = lexer.feed(tail)
            frames.extend(b1.frames)
            anomalies.extend(b1.anomalies)
        b2 = lexer.flush("s1")
        frames.extend(b2.frames)
        anomalies.extend(b2.anomalies)
        return frames, anomalies

    def test_escaped_quotes_separators_and_nested_params_invariance(self) -> None:
        frame1 = encode_action_frame(
            1,
            "quench",
            {
                "unit": "硝化反应釜-R01",
                "note": 'check;pipe|hash#close]quote\\"ok',
                "valve": {"id": "QV-01", "pct": "85"},
                "temp_c": "172.5",
            },
        )
        frame2 = encode_action_frame(
            2,
            "vent",
            {"unit": "加氢釜-H02", "temp_c": "150.0", "press_bar": "6.5"},
        )
        raw = (frame1 + frame2).encode("utf-8")

        whole_f, whole_a = self._lex_chunks([raw])
        one_f, one_a = self._lex_chunks([raw[i : i + 1] for i in range(len(raw))])

        rng = random.Random(17)
        rand_chunks = []
        pos = 0
        while pos < len(raw):
            step = rng.randint(1, 7)
            rand_chunks.append(raw[pos : pos + step])
            pos += step
        rand_f, rand_a = self._lex_chunks(rand_chunks)

        self.assertEqual(whole_a, [])
        self.assertEqual(one_a, [])
        self.assertEqual(rand_a, [])
        self.assertEqual(whole_f, one_f)
        self.assertEqual(whole_f, rand_f)
        self.assertEqual(len(whole_f), 2)
        self.assertTrue(whole_f[0].crc_valid)
        self.assertEqual(whole_f[0].params_dict()["valve"], {"id": "QV-01", "pct": "85"})
        self.assertEqual(whole_f[0].params_dict()["note"], 'check;pipe|hash#close]quote\\"ok')

    def test_resync_after_corrupted_truncated_frame(self) -> None:
        bad = "[ACT:1|quench|temp_c=160.0"
        good = encode_action_frame(2, "monitor", {"temp_c": "140.0", "press_bar": "4.0"})
        raw = (bad + good).encode("utf-8")
        frames, anomalies = self._lex_chunks([raw[i : i + 1] for i in range(len(raw))])
        self.assertEqual(len(anomalies), 1)
        self.assertTrue(anomalies[0].resynced)
        self.assertEqual(len(frames), 1)
        self.assertEqual(frames[0].seq_text, "2")
        self.assertTrue(frames[0].crc_valid)

    def test_unterminated_quote_resyncs_on_newline(self) -> None:
        bad = '[ACT:1|monitor|note="unclosed\n'
        good = encode_action_frame(2, "monitor", {"temp_c": "130.0"})
        frames, anomalies = self._lex_chunks([(bad + good).encode("utf-8")])
        self.assertEqual(len(anomalies), 1)
        self.assertEqual(anomalies[0].code, LexerErrorCode.UNTERMINATED_STRING)
        self.assertEqual(len(frames), 1)
        self.assertEqual(frames[0].seq_text, "2")

    def test_oversized_frame_trips_frame_too_large_and_recovers(self) -> None:
        huge_bad = "[ACT:1|monitor|note=" + ("A" * 200) + "\n"
        good = encode_action_frame(2, "monitor", {"temp_c": "120.0"})
        frames, anomalies = self._lex_chunks(
            [(huge_bad + good).encode("utf-8")],
            config=LexerConfig(max_frame_bytes=96),
        )
        self.assertEqual(len(anomalies), 1)
        self.assertEqual(anomalies[0].code, LexerErrorCode.FRAME_TOO_LARGE)
        self.assertEqual(len(frames), 1)
        self.assertEqual(frames[0].seq_text, "2")

    def test_invalid_crc_syntax_and_crc_mismatch_distinction(self) -> None:
        bad_syntax = "[ACT:1|monitor|temp_c=120.0#ZZZZ]"
        bad_crc = encode_action_frame(2, "monitor", {"temp_c": "120.0"}, override_crc="0000")
        frames, anomalies = self._lex_chunks([(bad_syntax + bad_crc).encode("utf-8")])
        self.assertEqual(len(anomalies), 1)
        self.assertEqual(anomalies[0].code, LexerErrorCode.INVALID_CRC_SYNTAX)
        self.assertEqual(len(frames), 1)
        self.assertFalse(frames[0].crc_valid)

    def test_truncated_frame_at_eof_reported_on_flush(self) -> None:
        partial = b"[ACT:9|quench|temp_c=175.0"
        frames, anomalies = self._lex_chunks([partial])
        self.assertEqual(frames, [])
        self.assertEqual(len(anomalies), 1)
        self.assertEqual(anomalies[0].code, LexerErrorCode.TRUNCATED_FRAME_AT_EOF)


if __name__ == "__main__":
    unittest.main()
