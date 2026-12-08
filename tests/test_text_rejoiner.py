from __future__ import annotations

import unittest

from chem_interlock_stream.text_rejoiner import (
    DecodeIssueCode,
    TextRejoinerService,
)


class TestTextRejoiner(unittest.TestCase):
    def test_split_utf8_chemical_label_one_byte_equivalence(self) -> None:
        text = "硝化反应釜-R01;α=1.5;🧪"
        raw = text.encode("utf-8")

        whole_svc = TextRejoinerService()
        whole_slice = whole_svc.feed("s-whole", raw, final=True)

        byte_svc = TextRejoinerService()
        rejoined_chars: list[str] = []
        spans = []
        for idx in range(len(raw)):
            part = byte_svc.feed("s-byte", raw[idx : idx + 1])
            rejoined_chars.append(part.text)
            spans.extend(part.spans)
        tail = byte_svc.flush("s-byte")
        rejoined_chars.append(tail.text)
        spans.extend(tail.spans)

        self.assertEqual("".join(rejoined_chars), text)
        self.assertEqual(tuple(spans), whole_slice.spans)
        self.assertEqual(byte_svc.get_state("s-byte").total_bytes_consumed, len(raw))

    def test_bom_split_across_one_byte_chunks(self) -> None:
        raw = b"\xef\xbb\xbf" + "反应釜".encode("utf-8")
        svc = TextRejoinerService()
        slices = [svc.feed("bom", raw[i : i + 1]) for i in range(len(raw))]
        slices.append(svc.flush("bom"))

        full_text = "".join(s.text for s in slices)
        all_spans = [sp for s in slices for sp in s.spans]
        all_issues = [iss for s in slices for iss in s.issues]

        self.assertEqual(full_text, "反应釜")
        self.assertTrue(any(s.bom_stripped for s in slices))
        self.assertTrue(any(iss.code == DecodeIssueCode.BOM_STRIPPED for iss in all_issues))
        self.assertEqual(all_spans[0].byte_start, 3)
        self.assertEqual(all_spans[0].codepoint_index, 0)
        self.assertEqual(all_spans[-1].byte_end, len(raw))

    def test_invalid_utf8_bytes_replaced_without_stalling(self) -> None:
        raw = b"OK" + b"\xff\xfe" + "釜".encode("utf-8")
        svc = TextRejoinerService()
        res = svc.feed("bad", raw, final=True)
        self.assertEqual(res.text, "OK\ufffd\ufffd釜")
        invalid_issues = [
            iss for iss in res.issues if iss.code == DecodeIssueCode.INVALID_UTF8_SEQUENCE
        ]
        self.assertEqual(len(invalid_issues), 2)
        self.assertEqual(res.spans[-1].char, "釜")
        self.assertEqual(res.spans[-1].byte_start, 4)
        self.assertEqual(res.spans[-1].byte_end, 7)

    def test_truncated_multibyte_at_eof_emits_issue(self) -> None:
        # First 2 bytes of 3-byte UTF-8 character '釜' (e9 87 9c)
        raw = b"R1:" + b"\xe9\x87"
        svc = TextRejoinerService()
        s1 = svc.feed("trunc", raw, final=False)
        self.assertEqual(s1.text, "R1:")
        self.assertEqual(svc.get_state("trunc").pending_byte_count, 2)
        s2 = svc.flush("trunc")
        self.assertEqual(s2.text, "\ufffd")
        self.assertEqual(len(s2.issues), 1)
        self.assertEqual(s2.issues[0].code, DecodeIssueCode.TRUNCATED_UTF8_AT_EOF)
        self.assertEqual(svc.get_state("trunc").pending_byte_count, 0)

    def test_overlong_and_surrogate_rejection(self) -> None:
        # 0xC0 0xAF overlong slash, plus 0xED 0xA0 0x80 UTF-16 surrogate
        raw = b"\xc0\xaf\xed\xa0\x80A"
        svc = TextRejoinerService()
        res = svc.feed("ov", raw, final=True)
        self.assertTrue(res.text.endswith("A"))
        self.assertIn("\ufffd", res.text)
        self.assertGreaterEqual(svc.get_state("ov").issue_count, 2)

    def test_exact_codepoint_and_byte_spans_across_mixed_widths(self) -> None:
        sample = "Aé中😀"
        raw = sample.encode("utf-8")
        svc = TextRejoinerService()
        out = svc.feed("mix", raw, final=True)
        widths = [(sp.char, sp.byte_end - sp.byte_start, sp.codepoint_index) for sp in out.spans]
        self.assertEqual(widths, [("A", 1, 0), ("é", 2, 1), ("中", 3, 2), ("😀", 4, 3)])


if __name__ == "__main__":
    unittest.main()
