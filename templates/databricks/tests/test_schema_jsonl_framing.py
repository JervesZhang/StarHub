"""Schema JSON Lines framing; actual parser, no S3/MySQL/Cloud execution."""
import json
from pathlib import Path
import sys
import unittest
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import ContractError
from overseas_cdc.schema_ingestion import parse_records
import test_overseas_cdc as fixtures


class SchemaJsonlFramingTest(unittest.TestCase):
    def payload(self):
        return fixtures.IngestionTest().event()

    def parse(self, raw):
        return parse_records(raw, 'schema/hour/a.json', 'a', 'b')

    def text_value(self, separator, field='comment'):
        p = self.payload()
        value = 'before' + separator + 'after'
        if field == 'comment':
            p['tableChanges'][0]['table']['comment'] = value
        elif field == 'ddl':
            p['ddl'] = 'CREATE TABLE t(id BIGINT) /*' + value + '*/'
            value = p['ddl']
        else:
            p['tableChanges'][0]['table']['columns'][0]['comment'] = value
        events = self.parse(json.dumps(p, ensure_ascii=False).encode('utf8'))
        self.assertEqual(len(events), 1)
        actual = events[0]['table_comment'] if field == 'comment' else events[0]['ddl_sql'] if field == 'ddl' else events[0]['columns_json'][0]['comment']
        self.assertEqual(actual, value)

    def test_literal_unicode_line_separator_in_comment_is_preserved(self):
        self.text_value('\u2028')

    def test_literal_unicode_paragraph_separator_in_comment_is_preserved(self):
        self.text_value('\u2029')

    def test_literal_unicode_next_line_in_comment_is_preserved(self):
        self.text_value('\u0085')

    def test_literal_unicode_separators_in_ddl_are_preserved(self):
        for char in ('\u0085', '\u2028', '\u2029'):
            with self.subTest(char=repr(char)):
                self.text_value(char, 'ddl')

    def test_literal_unicode_separators_in_column_comment_are_preserved(self):
        for char in ('\u0085', '\u2028', '\u2029'):
            with self.subTest(char=repr(char)):
                self.text_value(char, 'column')

    def malformed_separator(self, separator):
        raw = json.dumps(self.payload()).encode('utf8')
        with self.assertRaises(ContractError):
            self.parse(raw + separator.encode('utf8') + raw)

    def test_unicode_next_line_is_not_a_record_delimiter(self):
        self.malformed_separator('\u0085')

    def test_unicode_line_separator_is_not_a_record_delimiter(self):
        self.malformed_separator('\u2028')

    def test_unicode_paragraph_separator_is_not_a_record_delimiter(self):
        self.malformed_separator('\u2029')

    def test_vertical_tab_is_not_a_record_delimiter(self):
        self.malformed_separator('\v')

    def test_form_feed_is_not_a_record_delimiter(self):
        self.malformed_separator('\f')

    def test_ascii_record_group_file_separators_are_not_delimiters(self):
        for char in ('\x1c', '\x1d', '\x1e'):
            with self.subTest(char=repr(char)):
                self.malformed_separator(char)

    def test_bare_carriage_return_is_not_a_record_delimiter(self):
        self.malformed_separator('\r')

    def test_invalid_unicode_whitespace_only_line_is_not_silently_discarded(self):
        raw = json.dumps(self.payload()).encode('utf8')
        for char in ('\u0085', '\u2028', '\u2029', '\u00a0', '\v', '\f'):
            with self.subTest(char=repr(char)):
                with self.assertRaises(ContractError):
                    self.parse(raw + b'\n' + char.encode('utf8') + b'\n' + raw)

    def test_lf_and_crlf_record_delimiters_work(self):
        raw = json.dumps(self.payload()).encode('utf8')
        for sep in (b'\n', b'\r\n'):
            with self.subTest(sep=sep):
                self.assertEqual(len(self.parse(raw + sep + raw + sep)), 2)

    def test_existing_ascii_blank_lines_remain_supported(self):
        raw = json.dumps(self.payload()).encode('utf8')
        self.assertEqual(len(self.parse(b' \t\r\n' + raw + b'\n\n \t\r\n')), 1)

    def test_escaped_newline_and_unicode_separators_remain_content(self):
        p = self.payload()
        value = 'a\nb\r\nc\u0085d\u2028e\u2029'
        p['tableChanges'][0]['table']['comment'] = value
        self.assertEqual(self.parse(json.dumps(p, ensure_ascii=True).encode())[0]['table_comment'], value)

    def test_wrapped_payload_with_unicode_content_remains_one_record(self):
        p = self.payload()
        p['tableChanges'][0]['table']['comment'] = 'a\u2028b'
        events = self.parse(json.dumps({'payload':p}, ensure_ascii=False).encode('utf8'))
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0]['table_comment'], 'a\u2028b')


if __name__ == '__main__':
    unittest.main()
