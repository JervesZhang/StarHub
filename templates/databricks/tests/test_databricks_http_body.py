"""Real stdlib HTTP framing with in-memory sockets; no authenticated service."""
from hashlib import sha256
from http.client import HTTPResponse, BadStatusLine, IncompleteRead
from io import BytesIO
from pathlib import Path
import sys
import unittest
from unittest.mock import patch
from urllib.error import HTTPError
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import ContractError
from overseas_cdc.databricks_rest import DatabricksRestClient

SECRET = 'TEST_ONLY_PROTOCOL_SECRET_NEVER_LOG'

class Socket:
    def __init__(self, raw): self.file = BytesIO(raw)
    def makefile(self, *args): return self.file

class DatabricksHttpBodyTest(unittest.TestCase):
    def setUp(self):
        self.client = DatabricksRestClient(host='https://approved.example', workspace_id=1,
            job_id=42, settings_digest=sha256(b'{}').hexdigest(),
            authenticate=lambda: {'Authorization': 'Bearer test-only'})

    def call(self, response=None, error=None):
        class Opener:
            def open(inner, *args, **kwargs):
                if error is not None: raise error
                return response
        with patch('overseas_cdc.databricks_rest.build_opener', return_value=Opener()):
            return self.client._http('GET', '/api/2.2/jobs/runs/get', {'run_id': 100})

    def response(self, headers, body):
        response = HTTPResponse(Socket(b'HTTP/1.1 200 OK\r\n' + headers + b'\r\n' + body))
        response.begin()
        return response

    def test_real_content_length_truncated_valid_json_never_evidence(self):
        response = self.response(b'Content-Length: 99\r\n', b'{"run_id":100}')
        with self.assertRaises(ContractError): self.call(response)
        self.assertTrue(response.closed)

    def test_real_content_length_complete_json_is_evidence(self):
        raw = b'{"run_id":100}'
        response = self.response(('Content-Length: %d\r\n' % len(raw)).encode(), raw)
        self.assertEqual(self.call(response), {'run_id': 100})
        self.assertTrue(response.closed)

    def test_real_chunked_incomplete_frame_redacted(self):
        response = self.response(b'Transfer-Encoding: chunked\r\n', b'e\r\n{"run_id":100}')
        with self.assertRaises(ContractError) as caught: self.call(response)
        self.assertTrue(caught.exception.__suppress_context__)
        self.assertTrue(response.closed)

    def test_protocol_bad_status_line_redacted(self):
        with self.assertRaises(ContractError) as caught: self.call(error=BadStatusLine(SECRET))
        self.assertNotIn(SECRET, str(caught.exception))
        self.assertTrue(caught.exception.__suppress_context__)

    def test_http_error_body_closed_without_reading(self):
        body = BytesIO(SECRET.encode())
        error = HTTPError('https://approved.example', 403, SECRET, {}, body)
        with self.assertRaises(ContractError) as caught: self.call(error=error)
        self.assertTrue(body.closed)
        self.assertNotIn(SECRET, str(caught.exception))

    def test_short_reads_consumed_until_eof(self):
        class Response(BytesIO):
            def getheader(self, name): return None
            def read(self, size=-1): return super().read(min(size, 3))
        response = Response(b'{"run_id":100}')
        self.assertEqual(self.call(response), {'run_id': 100})
        self.assertTrue(response.closed)

    def test_real_chunked_complete_json_is_evidence(self):
        response = self.response(b'Transfer-Encoding: chunked\r\n',
                                 b'e\r\n{"run_id":100}\r\n0\r\n\r\n')
        self.assertEqual(self.call(response), {'run_id': 100})
        self.assertTrue(response.closed)

    def test_real_conflicting_transfer_encoding_and_length_block(self):
        response = self.response(b'Transfer-Encoding: chunked\r\nContent-Length: 13\r\n',
                                 b'e\r\n{"run_id":100}\r\n0\r\n\r\n')
        with self.assertRaises(ContractError): self.call(response)
        self.assertTrue(response.closed)

    def test_primary_interrupt_not_masked_by_cleanup(self):
        class Response:
            def __enter__(self): return self
            def __exit__(self, *args): self.close()
            def getheader(self, name): return None
            def read(self, size): raise KeyboardInterrupt('primary')
            def close(self): raise SystemExit('cleanup')
        with self.assertRaises(KeyboardInterrupt) as caught: self.call(Response())
        self.assertEqual(str(caught.exception), 'primary')

    def test_body_protocol_failure_redacted_despite_cleanup_failure(self):
        class Response:
            def __enter__(self): return self
            def __exit__(self, *args): self.close()
            def getheader(self, name): return None
            def read(self, size): raise IncompleteRead(SECRET.encode(), 99)
            def close(self): raise RuntimeError(SECRET)
        with self.assertRaises(ContractError) as caught: self.call(Response())
        self.assertNotIn(SECRET, str(caught.exception))
        self.assertTrue(caught.exception.__suppress_context__)

    def test_successful_read_cleanup_failure_never_success(self):
        class Response(BytesIO):
            def getheader(self, name): return None
            def close(self): raise RuntimeError(SECRET)
        with self.assertRaises(ContractError) as caught: self.call(Response(b'{"run_id":100}'))
        self.assertNotIn(SECRET, str(caught.exception))

if __name__ == '__main__': unittest.main()
