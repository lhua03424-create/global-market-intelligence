"""TEST ONLY HTTP bytes; no network or real credentials."""
import hashlib
import io
import json
import os
import unittest
from unittest.mock import Mock, patch
from market_intelligence import openai_client as c


class Response(io.BytesIO):
    status=200
    def __init__(self,body,headers=None):
        super().__init__(body)
        self.headers=headers if headers is not None else {'Content-Type':'application/json'}
    def geturl(self):return c.ENDPOINT


class DiagnosticTests(unittest.TestCase):
    def decode(self,body,headers=None):
        response=Response(body,headers); d=c.response_metadata(response)
        return c.decode_response(response,d),d

    def test_json(self):
        result,d=self.decode(b'{"status":"completed"}')
        self.assertEqual(result['status'],'completed')
        self.assertEqual(d['parse_stage'],'JSON_OBJECT_READY')
        self.assertEqual(d['raw_sha256'],hashlib.sha256(b'{"status":"completed"}').hexdigest())

    def test_failure_codes(self):
        cases=[(b'<html>TEST ONLY</html>',{'Content-Type':'text/html'},'invalid_content_type'),
               (b'broken',None,'invalid_json'),(b'\xff',None,'invalid_utf8'),
               (b'{}',{'Content-Type':'application/json','Content-Encoding':'gzip'},'unsupported_content_encoding'),
               (b'[]',None,'invalid_response_shape'),(b'{"x":NaN}',None,'invalid_json'),
               (b'{"x":1,"x":2}',None,'invalid_json')]
        for body,headers,code in cases:
            with self.subTest(code=code),self.assertRaises(c.APIError) as caught:self.decode(body,headers)
            self.assertEqual(caught.exception.kind,code)
            self.assertNotIn('TEST ONLY',json.dumps(caught.exception.diagnostics))

    def test_limit(self):
        with self.assertRaises(c.APIError) as caught:self.decode(b'x'*(c.MAX_RESPONSE_BYTES+2))
        self.assertEqual(caught.exception.kind,'response_too_large')
        self.assertEqual(caught.exception.diagnostics['bytes_read'],c.MAX_RESPONSE_BYTES+1)
        self.assertEqual(caught.exception.diagnostics['hash_scope'],'read_prefix')

    def test_declared_oversize_no_body_read(self):
        response=Response(b'{}',{'Content-Type':'application/json','Content-Length':str(c.MAX_RESPONSE_BYTES+1)})
        with self.assertRaises(c.APIError):c.decode_response(response,c.response_metadata(response))
        self.assertEqual(response.tell(),0)

    def test_metadata_allowlist(self):
        d=c.response_metadata(Response(b'',{'Content-Type':'Application/JSON; charset=utf-8',
             'Authorization':'TEST ONLY secret','Set-Cookie':'TEST ONLY cookie',
             'x-request-id':'req_'+'a'*32,'Content-Length':'2'}))
        self.assertEqual(d['content_type'],'application/json')
        self.assertEqual(d['tracking_id'],'req_'+'a'*32)
        d.update(body='secret',proxy='secret',tracking_id='Bearer secret')
        self.assertNotIn('secret',json.dumps(c.safe_diagnostics(d)))

    def test_transport_headers_and_no_retry(self):
        opener=Mock();opener.open.return_value=Response(b'not json')
        with patch.dict(os.environ,{'OPENAI_API_KEY':'TEST_ONLY_KEY'}),patch.object(c,'build_opener',return_value=opener):
            with self.assertRaises(c.APIError) as caught:c.ResponsesClient().create({})
        self.assertEqual(caught.exception.kind,'invalid_json')
        self.assertEqual(opener.open.call_count,1)
        request=opener.open.call_args[0][0]
        self.assertEqual(request.get_header('Accept'),'application/json')
        self.assertEqual(request.get_header('Accept-encoding'),'identity')

    def test_error_headers_no_body(self):
        from urllib.error import HTTPError
        body=io.BytesIO(b'TEST ONLY secret')
        opener=Mock();opener.open.side_effect=HTTPError(c.ENDPOINT,429,'secret',{'Content-Type':'text/html'},body)
        with patch.dict(os.environ,{'OPENAI_API_KEY':'TEST_ONLY_KEY'}),patch.object(c,'build_opener',return_value=opener):
            with self.assertRaises(c.APIError) as caught:c.ResponsesClient().create({})
        self.assertEqual(caught.exception.diagnostics['http_status'],429)
        self.assertEqual(caught.exception.diagnostics['bytes_read'],0)
        self.assertIsNone(caught.exception.diagnostics['raw_sha256'])
        self.assertTrue(body.closed)

    def test_truncated_not_json_parsed(self):
        with patch.object(c.json,'loads',side_effect=AssertionError('must not parse')):
            with self.assertRaises(c.APIError) as caught:
                self.decode(b'{}',{'Content-Type':'application/json','Content-Length':'10'})
        self.assertEqual(caught.exception.kind,'truncated_response_body')
        self.assertEqual(caught.exception.diagnostics['hash_scope'],'received_bytes_only')

    def test_content_length_errors(self):
        from email.message import Message
        for lengths,code in ((['-2'],'invalid_content_length'),(['2','3'],'conflicting_content_length'),
                             ([str(c.MAX_RESPONSE_BYTES+1)],'content_length_too_large')):
            h=Message();h['Content-Type']='application/json'
            for length in lengths:h['Content-Length']=length
            with self.subTest(code=code),self.assertRaises(c.APIError) as caught:self.decode(b'{}',h)
            self.assertEqual(caught.exception.kind,code)

    def test_complete_length(self):
        result,d=self.decode(b'{}',{'Content-Type':'application/json','Content-Length':'2'})
        self.assertEqual(result,{})
        self.assertEqual(d['hash_scope'],'complete')

    def test_incomplete_read_exception(self):
        from http.client import IncompleteRead
        response=Response(b'');response.read=Mock(side_effect=IncompleteRead(b'{',5))
        with self.assertRaises(c.APIError) as caught:c.decode_response(response,c.response_metadata(response))
        self.assertEqual(caught.exception.kind,'truncated_response_body')
        self.assertEqual(caught.exception.diagnostics['bytes_read'],1)
