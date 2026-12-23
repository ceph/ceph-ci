#!/usr/bin/env python3

import http.client
import json
import logging as log
import ssl
import time
import urllib.parse
import xml.etree.ElementTree as ET
import botocore
from botocore.auth import S3SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.config import Config
from botocore.credentials import Credentials
from common import exec_cmd, create_user, boto_connect

"""
Tests what happens to an append when something else changes the object at the
same time. A request that is acked must not be lost.
"""

USER = 'append-tester'
DISPLAY_NAME = 'Append Testing'
ACCESS_KEY = 'APPENDTESTER0KEY0001'
SECRET_KEY = 'h7GhxuBLTrlhVUyxSPUKUV8r/2EI4ngqJxD7iBdBYLhwluN30JaT3Q=='
BUCKET_NAME = 'append-bucket'

class Append:
    """
    An append request. boto3 does not know about these. The second half of the
    body is only sent by finish(), so the caller can do something in between.
    """
    def __init__(self, endpoint, key, position, body):
        url = f'{endpoint}/{BUCKET_NAME}/{key}?append&position={position}'
        # S3SigV4Auth signs this in place of the body
        req = AWSRequest('PUT', url, data=b'', headers={
            'Content-Length': str(len(body)),
            'X-Amz-Content-SHA256': 'UNSIGNED-PAYLOAD'})
        req.context['payload_signing_enabled'] = False
        S3SigV4Auth(Credentials(ACCESS_KEY, SECRET_KEY), 's3', 'us-east-1').add_auth(req)

        parsed = urllib.parse.urlparse(endpoint)
        if parsed.scheme == 'https':
            self.conn = http.client.HTTPSConnection(
                parsed.netloc, context=ssl._create_unverified_context())
        else:
            self.conn = http.client.HTTPConnection(parsed.netloc)
        self.conn.putrequest('PUT', f'/{BUCKET_NAME}/{key}?append&position={position}',
                             skip_accept_encoding=True)
        for name, value in req.headers.items():
            self.conn.putheader(name, value)
        self.conn.endheaders()

        half = len(body) // 2
        self.conn.send(body[:half])
        self.rest = body[half:]

    def finish(self):
        """ returns the http status, and the error code or next position """
        self.conn.send(self.rest)
        res = self.conn.getresponse()
        data = res.read()
        self.conn.close()
        if res.status != 200:
            return res.status, ET.fromstring(data).findtext('Code')
        return res.status, int(res.headers['x-rgw-next-append-position'])

class Tester:
    def __init__(self, client):
        self.client = client
        self.endpoint = client.meta.endpoint_url

    def append(self, key, position, body):
        return Append(self.endpoint, key, position, body).finish()

    def start_append(self, key, position, body):
        req = Append(self.endpoint, key, position, body)
        time.sleep(2) # until radosgw has looked at the object
        return req

    def get(self, key):
        return self.client.get_object(Bucket=BUCKET_NAME, Key=key)['Body'].read()

    def put(self, key, body):
        self.client.put_object(Bucket=BUCKET_NAME, Key=key, Body=body)

    def put_tagging(self, key, value):
        self.client.put_object_tagging(Bucket=BUCKET_NAME, Key=key, Tagging={
            'TagSet': [{'Key': 'tag', 'Value': value}]})

def expect(result, expected):
    assert result == expected, f'expected {expected}, got {result}'

CONFLICT = (409, 'ConcurrentModification')

def test_first_appends(t):
    log.debug('TEST: of two first appends one fails\n')
    slow = t.start_append('first', 0, b'slow' * 1000)
    expect(t.append('first', 0, b'fast'), (200, 4))
    expect(slow.finish(), CONFLICT)
    expect(t.get('first'), b'fast')
    expect(t.append('first', 4, b'more'), (200, 8))
    expect(t.get('first'), b'fastmore')

def test_first_append_put(t):
    log.debug('TEST: a first append does not replace an object\n')
    slow = t.start_append('first-put', 0, b'slow' * 1000)
    t.put('first-put', b'put')
    expect(slow.finish(), CONFLICT)
    expect(t.get('first-put'), b'put')

def test_second_appends(t):
    log.debug('TEST: of two appends at one position one fails\n')
    expect(t.append('second', 0, b'first'), (200, 5))
    slow = t.start_append('second', 5, b'slow' * 1000)
    expect(t.append('second', 5, b'fast'), (200, 9))
    expect(slow.finish(), CONFLICT)
    expect(t.get('second'), b'firstfast')

def test_append_tagging(t):
    log.debug('TEST: an append during which the tags change\n')
    expect(t.append('tagging', 0, b'first'), (200, 5))
    slow = t.start_append('tagging', 5, b'slow' * 1000)
    t.put_tagging('tagging', 'value')
    expect(slow.finish(), CONFLICT)
    expect(t.get('tagging'), b'first')
    # the object is still good for an append
    expect(t.append('tagging', 5, b'more'), (200, 9))
    expect(t.get('tagging'), b'firstmore')

def test_append_delete(t):
    log.debug('TEST: an append during which the object is deleted\n')
    expect(t.append('delete', 0, b'first'), (200, 5))
    slow = t.start_append('delete', 5, b'slow' * 1000)
    t.client.delete_object(Bucket=BUCKET_NAME, Key='delete')
    expect(slow.finish(), CONFLICT)
    try:
        t.get('delete')
        assert False, 'expected NoSuchKey'
    except t.client.exceptions.NoSuchKey:
        pass

def test_append_after_crash(t):
    log.debug('TEST: an append after one that left its data without a head\n')
    # more than one stripe
    first = b'1' * (9 << 20)
    second = b'2' * (9 << 20)
    third = b'3' * (9 << 20)
    size = len(first)
    expect(t.append('crash', 0, first), (200, size))

    out = exec_cmd(f'radosgw-admin object manifest --bucket={BUCKET_NAME} --object=crash')
    tail = next(o['raw_obj'] for o in json.loads(out)['objects']
                if '__multipart_' in o['raw_obj']['oid'])
    assert tail['oid'].endswith('.1') or tail['oid'].endswith('_1'), tail
    orphan = tail['oid'][:-1] + '2'
    exec_cmd(f"echo orphan | rados -p {tail['pool']} put '{orphan}' -")

    expect(t.append('crash', size, second), (200, 2 * size))
    expect(t.append('crash', 2 * size, third), (200, 3 * size))
    assert t.get('crash') == first + second + third
    exec_cmd(f"rados -p {tail['pool']} rm '{orphan}'")

def check_leaks():
    log.debug('TEST: no data is left behind\n')
    exec_cmd('radosgw-admin gc process --include-all')
    out = exec_cmd(f'radosgw-admin bucket stats --bucket {BUCKET_NAME}')
    marker = json.loads(out)['marker']
    expected = set(exec_cmd(f'radosgw-admin bucket radoslist --bucket {BUCKET_NAME}').split())
    pool = 'default.rgw.buckets.data'
    found = set(o for o in exec_cmd(f'rados -p {pool} ls').split()
                if o.startswith(marker.encode()))
    assert found == expected, f'leaked {found - expected}, missing {expected - found}'

def main():
    create_user(USER, DISPLAY_NAME, ACCESS_KEY, SECRET_KEY)

    connection = boto_connect(ACCESS_KEY, SECRET_KEY, Config(retries={
        'total_max_attempts': 1,
    }))
    bucket = connection.Bucket(BUCKET_NAME)
    try:
        bucket.objects.all().delete()
        bucket.delete()
    except botocore.exceptions.ClientError as e:
        if e.response['Error']['Code'] != 'NoSuchBucket':
            raise
    bucket = connection.create_bucket(Bucket=BUCKET_NAME)

    t = Tester(connection.meta.client)
    test_first_appends(t)
    test_first_append_put(t)
    test_second_appends(t)
    test_append_tagging(t)
    test_append_delete(t)
    test_append_after_crash(t)
    check_leaks()

    bucket.objects.all().delete()
    bucket.delete()

if __name__ == '__main__':
    main()
    log.info('Completed append tests')
