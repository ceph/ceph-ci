#!/usr/bin/env python3

import http.server
import json
import logging as log
import struct
import threading
import time
import boto3
import rados
from common import exec_cmd, create_user, boto_connect

"""
Tests that events which an older radosgw left in the queue of a persistent
topic get to the endpoint after the upgrade
"""

USER = 'notify-upgrade-tester'
TENANT = 'notifytenant'
DISPLAY_NAME = 'Notify Upgrade Testing'
SECRET_KEY = 'h7GhxuBLTrlhVUyxSPUKUV8r/2EI4ngqJxD7iBdBYLhwluN30JaT3Q=='
QUEUE_POOL = 'default.rgw.log'
QUEUE_NAMESPACE = 'notif'
QUEUE_CLASS = '2pc_queue'
TIMEOUT = 60

class Receiver:
    """ an endpoint that refuses events until accept is set """
    def __init__(self):
        self.accept = False
        self.keys = []
        receiver = self
        class Handler(http.server.BaseHTTPRequestHandler):
            def do_POST(self):
                body = self.rfile.read(int(self.headers['Content-Length']))
                if receiver.accept:
                    receiver.keys += [r['s3']['object']['key'] for r in json.loads(body)['Records']]
                self.send_response(200 if receiver.accept else 503)
                self.send_header('Content-Length', '0')
                self.end_headers()
            def log_message(self, *args):
                pass
        self.server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        self.url = f'http://127.0.0.1:{self.server.server_port}'
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

def encode(version, compat, body):
    """ ENCODE_START and ENCODE_FINISH """
    return struct.pack('<BBI', version, compat, len(body)) + body

def encode_bytes(data):
    return struct.pack('<I', len(data)) + data

class Decoder:
    def __init__(self, data):
        self.data = data
        self.pos = 0

    def take(self, size):
        self.pos += size
        assert self.pos <= len(self.data)
        return self.data[self.pos - size:self.pos]

    def number(self, fmt):
        return struct.unpack('<' + fmt, self.take(struct.calcsize('<' + fmt)))[0]

    def bytes(self):
        return self.take(self.number('I'))

    def struct(self):
        """ the content of something from ENCODE_START to ENCODE_FINISH """
        version, _, size = struct.unpack('<BBI', self.take(6))
        return version, Decoder(self.take(size))

def list_entries(ioctx, queue):
    op = encode(2, 1, struct.pack('<Q', 100) + encode_bytes(b'') + encode_bytes(b''))
    _, out = ioctx.execute(queue, QUEUE_CLASS, '2pc_queue_list_entries', op, 1 << 20)
    _, ret = Decoder(out).struct()
    ret.number('?') # truncated
    ret.bytes() # next marker
    entries = []
    for _ in range(ret.number('I')):
        _, entry = ret.struct()
        entries.append(entry.bytes())
    return entries

def add_entry(ioctx, queue, data):
    ioctx.execute(queue, QUEUE_CLASS, '2pc_queue_reserve',
                  encode(1, 1, struct.pack('<QI', len(data), 1)))
    _, out = ioctx.execute(queue, QUEUE_CLASS, '2pc_queue_list_reservations', b'')
    _, ret = Decoder(out).struct()
    assert ret.number('I') == 1
    reservation = ret.number('I')
    ioctx.execute(queue, QUEUE_CLASS, '2pc_queue_commit',
                  encode(1, 1, struct.pack('<II', reservation, 1) + encode_bytes(data)))

def to_first_version(data):
    """
    Turn an event_entry_t into what radosgw had before v19: without
    creation_time, time_to_live, max_retries and retry_sleep_duration
    """
    version, entry = Decoder(data).struct()
    assert version == 3
    return encode(1, 1, entry.data[:-20])

def test_old_entry(cluster, tenant):
    log.debug(f'TEST: an event of an older radosgw. tenant={tenant}\n')
    uid = f"'{tenant}${USER}'" if tenant else USER
    access_key = f'NOTIFYUPGRADETEST{len(tenant):03}'
    create_user(uid, DISPLAY_NAME, access_key, SECRET_KEY)
    connection = boto_connect(access_key, SECRET_KEY)
    s3 = connection.meta.client
    sns = boto3.client('sns', aws_access_key_id=access_key,
                       aws_secret_access_key=SECRET_KEY, region_name='default',
                       endpoint_url=s3.meta.endpoint_url, verify=False)

    name = f'notify-upgrade-{int(time.time())}'
    receiver = Receiver()
    topic = sns.create_topic(Name=name, Attributes={
        'push-endpoint': receiver.url,
        'persistent': 'true',
        'retry_sleep_duration': '1'})['TopicArn']
    s3.create_bucket(Bucket=name)
    s3.put_bucket_notification_configuration(Bucket=name, NotificationConfiguration={
        'TopicConfigurations': [{'Id': name, 'TopicArn': topic,
                                 'Events': ['s3:ObjectCreated:*']}]})
    s3.put_object(Bucket=name, Key='key', Body=b'')

    topic_args = f'--topic {name}' + (f' --tenant {tenant}' if tenant else '')
    dest = json.loads(exec_cmd(f'radosgw-admin topic get {topic_args}'))['dest']
    with cluster.open_ioctx(QUEUE_POOL) as ioctx:
        ioctx.set_namespace(QUEUE_NAMESPACE)
        # the topic may have a number of queues
        queues = [dest['persistent_queue']]
        queues += [f'{queues[0]}.{i}' for i in range(1, int(dest.get('num_shards', 1)))]
        used = [(q, e) for q in queues for e in list_entries(ioctx, q)]
        assert len(used) == 1
        queue, entry = used[0]
        add_entry(ioctx, queue, to_first_version(entry))
        receiver.accept = True

        deadline = time.time() + TIMEOUT
        while any(list_entries(ioctx, q) for q in queues):
            assert time.time() < deadline, 'timed out waiting for an empty queue'
            time.sleep(1)
    # the original and the copy
    assert ['key', 'key'] == receiver.keys, f'got events for {receiver.keys}'

    s3.delete_object(Bucket=name, Key='key')
    s3.delete_bucket(Bucket=name)
    sns.delete_topic(TopicArn=topic)

def main():
    with rados.Rados(conffile=rados.Rados.DEFAULT_CONF_FILES) as cluster:
        test_old_entry(cluster, '')
        test_old_entry(cluster, TENANT)

if __name__ == '__main__':
    main()
    log.info('Completed notification upgrade tests')
