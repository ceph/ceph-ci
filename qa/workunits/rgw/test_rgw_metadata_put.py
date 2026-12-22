#!/usr/bin/env python3

import json
import logging as log
import tempfile
import botocore
from common import exec_cmd, create_user, boto_connect

"""
Tests 'radosgw-admin metadata put' of things that exist already
"""

USER = 'metadata-put-tester'
DISPLAY_NAME = 'Metadata Put Testing'
ACCESS_KEY = 'METADATAPUTTESTER001'
SECRET_KEY = 'h7GhxuBLTrlhVUyxSPUKUV8r/2EI4ngqJxD7iBdBYLhwluN30JaT3Q=='
BUCKET_NAME = 'metadata-put-bucket'
CLIENT = 'client.metadata-put'

def metadata_get(key):
    return json.loads(exec_cmd(f"radosgw-admin metadata get '{key}'"))

def metadata_put(key, value, args=''):
    """ returns the exit code """
    with tempfile.NamedTemporaryFile('w') as f:
        json.dump(value, f)
        f.flush()
        _, ret = exec_cmd(f"radosgw-admin {args} metadata put '{key}' < {f.name}",
                          check_retcode=False)
    return ret

def test_bucket_instance(connection):
    log.debug('TEST: a failed put does not remove shards of the bucket index\n')
    bucket = connection.create_bucket(Bucket=BUCKET_NAME)
    keys = [f'key{i:03}' for i in range(100)]
    for key in keys:
        bucket.put_object(Key=key, Body=b'')

    # new buckets may be configured to have one shard only
    exec_cmd(f'radosgw-admin bucket reshard --bucket {BUCKET_NAME} '
             '--num-shards 11 --yes-i-really-mean-it')

    entry = metadata_get(f'bucket:{BUCKET_NAME}')
    bucket_id = entry['data']['bucket']['bucket_id']
    instance = f'bucket.instance:{BUCKET_NAME}:{bucket_id}'
    value = metadata_get(instance)
    index = value['data']['bucket_info']['layout']['current_index']
    num_shards = index['layout']['normal']['num_shards']
    assert num_shards == 11

    # a client that gets an error from one of the shards
    pool = 'default.rgw.buckets.index'
    prefix = f'.dir.{bucket_id}.'
    if index['gen']:
        prefix += f'{index["gen"]}.'
    shards = [f'{prefix}{i}' for i in range(num_shards)]
    denied = shards[-1]
    pools = exec_cmd('rados lspools').decode().split('\n')
    caps = [f'allow rwx pool={p}' for p in pools if '.rgw' in p and p != pool]
    caps += [f'allow r pool={pool}']
    caps += [f'allow rwx pool={pool} object_prefix {s}' for s in shards[:-1]
             if not denied.startswith(s)]
    with tempfile.NamedTemporaryFile() as keyring:
        exec_cmd(f"ceph auth get-or-create {CLIENT} mon 'allow rw' mgr 'allow rw' "
                 f"osd '{', '.join(caps)}' -o {keyring.name}")
        try:
            args = f'-n {CLIENT} -k {keyring.name}'
            assert metadata_put(instance, value, args) != 0
        finally:
            exec_cmd(f'ceph auth rm {CLIENT}')

    found = exec_cmd(f'rados -p {pool} ls').decode().split('\n')
    missing = [s for s in shards if s not in found]
    assert not missing, f'missing index shards: {missing}'
    assert keys == [o.key for o in bucket.objects.all()]

    # and it works for a client that may write to all of them
    assert metadata_put(instance, value) == 0
    assert keys == [o.key for o in bucket.objects.all()]

def test_otp():
    log.debug('TEST: a put removes the MFA devices that it does not have\n')
    key = f'otp:{USER}'
    for serial in ('first', 'second'):
        exec_cmd(f'radosgw-admin mfa create --uid {USER} --totp-serial {serial} '
                 '--totp-seed 23456723 --totp-seed-type base32')
    value = metadata_get(key)
    devices = value['data']['devices']
    assert ['first', 'second'] == sorted(d['id'] for d in devices)

    value['data']['devices'] = [d for d in devices if d['id'] == 'first']
    assert metadata_put(key, value) == 0
    assert ['first'] == [d['id'] for d in metadata_get(key)['data']['devices']]

    value['data']['devices'] = []
    assert metadata_put(key, value) == 0
    assert [] == json.loads(exec_cmd(f'radosgw-admin mfa list --uid {USER}'))['entries']

def main():
    create_user(USER, DISPLAY_NAME, ACCESS_KEY, SECRET_KEY)

    connection = boto_connect(ACCESS_KEY, SECRET_KEY)
    bucket = connection.Bucket(BUCKET_NAME)
    try:
        bucket.objects.all().delete()
        bucket.delete()
    except botocore.exceptions.ClientError as e:
        if e.response['Error']['Code'] != 'NoSuchBucket':
            raise

    test_bucket_instance(connection)
    bucket.objects.all().delete()
    bucket.delete()

    test_otp()

if __name__ == '__main__':
    main()
    log.info('Completed metadata put tests')
