import glob
import os
import re
from pathlib import Path

import pytest
import yaml

from tasks import rados


def find_op_weights(node):
    """All op_weights of a part of a job, however deep they are."""
    if isinstance(node, dict):
        for key, value in node.items():
            if key == 'op_weights':
                yield value or {}
            else:
                yield from find_op_weights(value)
    elif isinstance(node, list):
        for value in node:
            yield from find_op_weights(value)


class TestOpWeights:
    def test_defaults(self):
        assert rados._get_op_weights({'write_append_excl': False}) == {
            'read': 100, 'write': 100, 'delete': 10}

    @pytest.mark.parametrize('op', rados.OPS)
    def test_every_op_is_passed_on(self, op):
        weights = rados._get_op_weights(
            {'write_append_excl': False, 'op_weights': {op: 42}})
        assert weights[op] == 42

    def test_unknown_op(self):
        with pytest.raises(ValueError, match='no_such_op'):
            rados._get_op_weights({'op_weights': {'read': 1, 'no_such_op': 1}})

    def test_half_of_the_writes_are_exclusive(self):
        weights = rados._get_op_weights(
            {'op_weights': {'write': 50, 'append': 31}})
        assert weights == {'read': 100, 'delete': 10,
                           'write': 25, 'write_excl': 25,
                           'append': 15, 'append_excl': 15}

    def test_ops_of_the_tool(self):
        """OPS has to follow the list of ceph_test_rados."""
        source = (Path(__file__).resolve().parents[3] /
                  'src/test/osd/TestRados.cc')
        if not source.exists():
            pytest.skip(f'{source} not found')
        table = re.search(r'op_types\[\] = {(.*?)};', source.read_text(), re.S)
        assert table
        ops = re.findall(r'{ TEST_OP_\w+, "(\w+)"', table.group(1))
        assert sorted(ops) == sorted(rados.OPS + ['write_excl', 'append_excl'])

    def test_ops_of_the_suites(self, pytestconfig):
        """No job may name an operation that the task refuses."""
        suite_dir = pytestconfig.getoption('--suite-dir')
        if not suite_dir:
            pytest.skip('needs --suite-dir')
        found = 0
        for name in glob.glob(f'{suite_dir}/**/*.yaml', recursive=True):
            if os.path.isdir(name):
                continue
            with open(name) as f:
                job = yaml.safe_load(f)
            for op_weights in find_op_weights(job):
                assert set(op_weights) <= set(rados.OPS), name
                found += 1
        assert found
