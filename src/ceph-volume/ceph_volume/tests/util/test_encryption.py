from ceph_volume.util import encryption
from unittest.mock import call, patch, Mock, MagicMock
from typing import Any
import base64
import pytest
import json


class TestNoWorkqueue:
    def setup_method(self):
        encryption.conf.dmcrypt_no_workqueue = None

    @patch('ceph_volume.util.encryption.process.call',
           Mock(return_value=(['cryptsetup 2.7.2 flags: UDEV BLKID KEYRING' \
                               'FIPS KERNEL_CAPI PWQUALITY '], [''], 0)))
    def test_set_dmcrypt_no_workqueue_true(self):
        encryption.set_dmcrypt_no_workqueue()
        assert encryption.conf.dmcrypt_no_workqueue

    @patch('ceph_volume.util.encryption.process.call',
           Mock(return_value=(['cryptsetup 2.0.0'], [''], 0)))
    def test_set_dmcrypt_no_workqueue_false(self):
        encryption.set_dmcrypt_no_workqueue()
        assert encryption.conf.dmcrypt_no_workqueue is None

    @patch('ceph_volume.util.encryption.process.call',
           Mock(return_value=([''], ['fake error'], 1)))
    def test_set_dmcrypt_no_workqueue_cryptsetup_version_fails(self):
        with pytest.raises(RuntimeError):
            encryption.set_dmcrypt_no_workqueue()

    @patch('ceph_volume.util.encryption.process.call',
           Mock(return_value=(['unexpected output'], [''], 0)))
    def test_set_dmcrypt_no_workqueue_pattern_not_found(self):
        with pytest.raises(RuntimeError):
            encryption.set_dmcrypt_no_workqueue()

    @patch('ceph_volume.util.encryption.process.call',
           Mock(return_value=([], [''], 0)))
    def test_set_dmcrypt_no_workqueue_index_error(self):
        with pytest.raises(RuntimeError):
            encryption.set_dmcrypt_no_workqueue()


class TestBypassWorkqueue:
    def setup_method(self):
        encryption.conf.dmcrypt_no_workqueue = None

    @patch('ceph_volume.util.encryption.BackingDeviceRotation.is_rotational', return_value=False)
    def test_bypass_workqueue_non_rotational_no_workqueue_set(self, m_is_rotational):
        encryption.conf.dmcrypt_no_workqueue = True
        assert encryption.bypass_workqueue('/dev/nvme0n1') is True

    @patch('ceph_volume.util.encryption.BackingDeviceRotation.is_rotational', return_value=True)
    def test_bypass_workqueue_rotational_no_workqueue_set(self, m_is_rotational):
        encryption.conf.dmcrypt_no_workqueue = True
        assert encryption.bypass_workqueue('/dev/sda') is False

    @patch('ceph_volume.util.encryption.BackingDeviceRotation.is_rotational', return_value=False)
    def test_bypass_workqueue_non_rotational_no_workqueue_not_set(self, m_is_rotational):
        encryption.conf.dmcrypt_no_workqueue = None
        assert not encryption.bypass_workqueue('/dev/nvme0n1')


class TestGetKeySize(object):
    def test_get_size_from_conf_default(self, conf_ceph_stub):
        conf_ceph_stub('''
        [global]
        fsid=asdf
        ''')
        assert encryption.get_key_size_from_conf() == '512'

    def test_get_size_from_conf_custom(self, conf_ceph_stub):
        conf_ceph_stub('''
        [global]
        fsid=asdf
        [osd]
        osd_dmcrypt_key_size=256
        ''')
        assert encryption.get_key_size_from_conf() == '256'

    def test_get_size_from_conf_custom_invalid(self, conf_ceph_stub):
        conf_ceph_stub('''
        [global]
        fsid=asdf
        [osd]
        osd_dmcrypt_key_size=1024
        ''')
        assert encryption.get_key_size_from_conf() == '512'

class TestStatus(object):

    def test_skips_unuseful_lines(self, stub_call):
        out = ['some line here', '  device: /dev/sdc1']
        stub_call((out, '', 0))
        assert encryption.status('/dev/sdc1') == {'device': '/dev/sdc1'}

    def test_removes_extra_quotes(self, stub_call):
        out = ['some line here', '  device: "/dev/sdc1"']
        stub_call((out, '', 0))
        assert encryption.status('/dev/sdc1') == {'device': '/dev/sdc1'}

    def test_ignores_bogus_lines(self, stub_call):
        out = ['some line here', '  ']
        stub_call((out, '', 0))
        assert encryption.status('/dev/sdc1') == {}


class TestDmsetupRemove(object):

    def test_mapper_exists(self, fake_run, fake_filesystem):
        mapper_name = 'ceph-fsid-nvme2n2-block-dmcrypt'
        fake_filesystem.create_file('/dev/mapper/%s' % mapper_name)
        encryption.dmsetup_remove(mapper_name)
        arguments = fake_run.calls[0]['args'][0]
        assert arguments == ['dmsetup', 'remove', mapper_name]

    def test_mapper_does_not_exist(self, fake_run):
        encryption.dmsetup_remove('ceph-fsid-missing-block-dmcrypt')
        assert fake_run.calls == []


class TestDmcryptClose(object):

    def test_mapper_exists(self, fake_run, fake_filesystem):
        file_name = fake_filesystem.create_file('mapper-device')
        encryption.dmcrypt_close(file_name.path)
        arguments = fake_run.calls[0]['args'][0]
        assert arguments[0] == 'cryptsetup'
        assert arguments[1] == 'remove'
        assert arguments[2].startswith('/')

    def test_mapper_does_not_exist(self, fake_run):
        file_name = '/path/does/not/exist'
        encryption.dmcrypt_close(file_name)
        assert fake_run.calls == []


class TestDmcryptKey(object):

    def test_dmcrypt(self):
        result = encryption.create_dmcrypt_key()
        assert len(base64.b64decode(result)) == 128

class TestLuksFormat(object):
    @patch('ceph_volume.util.encryption.process.call')
    def test_luks_format_command_with_default_size(self, m_call, conf_ceph_stub):
        conf_ceph_stub('[global]\nfsid=abcd')
        expected = [
            'cryptsetup',
            '--batch-mode',
            '--key-size',
            '512',
            '--key-file',
            '-',
            'luksFormat',
            '/dev/foo'
        ]
        encryption.luks_format('abcd', '/dev/foo')
        assert m_call.call_args[0][0] == expected

    @patch('ceph_volume.util.encryption.process.call')
    def test_luks_format_with_extra_option(self, m_call, conf_ceph_stub):
        conf_ceph_stub('[global]\nfsid=abcd')
        expected = [
            'cryptsetup',
            '--batch-mode',
            '--key-size',
            '512',
            '--key-file',
            '-',
            'luksFormat',
            '--fake-custom-opt1',
            '/dev/foo'
        ]
        encryption.luks_format('abcd', '/dev/foo', '--fake-custom-opt1')
        assert m_call.call_args[0][0] == expected

    @patch('ceph_volume.util.encryption.process.call')
    def test_luks_format_command_with_custom_size(self, m_call, conf_ceph_stub):
        conf_ceph_stub('[global]\nfsid=abcd\n[osd]\nosd_dmcrypt_key_size=256')
        expected = [
            'cryptsetup',
            '--batch-mode',
            '--key-size',
            '256',
            '--key-file',
            '-',
            'luksFormat',
            '/dev/foo'
        ]
        encryption.luks_format('abcd', '/dev/foo')
        assert m_call.call_args[0][0] == expected


class TestLuksOpen(object):
    @patch('ceph_volume.util.encryption.bypass_workqueue', return_value=False)
    @patch('ceph_volume.util.encryption.process.call')
    def test_luks_open_command_with_default_size(self, m_call, m_bypass_workqueue, conf_ceph_stub):
        conf_ceph_stub('[global]\nfsid=abcd')
        expected = [
            'cryptsetup',
            '--key-size',
            '512',
            '--key-file',
            '-',
            '--allow-discards',
            'luksOpen',
            '/dev/foo',
            '/dev/bar'
        ]
        encryption.luks_open('abcd', '/dev/foo', '/dev/bar')
        assert m_call.call_args[0][0] == expected

    @patch('ceph_volume.util.encryption.bypass_workqueue', return_value=False)
    @patch('ceph_volume.util.encryption.process.call')
    def test_luks_open_command_with_custom_size(self, m_call, m_bypass_workqueue, conf_ceph_stub):
        conf_ceph_stub('[global]\nfsid=abcd\n[osd]\nosd_dmcrypt_key_size=256')
        expected = [
            'cryptsetup',
            '--key-size',
            '256',
            '--key-file',
            '-',
            '--allow-discards',
            'luksOpen',
            '/dev/foo',
            '/dev/bar'
        ]
        encryption.luks_open('abcd', '/dev/foo', '/dev/bar')
        assert m_call.call_args[0][0] == expected

    @patch('ceph_volume.util.encryption.bypass_workqueue', return_value=False)
    @patch('ceph_volume.util.encryption.process.call')
    def test_luks_format_with_extra_option(self, m_call, m_bypass_workqueue, conf_ceph_stub):
        conf_ceph_stub('[global]\nfsid=abcd')
        expected = [
            'cryptsetup',
            '--key-size',
            '512',
            '--key-file',
            '-',
            '--allow-discards',
            'luksOpen',
            '--fake-custom-opt1',
            '/dev/foo',
            '/dev/bar'
        ]
        encryption.luks_open('abcd', '/dev/foo', '/dev/bar', options='--fake-custom-opt1')
        assert m_call.call_args[0][0] == expected

    @patch('ceph_volume.util.encryption.bypass_workqueue', return_value=False)
    @patch('ceph_volume.util.encryption.process.call')
    def test_luks_open_command_with_tpm(self, m_call, m_bypass_workqueue, conf_ceph_stub):
        fake_mapping: str = 'fake-mapping'
        fake_device: str = 'fake-device'
        expected = [
            '/usr/lib/systemd/systemd-cryptsetup',
            'attach',
            fake_mapping,
            fake_device,
            '-',
            'tpm2-device=auto,discard,headless=true,nofail',
        ]
        encryption.luks_open('', fake_device, fake_mapping, 1)
        assert m_call.call_args[0][0] == expected

    @patch('ceph_volume.util.encryption.bypass_workqueue', return_value=True)
    @patch('ceph_volume.util.encryption.process.call')
    def test_luks_open_command_with_tpm_bypass_workqueue(self, m_call, m_bypass_workqueue, conf_ceph_stub):
        fake_mapping: str = 'fake-mapping'
        fake_device: str = 'fake-device'
        expected = [
            '/usr/lib/systemd/systemd-cryptsetup',
            'attach',
            fake_mapping,
            fake_device,
            '-',
            'tpm2-device=auto,discard,headless=true,nofail,no-read-workqueue,no-write-workqueue',
        ]
        encryption.luks_open('', fake_device, fake_mapping, 1)
        assert m_call.call_args[0][0] == expected


class TestCephLuks2:
    @patch.object(encryption.CephLuks2, 'get_osd_fsid', Mock(return_value='abcd-1234'))
    @patch.object(encryption.CephLuks2, 'is_ceph_encrypted', Mock(return_value=True))
    def test_init_ceph_encrypted(self) -> None:
        assert encryption.CephLuks2('/dev/foo').osd_fsid == 'abcd-1234'

    @patch.object(encryption.CephLuks2, 'get_osd_fsid', Mock(return_value=''))
    @patch.object(encryption.CephLuks2, 'is_ceph_encrypted', Mock(return_value=False))
    def test_init_not_ceph_encrypted(self) -> None:
        assert encryption.CephLuks2('/dev/foo').osd_fsid == ''

    def test_has_luks2_signature(self) -> None:
        with patch('ceph_volume.util.encryption._dd_read', return_value='LUKS'):
            assert encryption.CephLuks2('/dev/foo').has_luks2_signature

    @patch('ceph_volume.util.encryption._dd_read', side_effect=Exception('foo'))
    def test_has_luks2_signature_raises_exception(self, m_dd_read: Any) -> None:
        with pytest.raises(RuntimeError):
            encryption.CephLuks2('/dev/foo').has_luks2_signature

    @patch.object(encryption.CephLuks2, 'get_subsystem', Mock(return_value='ceph_fsid=abcd'))
    @patch.object(encryption.CephLuks2, 'has_luks2_signature', Mock(return_value=True))
    def test_is_ceph_encrypted(self) -> None:
        assert encryption.CephLuks2('/dev/foo').is_ceph_encrypted

    @patch.object(encryption.CephLuks2, 'get_label', Mock(return_value=''))
    @patch.object(encryption.CephLuks2, 'has_luks2_signature', Mock(return_value=True))
    def test_is_not_ceph_encrypted(self) -> None:
        assert not encryption.CephLuks2('/dev/foo').is_ceph_encrypted

    @patch('ceph_volume.util.encryption.process.call', Mock(return_value=MagicMock()))
    def test_config_luks2_invalid_config(self) -> None:
        with pytest.raises(RuntimeError):
            encryption.CephLuks2('/dev/foo').config_luks2({'subsystem': 'ceph_fsid=1234-abcd', 'label': 'foo', 'foo': 'bar'})

    @patch('ceph_volume.util.encryption.process.call', Mock(return_value=MagicMock()))
    def test_config_luks2_invalid_config_keys(self) -> None:
        with pytest.raises(RuntimeError):
            encryption.CephLuks2('/dev/foo').config_luks2({'fake': 'fake-value', 'subsystem': 'ceph_fsid=1234-abcd'})

    @patch('ceph_volume.util.encryption.process.call')
    def test_config_luks2_ok(self, m_call: Any) -> None:
        m_call.return_value = ('', '', 0)
        encryption.CephLuks2('/dev/foo').config_luks2({'label': 'foo', 'subsystem': 'ceph_fsid=1234-abcd'})
        assert m_call.mock_calls == [call(['cryptsetup', 'config', '/dev/foo', '--label', 'foo', '--subsystem', 'ceph_fsid=1234-abcd'], verbose_on_failure=False)]

    @patch('ceph_volume.util.encryption.process.call')
    def test_config_luks2_raises_exception(self, m_call: Any) -> None:
        m_call.return_value = ('', '', 1)
        with pytest.raises(RuntimeError):
            encryption.CephLuks2('/dev/foo').config_luks2({'label': 'foo', 'subsystem': 'ceph_fsid=1234-abcd'})

    def test_get_label(self) -> None:
        with patch('ceph_volume.util.encryption._dd_read', return_value='fake-luks2-label'):
            label: str = encryption.CephLuks2('/dev/foo').get_label()
            assert label == 'fake-luks2-label'

    def test_get_label_raises_exception(self) -> None:
        with patch('ceph_volume.util.encryption._dd_read', side_effect=Exception('fake-error')):
            with pytest.raises(RuntimeError):
                encryption.CephLuks2('/dev/foo').get_label()

    @patch.object(encryption.CephLuks2, 'get_subsystem', Mock(return_value='ceph_fsid=abcd'))
    def test_get_osd_fsid(self) -> None:
        assert encryption.CephLuks2('/dev/foo').get_osd_fsid() == 'abcd'

    @patch.object(encryption.CephLuks2, 'get_label', Mock(return_value='ceph'))
    def test_get_osd_fsid_error(self) -> None:
        result: str = encryption.CephLuks2('/dev/foo').get_osd_fsid()
        assert result == ''

    def test_get_subsystem(self) -> None:
        with patch('ceph_volume.util.encryption._dd_read', return_value='fake-luks2-subsystem'):
            assert encryption.CephLuks2('/dev/foo').get_subsystem() == 'fake-luks2-subsystem'

    def test_get_subsystem_raises_exception(self) -> None:
        with patch('ceph_volume.util.encryption._dd_read', side_effect=Exception('fake-error')):
            with pytest.raises(RuntimeError):
                encryption.CephLuks2('/dev/foo').get_subsystem()

    def test_get_json_area(self) -> None:
        mock_json_data = '{"tokens": {"1": {"type": "systemd-tpm2"}}}'
        with patch('ceph_volume.util.encryption._dd_read', return_value=mock_json_data):
            assert encryption.CephLuks2('/dev/foo').get_json_area() == json.loads(mock_json_data)

    def test_get_json_area_invalid(self) -> None:
        with patch('ceph_volume.util.encryption._dd_read', return_value='invalid-json-data'):
            with pytest.raises(RuntimeError):
                encryption.CephLuks2('/dev/foo').get_json_area()

    def test_get_json_area_exception_caught(self) -> None:
        with patch('ceph_volume.util.encryption._dd_read', side_effect=OSError):
            with pytest.raises(OSError):
                encryption.CephLuks2('/dev/foo').get_json_area()

    @patch('ceph_volume.util.encryption.lsblk', Mock(return_value={'FSTYPE': 'crypto_LUKS'}))
    @patch.object(encryption.CephLuks2, 'get_json_area', Mock(return_value={"tokens": {"1": {"type": "systemd-tpm2"}}}))
    def test_is_tpm2_enrolled_true(self) -> None:
        assert encryption.CephLuks2('/dev/foo').is_tpm2_enrolled

    @patch('ceph_volume.util.encryption.lsblk', Mock(return_value={'FSTYPE': 'whatever'}))
    def test_is_tpm2_enrolled_false_not_a_luks_device(self) -> None:
        assert not encryption.CephLuks2('/dev/foo').is_tpm2_enrolled

    @patch('ceph_volume.util.encryption.lsblk', Mock(return_value={'FSTYPE': 'crypto_LUKS'}))
    @patch.object(encryption.CephLuks2, 'get_json_area', Mock(return_value={"whatever": "fake-value"}))
    def test_is_tpm2_enrolled_false_not_enrolled_with_tpm2(self) -> None:
        assert not encryption.CephLuks2('/dev/foo').is_tpm2_enrolled


class TestValidateHwOpalCliArgs:
    def test_ok_hw_opal_only(self, factory):
        encryption.validate_hw_opal_cli_args(factory(hw_opal_only=True, dmcrypt=False))

    def test_ok_dmcrypt_only(self, factory):
        encryption.validate_hw_opal_cli_args(factory(hw_opal_only=False, dmcrypt=True))

    def test_mutually_exclusive(self, factory):
        with pytest.raises(RuntimeError) as err:
            encryption.validate_hw_opal_cli_args(
                factory(hw_opal_only=True, dmcrypt=True)
            )
        assert 'mutually exclusive' in str(err.value)

    def test_tpm_ok_without_admin_env(self, factory, monkeypatch):
        monkeypatch.delenv('CEPH_VOLUME_OPAL_ADMIN_KEY', raising=False)
        encryption.validate_hw_opal_cli_args(
            factory(hw_opal_only=True, dmcrypt=False, with_tpm=True)
        )


class TestGetOpalAdminKey:
    def test_falls_back_to_luks_key(self, monkeypatch):
        monkeypatch.delenv('CEPH_VOLUME_OPAL_ADMIN_KEY', raising=False)
        assert encryption.get_opal_admin_key('luks-secret') == 'luks-secret'

    def test_prefers_env(self, monkeypatch):
        monkeypatch.setenv('CEPH_VOLUME_OPAL_ADMIN_KEY', 'admin-pin')
        assert encryption.get_opal_admin_key('luks-secret') == 'admin-pin'


class TestHwOpalMappingName:
    @patch('ceph_volume.util.encryption.lsblk', Mock(return_value={'KNAME': 'nvme0n1'}))
    def test_uses_kname(self):
        assert encryption.hw_opal_mapping_name('/dev/nvme0n1') == 'ceph-hw-opal-nvme0n1'

    @patch('ceph_volume.util.encryption.lsblk', Mock(return_value={}))
    def test_falls_back_to_basename(self):
        assert encryption.hw_opal_mapping_name('/dev/sda') == 'ceph-hw-opal-sda'


class TestLuksFormatHwOpal:
    @patch('ceph_volume.util.encryption.process.call')
    def test_command_and_stdin(self, m_call):
        m_call.return_value = ([], [], 0)
        encryption.luks_format_hw_opal('luks-key', 'admin-pin', '/dev/sda')
        cmd = m_call.call_args[0][0]
        assert cmd[0] == 'cryptsetup'
        assert '--hw-opal-only' in cmd
        assert '--force-password' in cmd
        assert '--type' in cmd and 'luks2' in cmd
        assert 'luksFormat' in cmd
        assert '/dev/sda' in cmd
        assert m_call.call_args[1]['stdin'] == 'admin-pin\n'

    @patch('ceph_volume.util.encryption.process.call')
    def test_raises_on_failure(self, m_call):
        m_call.return_value = ([], ['permission denied'], 1)
        with pytest.raises(RuntimeError) as err:
            encryption.luks_format_hw_opal('k', 'a', '/dev/sda')
        assert '--hw-opal-only' in str(err.value)


class TestLuksEraseHwOpal:
    @patch('ceph_volume.util.encryption.process.call')
    def test_erase(self, m_call):
        m_call.return_value = ([], [], 0)
        encryption.luks_erase_hw_opal('/dev/sda', 'admin-pin')
        cmd = m_call.call_args[0][0]
        assert cmd == [
            'cryptsetup', '--batch-mode', 'erase', '--key-file', '-', '/dev/sda'
        ]
        assert m_call.call_args[1]['stdin'] == 'admin-pin'

    @patch('ceph_volume.util.encryption.process.call')
    def test_factory_reset(self, m_call):
        m_call.return_value = ([], [], 0)
        encryption.luks_erase_hw_opal('/dev/sda', 'psid', factory_reset=True)
        cmd = m_call.call_args[0][0]
        assert '--hw-opal-factory-reset' in cmd
        assert 'erase' in cmd

    @patch('ceph_volume.util.encryption.process.call')
    def test_raises_on_failure(self, m_call):
        m_call.return_value = ([], ['bad pin'], 1)
        with pytest.raises(RuntimeError):
            encryption.luks_erase_hw_opal('/dev/sda', 'admin-pin')


class TestDeviceIsHwOpal:
    def test_activate_path_prefix(self):
        assert encryption.device_is_hw_opal(
            '/dev/sda', '/dev/mapper/ceph-hw-opal-sda'
        )

    @patch.object(encryption.CephLuks2, 'get_json_area')
    def test_json_area(self, m_area):
        m_area.return_value = {'segments': {'0': {'type': 'hw-opal'}}}
        assert encryption.device_is_hw_opal('/dev/sda')

    @patch.object(encryption.CephLuks2, 'get_json_area')
    def test_not_opal(self, m_area):
        m_area.return_value = {'segments': {'0': {'type': 'crypt'}}}
        assert not encryption.device_is_hw_opal('/dev/sda')


class TestOsdIdFromLuksLabel:
    def test_parses_label(self):
        assert encryption.osd_id_from_luks_label('ceph.osd_id=12') == '12'

    def test_empty(self):
        assert encryption.osd_id_from_luks_label('') == ''


class TestListCephHwOpalDevices:
    @patch('ceph_volume.util.encryption.lsblk_all')
    @patch('ceph_volume.util.encryption.device_is_hw_opal', return_value=True)
    @patch('ceph_volume.util.encryption.hw_opal_mapping_name', return_value='ceph-hw-opal-sda')
    def test_discovers_from_luks_header(self, m_map, m_is_opal, m_lsblk):
        m_lsblk.return_value = [{'NAME': '/dev/sda'}]
        luks = Mock()
        luks.is_ceph_encrypted = True
        luks.osd_fsid = 'fsid-1'
        luks.is_tpm2_enrolled = False
        luks.get_label.return_value = 'ceph.osd_id=7'
        with patch('ceph_volume.util.encryption.CephLuks2', return_value=luks):
            found = encryption.list_ceph_hw_opal_devices()
        assert found == [{
            'device': '/dev/sda',
            'osd_fsid': 'fsid-1',
            'osd_id': '7',
            'with_tpm': '0',
            'mapping': 'ceph-hw-opal-sda',
        }]

    @patch('ceph_volume.util.encryption.lsblk_all')
    @patch('ceph_volume.util.encryption.device_is_hw_opal', return_value=True)
    def test_filters_by_osd_fsid(self, m_is_opal, m_lsblk):
        m_lsblk.return_value = [{'NAME': '/dev/sda'}]
        luks = Mock()
        luks.is_ceph_encrypted = True
        luks.osd_fsid = 'other-fsid'
        luks.is_tpm2_enrolled = False
        luks.get_label.return_value = 'ceph.osd_id=7'
        with patch('ceph_volume.util.encryption.CephLuks2', return_value=luks):
            assert encryption.list_ceph_hw_opal_devices(osd_fsid='fsid-1') == []


class TestResolveOpalAdminKeyForErase:
    def test_env_admin(self, monkeypatch):
        monkeypatch.setenv('CEPH_VOLUME_OPAL_ADMIN_KEY', 'admin-pin')
        assert encryption.resolve_opal_admin_key_for_erase() == 'admin-pin'

    def test_raises_without_key(self, monkeypatch):
        monkeypatch.delenv('CEPH_VOLUME_OPAL_ADMIN_KEY', raising=False)
        monkeypatch.delenv('CEPH_VOLUME_DMCRYPT_SECRET', raising=False)
        with pytest.raises(RuntimeError) as err:
            encryption.resolve_opal_admin_key_for_erase()
        assert 'Unable to resolve OPAL admin key' in str(err.value)

    @patch('ceph_volume.util.encryption.get_dmcrypt_key_with_lockbox_secret')
    def test_prefers_management_key(self, m_get, monkeypatch):
        monkeypatch.delenv('CEPH_VOLUME_OPAL_ADMIN_KEY', raising=False)
        monkeypatch.delenv('CEPH_VOLUME_DMCRYPT_SECRET', raising=False)
        m_get.return_value = 'mgmt-pin'
        assert encryption.resolve_opal_admin_key_for_erase(
            osd_fsid='fsid-1',
            lockbox_secret='lockbox',
        ) == 'mgmt-pin'
        m_get.assert_called_once_with(
            'fsid-1', 'lockbox', key_type='management'
        )

    @patch('ceph_volume.util.encryption.get_dmcrypt_key_with_lockbox_secret')
    def test_falls_back_to_luks_key(self, m_get, monkeypatch):
        monkeypatch.delenv('CEPH_VOLUME_OPAL_ADMIN_KEY', raising=False)
        monkeypatch.delenv('CEPH_VOLUME_DMCRYPT_SECRET', raising=False)

        def _side_effect(osd_fsid, lockbox_secret, key_type='luks'):
            if key_type == 'management':
                raise RuntimeError('missing')
            return 'luks-secret'

        m_get.side_effect = _side_effect
        assert encryption.resolve_opal_admin_key_for_erase(
            osd_fsid='fsid-1',
            lockbox_secret='lockbox',
        ) == 'luks-secret'


class TestCephLockboxToken:
    @patch('ceph_volume.util.encryption.process.call')
    def test_write_token(self, m_call):
        m_call.return_value = ([], [], 0)
        encryption.write_ceph_lockbox_token('/dev/sda', 'lockbox-secret')
        cmd = m_call.call_args[0][0]
        assert cmd == ['cryptsetup', 'token', 'import', '/dev/sda']
        assert 'lockbox-secret' in m_call.call_args[1]['stdin']
        assert m_call.call_args[1]['logfile_verbose'] is False

    @patch.object(
        encryption.CephLuks2,
        'get_json_area',
        return_value={
            'tokens': {
                '0': {'type': 'systemd-tpm2', 'keyslots': ['0']},
                '1': {
                    'type': 'ceph-osd-lockbox',
                    'keyslots': [],
                    'cephx_lockbox_secret': 'lockbox-secret',
                },
            }
        },
    )
    def test_read_token(self, m_area):
        assert encryption.read_ceph_lockbox_token('/dev/sda') == 'lockbox-secret'

    @patch.object(
        encryption.CephLuks2,
        'get_json_area',
        return_value={'tokens': {'0': {'type': 'systemd-tpm2'}}},
    )
    def test_read_token_missing(self, m_area):
        assert encryption.read_ceph_lockbox_token('/dev/sda') is None


class TestResolveOpalLuksSecret:
    def test_tpm_returns_empty(self):
        assert encryption.resolve_opal_luks_secret(with_tpm=True) == ''

    @patch('ceph_volume.util.encryption.get_dmcrypt_key_with_lockbox_secret')
    @patch(
        'ceph_volume.util.encryption.read_ceph_lockbox_token',
        return_value='lockbox-secret',
    )
    def test_from_luks_token(self, m_read, m_fetch):
        m_fetch.return_value = 'luks-from-mon'
        assert encryption.resolve_opal_luks_secret(
            osd_fsid='fsid-1', device='/dev/sda'
        ) == 'luks-from-mon'
        m_read.assert_called_once_with('/dev/sda')
        m_fetch.assert_called_once_with('fsid-1', 'lockbox-secret')

    @patch(
        'ceph_volume.util.encryption.read_ceph_lockbox_token',
        return_value=None,
    )
    def test_raises_without_source(self, m_read):
        with pytest.raises(RuntimeError) as err:
            encryption.resolve_opal_luks_secret(
                osd_fsid='fsid-1', device='/dev/sda'
            )
        assert 'Unable to unlock OPAL device' in str(err.value)


class TestEnsureHwOpalOpened:
    @patch('ceph_volume.util.encryption.process.call')
    @patch('ceph_volume.util.encryption.open_hw_opal_device')
    @patch('ceph_volume.util.encryption.resolve_opal_luks_secret')
    @patch('ceph_volume.util.encryption.os.path.exists', return_value=True)
    @patch('ceph_volume.util.encryption.list_ceph_hw_opal_devices')
    def test_skips_secret_when_mapper_open(
        self, m_list, m_exists, m_resolve, m_open, m_call
    ):
        m_list.return_value = [{
            'device': '/dev/sda',
            'osd_fsid': 'fsid-1',
            'osd_id': '0',
            'with_tpm': '0',
            'mapping': 'ceph-hw-opal-sda',
        }]
        encryption.ensure_hw_opal_opened('0', 'fsid-1')
        assert not m_resolve.called
        assert not m_open.called
        assert not m_call.called

    @patch('ceph_volume.util.encryption.process.call')
    @patch('ceph_volume.util.encryption.open_hw_opal_device')
    @patch(
        'ceph_volume.util.encryption.resolve_opal_luks_secret',
        return_value='',
    )
    @patch('ceph_volume.util.encryption.os.path.exists', return_value=False)
    @patch('ceph_volume.util.encryption.list_ceph_hw_opal_devices')
    def test_tpm_opens_without_secret(
        self, m_list, m_exists, m_resolve, m_open, m_call
    ):
        m_list.return_value = [{
            'device': '/dev/sda',
            'osd_fsid': 'fsid-1',
            'osd_id': '0',
            'with_tpm': '1',
            'mapping': 'ceph-hw-opal-sda',
        }]
        encryption.ensure_hw_opal_opened('0', 'fsid-1')
        m_resolve.assert_called_once_with(
            osd_id='0',
            osd_fsid='fsid-1',
            with_tpm=True,
            device='/dev/sda',
        )
        m_open.assert_called_once_with(
            '/dev/sda', 'ceph-hw-opal-sda', with_tpm=True, secret=''
        )


class TestPrepareHwOpalDevice:
    @patch('ceph_volume.util.encryption.os.path.exists', return_value=True)
    def test_returns_existing_mapper(self, m_exists):
        path = encryption.prepare_hw_opal_device('key', '/dev/sda', 'ceph-hw-opal-sda')
        assert path == '/dev/mapper/ceph-hw-opal-sda'

    @patch('ceph_volume.util.encryption.os.path.exists')
    @patch('ceph_volume.util.encryption.luks_open')
    @patch('ceph_volume.util.encryption.luks_format_hw_opal')
    @patch('ceph_volume.util.encryption.get_opal_admin_key', return_value='admin')
    @patch('ceph_volume.util.encryption.device_has_luks2', return_value=False)
    def test_formats_and_opens(
        self, m_has_luks2, m_admin, m_format, m_open, m_exists
    ):
        m_exists.side_effect = [False, True]
        path = encryption.prepare_hw_opal_device('key', '/dev/sda', 'ceph-hw-opal-sda')
        m_format.assert_called_once_with('key', 'admin', '/dev/sda')
        m_open.assert_called_once_with(
            'key', '/dev/sda', 'ceph-hw-opal-sda',
            key_size=encryption.HW_OPAL_KEY_SIZE,
        )
        assert path == '/dev/mapper/ceph-hw-opal-sda'

    @patch('ceph_volume.util.encryption.os.path.exists')
    @patch('ceph_volume.util.encryption.luks_open')
    @patch('ceph_volume.util.encryption.device_has_luks2', return_value=True)
    def test_skips_format_when_already_luks2(self, m_has_luks2, m_open, m_exists):
        m_exists.side_effect = [False, True]
        with patch('ceph_volume.util.encryption.luks_format_hw_opal') as m_format:
            encryption.prepare_hw_opal_device('key', '/dev/sda', 'ceph-hw-opal-sda')
            assert not m_format.called

    @patch('ceph_volume.util.encryption.os.path.exists', return_value=False)
    @patch('ceph_volume.util.encryption.luks_open')
    @patch('ceph_volume.util.encryption.device_has_luks2', return_value=True)
    def test_raises_when_mapper_missing_after_open(
        self, m_has_luks2, m_open, m_exists
    ):
        with pytest.raises(RuntimeError) as err:
            encryption.prepare_hw_opal_device('key', '/dev/sda', 'ceph-hw-opal-sda')
        assert 'Unable to open OPAL LUKS mapping' in str(err.value)
