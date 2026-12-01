from argparse import Namespace
from logging import DEBUG, INFO

import pytest

from logline_server.configuration import Configuration, ConfigurationError


def make_args(**overrides):
    args = dict(
        conf=None,
        log=None,
        bind=None,
        dest='/tmp',
        tls_cert=None,
        tls_key=None,
        tls_key_password_file=None,
        client_token_hash=['dummyhash'],
        reuse_port=False,
        max_connections=None,
    )
    args.update(overrides)
    return Namespace(**args)


@pytest.mark.parametrize('content', ['', '# everything is commented out\n'], ids=['empty', 'comments-only'])
def test_empty_config_file(tmp_path, content):
    # YAML loads an empty or comments-only document as None; the CLI options
    # from make_args() still have to be enough to configure the server.
    cfg_path = tmp_path / 'conf.yaml'
    cfg_path.write_text(content)
    conf = Configuration(args=make_args(conf=str(cfg_path)))
    assert conf.client_token_hashes == {'dummyhash'}


def test_reuse_port_defaults_to_false():
    conf = Configuration(args=make_args())
    assert conf.reuse_port is False


def test_reuse_port_enabled_via_cli():
    conf = Configuration(args=make_args(reuse_port=True))
    assert conf.reuse_port is True


def test_reuse_port_enabled_via_config_file(tmp_path):
    cfg_path = tmp_path / 'conf.yaml'
    cfg_path.write_text(
        'dest: dst\n'
        'reuse_port: true\n'
        'client_token_hashes: [dummyhash]\n')
    conf = Configuration(args=make_args(conf=str(cfg_path)))
    assert conf.reuse_port is True


def test_reuse_port_disabled_by_default_in_config_file(tmp_path):
    cfg_path = tmp_path / 'conf.yaml'
    cfg_path.write_text(
        'dest: dst\n'
        'client_token_hashes: [dummyhash]\n')
    conf = Configuration(args=make_args(conf=str(cfg_path)))
    assert conf.reuse_port is False


def test_log_file_level_defaults_to_info():
    conf = Configuration(args=make_args())
    assert conf.log_file_level == INFO


def write_conf_with_log_level(tmp_path, level):
    cfg_path = tmp_path / 'conf.yaml'
    cfg_path.write_text(
        'dest: dst\n'
        'client_token_hashes: [dummyhash]\n'
        f'log:\n  level: {level}\n')
    return cfg_path


def test_log_file_level_can_be_set_to_debug(tmp_path):
    cfg_path = write_conf_with_log_level(tmp_path, 'debug')
    conf = Configuration(args=make_args(conf=str(cfg_path)))
    assert conf.log_file_level == DEBUG


def test_log_file_level_is_case_insensitive(tmp_path):
    cfg_path = write_conf_with_log_level(tmp_path, 'INFO')
    conf = Configuration(args=make_args(conf=str(cfg_path)))
    assert conf.log_file_level == INFO


def test_log_file_level_rejects_unknown_level(tmp_path):
    cfg_path = write_conf_with_log_level(tmp_path, 'trace')
    with pytest.raises(ConfigurationError):
        Configuration(args=make_args(conf=str(cfg_path)))


def test_tls_key_password_defaults_to_none(tmp_path, monkeypatch):
    # A TLS key without a password (e.g. from Let's Encrypt) is the common case;
    # create_server() reads conf.tls_password unconditionally.
    monkeypatch.delenv('TLS_KEY_PASSWORD', raising=False)
    cfg_path = tmp_path / 'conf.yaml'
    cfg_path.write_text(
        'dest: dst\n'
        'client_token_hashes: [dummyhash]\n'
        'tls:\n  cert: cert.pem\n  key: key.pem\n')
    conf = Configuration(args=make_args(conf=str(cfg_path)))
    assert conf.use_tls is True
    assert conf.tls_password is None


def test_tls_section_with_all_keys_commented_out(tmp_path):
    # YAML loads a section whose keys are all commented out as None.
    cfg_path = tmp_path / 'conf.yaml'
    cfg_path.write_text(
        'dest: dst\n'
        'client_token_hashes: [dummyhash]\n'
        'tls:\n  # cert: cert.pem\n')
    conf = Configuration(args=make_args(conf=str(cfg_path)))
    assert conf.use_tls is False


def test_max_connections_default():
    assert Configuration(args=make_args()).max_connections == 10000


def test_max_connections_from_config_file_and_cli(tmp_path):
    cfg_path = tmp_path / 'conf.yaml'
    cfg_path.write_text('max_connections: 500\n')
    assert Configuration(args=make_args(conf=str(cfg_path))).max_connections == 500
    assert Configuration(args=make_args(conf=str(cfg_path), max_connections=20)).max_connections == 20


@pytest.mark.parametrize('value', ['0', '-1', 'many', 'true'])
def test_invalid_max_connections_is_rejected(tmp_path, value):
    cfg_path = tmp_path / 'conf.yaml'
    cfg_path.write_text(f'max_connections: {value}\n')
    with pytest.raises(ConfigurationError, match='max_connections'):
        Configuration(args=make_args(conf=str(cfg_path)))
