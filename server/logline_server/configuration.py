from logging import DEBUG, INFO, getLogger
import os
from pathlib import Path
import re

import yaml


logger = getLogger(__name__)

LOG_FILE_LEVELS = {'debug': DEBUG, 'info': INFO}


class ConfigurationError (Exception):
    '''
    This exception means that some user input is missing.
    '''


class Configuration:
    '''
    Logline Server configuration
    '''

    default_port = 5645
    default_max_connections = 10000

    def __init__(self, args):
        if args.conf:
            cfg_path = Path(args.conf)
        elif os.environ.get('CONF_FILE'):
            cfg_path = Path(os.environ['CONF_FILE'])
        else:
            cfg_path = None

        if cfg_path:
            cfg_dir = cfg_path.parent
            # An empty or comments-only file loads as None.
            cfg = yaml.safe_load(cfg_path.read_text()) or {}
        else:
            cfg = {}

        log_cfg = cfg.get('log') or {}
        if args.log:
            self.log_file = Path(args.log)
        elif log_cfg.get('file'):
            self.log_file = cfg_dir / log_cfg['file']
        else:
            self.log_file = None

        self.log_file_level = parse_log_file_level(log_cfg.get('level'))

        if args.bind:
            self.bind_host, self.bind_port = parse_address(args.bind)
        elif cfg.get('bind'):
            self.bind_host, self.bind_port = parse_address(cfg['bind'])
        else:
            self.bind_host, self.bind_port = '', self.default_port

        self.reuse_port = bool(args.reuse_port or cfg.get('reuse_port'))

        max_connections = args.max_connections
        if max_connections is None:
            max_connections = cfg.get('max_connections', self.default_max_connections)
        if not isinstance(max_connections, int) or isinstance(max_connections, bool) or max_connections < 1:
            raise ConfigurationError(f'max_connections must be a positive integer, got {max_connections!r}')
        self.max_connections = max_connections

        if args.dest:
            self.destination_directory = Path(args.dest)
        elif cfg.get('dest'):
            self.destination_directory = cfg_dir / cfg['dest']
        else:
            raise ConfigurationError('Destination directory not configured')

        # `tls:` with all keys commented out loads as None, hence `or {}`.
        tls_cfg = cfg.get('tls') or {}

        if args.tls_cert:
            self.tls_cert_file = Path(args.tls_cert)
        elif tls_cfg.get('cert'):
            self.tls_cert_file = cfg_dir / tls_cfg['cert']
        else:
            self.tls_cert_file = None

        if args.tls_key:
            self.tls_key_file = Path(args.tls_key)
        elif tls_cfg.get('key'):
            self.tls_key_file = cfg_dir / tls_cfg['key']
        else:
            self.tls_key_file = None

        if args.tls_key_password_file:
            self.tls_password = Path(args.tls_key_password_file).read_text().strip()
        elif tls_cfg.get('key_password_file'):
            self.tls_password = (cfg_dir / tls_cfg['key_password_file']).read_text().strip()
        elif tls_cfg.get('key_password'):
            self.tls_password = tls_cfg['key_password']
        elif os.environ.get('TLS_KEY_PASSWORD'):
            self.tls_password = os.environ['TLS_KEY_PASSWORD']
        else:
            self.tls_password = None

        self.use_tls = bool(self.tls_cert_file)

        self.client_token_hashes = set()
        if args.client_token_hash:
            self.client_token_hashes.update(args.client_token_hash)
        if cfg.get('client_token_hashes'):
            assert isinstance(cfg['client_token_hashes'], list)
            self.client_token_hashes.update(cfg['client_token_hashes'])
        if not self.client_token_hashes:
            raise ConfigurationError('No client token hashes configured')

        metrics_cfg = cfg.get('metrics') or {}
        self.metrics_enabled = bool(metrics_cfg.get('enabled'))
        if os.environ.get('OTEL_SDK_DISABLED', '').strip().lower() == 'true':
            self.metrics_enabled = False
        # Endpoint falls back to the standard OTEL_EXPORTER_OTLP_ENDPOINT env var,
        # then (when left as None) to the SDK's own localhost:4317 default.
        self.metrics_endpoint = metrics_cfg.get('endpoint') or os.environ.get('OTEL_EXPORTER_OTLP_ENDPOINT')
        # Optional host.name override. The server normally leaves host.name unset
        # and lets the collector's resource detection supply the real host; set
        # this only when running where that detection is unavailable or wrong
        # (e.g. a container without host networking).
        self.metrics_host_name = (metrics_cfg.get('host_name') or os.environ.get('LOGLINE_HOST_NAME')) if self.metrics_enabled else None


def parse_log_file_level(value):
    if not value:
        return INFO
    try:
        return LOG_FILE_LEVELS[str(value).strip().lower()]
    except KeyError:
        raise ConfigurationError('Unknown log level: {!r} (expected one of {})'.format(
            value, ', '.join(sorted(LOG_FILE_LEVELS))))


def parse_address(s):
    m = re.match(r'^([^:]+):([0-9]+)$', s)
    if m:
        host, port = m.groups()
        return host, int(port)
    m = re.match(r'^:?([0-9]+)$', s)
    if m:
        port, = m.groups()
        return '', int(port)
    raise Exception(f'Unknown address format: {s}')

