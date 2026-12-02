'''
Tests of the msgspec models that validate the agent's JSON metadata.
'''

from pytest import mark, raises

from logline_server.protocol import Auth, DataMeta, Header, ProtocolError, RenameMeta, decode


def header(**overrides):
    value = {
        'hostname': 'host.example.com',
        'directory': '/var/log',
        'target': 'app.log',
        'prefix': {'length': 4, 'sha1': 'x'},
        'auth': {'client_token': 'super-secret-client-token'},
    }
    value.update(overrides)
    return value


def test_valid_header_is_decoded():
    h = decode(header(), Header, 'header')
    assert (h.hostname, h.directory, h.target, h.prefix.length, h.auth.client_token) == \
        ('host.example.com', '/var/log', 'app.log', 4, 'super-secret-client-token')


def test_unknown_fields_are_ignored():
    assert decode(header(future_field={'x': 1}), Header, 'header').target == 'app.log'


@mark.parametrize('overrides', [
    {'prefix': {'length': True, 'sha1': 'x'}},
    {'prefix': {'length': '4', 'sha1': 'x'}},
    {'prefix': {'length': -1, 'sha1': 'x'}},
    {'hostname': ''},
    {'hostname': 42},
    {'target': None},
    {'auth': 'super-secret-client-token'},
    {'auth': {'client_token': ['super-secret-client-token']}},
], ids=['bool-length', 'string-length', 'negative-length', 'empty-hostname', 'int-hostname',
        'null-target', 'auth-string', 'token-list'])
def test_invalid_header_is_rejected_without_showing_values(overrides):
    with raises(ProtocolError) as e:
        decode(header(**overrides), Header, 'header')
    assert str(e.value).startswith('Invalid header: ')
    assert 'super-secret-client-token' not in str(e.value)


def test_missing_header_field_is_rejected():
    value = header()
    del value['target']
    with raises(ProtocolError, match='target'):
        decode(value, Header, 'header')


def test_data_meta_offset_must_be_an_int():
    assert decode({'offset': 5, 'compression': None}, DataMeta, 'data').offset == 5
    assert decode({'offset': 5}, DataMeta, 'data').compression is None
    for bad in (True, 5.0, '5', None):
        with raises(ProtocolError):
            decode({'offset': bad}, DataMeta, 'data')


def test_rename_meta_uses_from_and_to():
    r = decode({'from': 'a.log', 'to': 'a.log.1'}, RenameMeta, 'rename')
    assert (r.src, r.dst) == ('a.log', 'a.log.1')


def test_instances_are_returned_unchanged():
    meta = DataMeta(offset=0)
    assert decode(meta, DataMeta, 'data') is meta


@mark.parametrize('value', [
    {'client_token': 5},
    'super-secret-client-token',
    None,
], ids=['int-token', 'string-auth', 'null-auth'])
def test_invalid_auth_is_rejected(value):
    with raises(ProtocolError) as e:
        decode(value, Auth, 'auth')
    assert 'super-secret-client-token' not in str(e.value)


@mark.parametrize('value', [
    {'from': 'a.log'},
    {'from': 'a.log', 'to': 5},
    None,
    ['a.log', 'b.log'],
], ids=['missing-to', 'int-to', 'null', 'list'])
def test_invalid_rename_meta_is_rejected(value):
    with raises(ProtocolError):
        decode(value, RenameMeta, 'rename')
