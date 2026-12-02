'''
Typed models of the JSON metadata the agent sends, see Protocol.md.

The agent stays on the standard library and sends plain JSON; only the server
validates it with these models. Unknown fields are ignored, so newer agents can
add fields without breaking older servers.
'''

from typing import Annotated

import msgspec


class ProtocolError (Exception):
    pass


NonNegativeInt = Annotated[int, msgspec.Meta(ge=0)]


class Prefix (msgspec.Struct):
    length: NonNegativeInt
    sha1: str


class Auth (msgspec.Struct):
    client_token: str | None = None


class Header (msgspec.Struct):
    '''Metadata of the ``logline-agent-v1`` handshake.'''
    hostname: Annotated[str, msgspec.Meta(min_length=1)]
    directory: str
    target: str
    prefix: Prefix
    auth: Auth


class DataMeta (msgspec.Struct):
    '''Metadata of a ``data`` frame.'''
    offset: int
    compression: str | None = None


class RenameMeta (msgspec.Struct, rename={'src': 'from', 'dst': 'to'}):
    '''Metadata of a ``rename`` frame.'''
    src: str
    dst: str


def decode(value, model, what):
    '''
    Validate decoded JSON ``value`` against ``model`` and return it as a model
    instance; an instance is returned as it is. Raise ProtocolError otherwise.

    Validation is strict (no conversions: ``true`` is not an int, ``"5"`` is not
    a number). For the types used here (str, int, nested structs and their
    constraints) msgspec's error messages name the type and the path, never the
    value, so a client token cannot end up in the log through them. Literal and
    Enum fields, tagged unions and ``forbid_unknown_fields`` do quote the value
    or key, so keep them away from anything that may hold a secret.
    '''
    if isinstance(value, model):
        return value
    try:
        return msgspec.convert(value, model, strict=True)
    except msgspec.ValidationError as e:
        raise ProtocolError(f'Invalid {what}: {e}') from None
