import gzip
from io import BytesIO


try:
    from compression import zstd
except ImportError:
    try:
        # Python < 3.14 has no compression.zstd; backports.zstd provides the same API.
        from backports import zstd
    except ImportError:
        # Neither is available, e.g. a Python 3.14+ build without zstd support.
        # Only zst frames fail, the server still starts.
        zstd = None


class ZstdUnavailableError (Exception):
    pass


class _NoZstdError (Exception):
    '''Never raised; stands in for zstd.ZstdError when zstd is not available.'''


ZSTD_AVAILABLE = zstd is not None
ZstdError = zstd.ZstdError if ZSTD_AVAILABLE else _NoZstdError


def open_gzip(fileobj):
    return gzip.GzipFile(fileobj=fileobj, mode='rb')


def open_zst(fileobj):
    if zstd is None:
        raise ZstdUnavailableError('Zstandard decompression is not available: neither compression.zstd nor backports.zstd can be imported')
    return zstd.ZstdFile(fileobj)


def read_limited(open_func, compressed_data, limit):
    '''
    Decompress ``compressed_data`` with the file reader that ``open_func``
    opens on it. Return the decompressed bytes, or None if they would exceed
    ``limit`` bytes. At most ``limit + 1`` bytes are ever decompressed, so a
    small frame with a huge compression ratio cannot exhaust memory.
    '''
    with open_func(BytesIO(compressed_data)) as f:
        data = f.read(limit + 1)
    return data if len(data) <= limit else None
