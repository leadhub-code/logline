from asyncio import to_thread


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


async def decompress_zst(compressed_data):
    assert isinstance(compressed_data, bytes)
    if zstd is None:
        raise ZstdUnavailableError('Zstandard decompression is not available: neither compression.zstd nor backports.zstd can be imported')
    return await to_thread(zstd.decompress, compressed_data)
