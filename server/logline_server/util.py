from asyncio import to_thread


try:
    from compression import zstd
except ImportError:
    try:
        # Python < 3.14 has no compression.zstd; backports.zstd provides the same API.
        from backports import zstd
    except ImportError:
        # Python 3.14+ built without zstd support. Only zst frames fail, the
        # server still starts.
        zstd = None


class ZstdUnavailableError (Exception):
    pass


ZstdError = zstd.ZstdError if zstd is not None else ZstdUnavailableError


async def decompress_zst(compressed_data):
    assert isinstance(compressed_data, bytes)
    if zstd is None:
        raise ZstdUnavailableError('Zstandard decompression is not available: this Python was built without compression.zstd')
    return await to_thread(zstd.decompress, compressed_data)
