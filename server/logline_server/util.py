from asyncio import to_thread


try:
    from compression import zstd
except ImportError:
    # Python < 3.14 has no compression.zstd; backports.zstd provides the same API.
    from backports import zstd


async def decompress_zst(compressed_data):
    assert isinstance(compressed_data, bytes)
    return await to_thread(zstd.decompress, compressed_data)
