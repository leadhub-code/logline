import gzip
from io import BytesIO
import lzma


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


# Upper bound on the memory the lzma decoder may use, mostly for the dictionary
# whose size the compressed stream declares. 128 MiB decodes everything that
# `xz -9` (64 MiB dictionary) produces.
lzma_memlimit = 128 * 1024 * 1024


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
    ``limit`` bytes. At most ``limit + 1`` bytes are ever decompressed, so the
    output of a small frame with a huge compression ratio stays bounded.
    '''
    with open_func(BytesIO(compressed_data)) as f:
        data = f.read(limit + 1)
    return data if len(data) <= limit else None


def lzma_read_limited(compressed_data, limit):
    '''
    Like ``read_limited`` for lzma (.xz or legacy .lzma), but also bound the
    decoder memory by ``lzma_memlimit``, which LZMAFile cannot do. A stream
    that needs more raises LZMAError. Concatenated streams are decoded and
    trailing garbage after the first stream is ignored, like lzma.decompress.
    '''
    out = bytearray()
    data = compressed_data
    first = True
    while True:
        decompressor = lzma.LZMADecompressor(memlimit=lzma_memlimit)
        try:
            out += decompressor.decompress(data, max_length=limit + 1 - len(out))
        except lzma.LZMAError:
            if first:
                raise
            break  # leftover data is not an lzma stream; ignore it
        if len(out) > limit:
            return None
        if not decompressor.eof:
            raise EOFError('Compressed data ended before the end-of-stream marker was reached')
        first = False
        data = decompressor.unused_data
        if not data:
            return bytes(out)
    return bytes(out)
