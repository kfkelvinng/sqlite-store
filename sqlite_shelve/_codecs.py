"""The compression formats a shelf can store its values in.

Each value starts with bytes that say which format it is in, so one shelf can
hold several, and reading needs no setting.
"""
import bz2
import functools
import gzip
import sys
import zlib
from typing import Any, Callable, NamedTuple

Compress = Callable[[bytes], bytes]


def _needs(package: str, compression: str) -> ImportError:
    return ImportError(f"{compression} compression needs another package: pip install {package}")


def _zstd_module() -> Any:
    try:
        if sys.version_info >= (3, 14):
            from compression import zstd
        else:
            from backports import zstd
    except ImportError:
        raise _needs("backports.zstd", "zstd") from None
    return zstd


def _lz4_module() -> Any:
    try:
        import lz4.frame
    except ImportError:
        raise _needs("lz4", "lz4") from None
    return lz4.frame


def _brotli_module() -> Any:
    try:
        import brotli
    except ImportError:
        raise _needs("brotli", "brotli") from None
    return brotli


def checksum(dictionary: bytes) -> bytes:
    return zlib.adler32(dictionary).to_bytes(4, "big")


@functools.lru_cache(maxsize=8)
def _zstd_dict(dictionary: bytes) -> Any:
    return _zstd_module().ZstdDict(dictionary, is_raw=True)  # preparing one is slow


# --- Each of these makes a function that compresses one value -----------------

def _gzip(level: int, dictionary: bytes = None) -> Compress:
    if dictionary is not None and level > 0:  # gzip's own format can't use one
        return _zlib(level, dictionary)
    return lambda data: gzip.compress(data, level)


def _zlib(level: int, dictionary: bytes = None) -> Compress:
    if dictionary is None or level == 0:
        return lambda data: zlib.compress(data, level)
    start = zlib.compressobj(level, zdict=dictionary)

    def compress(data):
        c = start.copy()  # loading a dictionary is slow
        return c.compress(data) + c.flush()
    return compress


def _zstd(level: int, dictionary: bytes = None) -> Compress:
    zstd = _zstd_module()
    options = {zstd.CompressionParameter.compression_level: level, zstd.CompressionParameter.checksum_flag: 1}
    if dictionary is None:
        return lambda data: zstd.compress(data, options=options)
    # Zstandard can return wrong data for a wrong dictionary, so say which one it needs
    start, prepared = b"ZD" + checksum(dictionary), _zstd_dict(dictionary).as_digested_dict
    return lambda data: start + zstd.compress(data, options=options, zstd_dict=prepared)


def _bz2(level: int) -> Compress:
    return lambda data: bz2.compress(data, level)


def _xz(level: int) -> Compress:
    import lzma
    return lambda data: lzma.compress(data, preset=level)


def _lz4(level: int) -> Compress:
    frame = _lz4_module()
    return lambda data: frame.compress(data, compression_level=level, content_checksum=True)


def _brotli(level: int) -> Compress:
    brotli = _brotli_module()
    return lambda data: b"BR" + brotli.compress(data, quality=level)  # its format has no mark of its own


class Codec(NamedTuple):
    compressor: Callable[..., Compress]
    lowest: int
    highest: int
    default: int
    dictionaries: bool = False


CODECS = {
    "gzip": Codec(_gzip, 0, 9, 6, dictionaries=True),
    "zlib": Codec(_zlib, 0, 9, 6, dictionaries=True),
    "bz2": Codec(_bz2, 1, 9, 9),
    "xz": Codec(_xz, 0, 9, 6),
    "zstd": Codec(_zstd, 1, 22, 3, dictionaries=True),
    "lz4": Codec(_lz4, 0, 12, 0),
    "brotli": Codec(_brotli, 0, 11, 5),
}


def decompress(blb: bytes, dictionary: Callable[[bytes], bytes]) -> bytes:
    """Undo any of the above. dictionary(checksum) finds the dictionary a value needs."""
    if blb[:2] == b"\x1f\x8b":
        return gzip.decompress(blb)
    if blb[:1] == b"\x78":
        if not blb[1:2] or not blb[1] & 0x20:  # the flag for a dictionary (RFC 1950)
            return zlib.decompress(blb)
        unzip = zlib.decompressobj(zdict=dictionary(blb[2:6]))
        data = unzip.decompress(blb) + unzip.flush()
        if not unzip.eof:
            raise EOFError("a stored value ends too early: the file may be damaged")
        return data
    if blb[:2] == b"ZD":
        return _zstd_module().decompress(blb[6:], zstd_dict=_zstd_dict(dictionary(blb[2:6])))
    if blb[:4] == b"\x28\xb5\x2f\xfd":
        return _zstd_module().decompress(blb)
    if blb[:6] == b"\xfd7zXZ\x00":
        import lzma
        return lzma.decompress(blb)
    if blb[:4] == b"\x04\x22\x4d\x18":
        return _lz4_module().decompress(blb)
    if blb[:2] == b"BR":
        return _brotli_module().decompress(blb[2:])
    return bz2.decompress(blb)
