"""Windows DPAPI wrapping so a copied storage folder cannot decrypt the vault elsewhere."""

from __future__ import annotations

import ctypes
import os
from ctypes import wintypes

PREFIX = b"dpapi:"


class _Blob(ctypes.Structure):
    _fields_ = [("size", wintypes.DWORD), ("data", ctypes.POINTER(ctypes.c_char))]


def _crypt(function_name: str, data: bytes) -> bytes:
    buf = ctypes.create_string_buffer(data, len(data))
    src = _Blob(len(data), ctypes.cast(buf, ctypes.POINTER(ctypes.c_char)))
    out = _Blob()
    function = getattr(ctypes.windll.crypt32, function_name)
    if not function(ctypes.byref(src), None, None, None, None, 0x1, ctypes.byref(out)):
        raise ctypes.WinError()
    try:
        return ctypes.string_at(out.data, out.size)
    finally:
        ctypes.windll.kernel32.LocalFree(out.data)


def protect(key: bytes) -> bytes:
    if os.name != "nt":
        return key
    return PREFIX + _crypt("CryptProtectData", key).hex().encode("ascii")


def unprotect(stored: bytes) -> bytes:
    if not stored.startswith(PREFIX):
        return stored
    return _crypt("CryptUnprotectData", bytes.fromhex(stored[len(PREFIX):].decode("ascii")))
