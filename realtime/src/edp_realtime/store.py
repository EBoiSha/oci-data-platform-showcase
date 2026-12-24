"""Where snapshots, changes and metrics are kept: a local directory, or Object Storage (`oci://bucket@namespace/prefix`).

Object Storage writes are limited to the prefix `realtime/` (approved scope); any other prefix is refused.
"""
from __future__ import annotations

import os
from pathlib import Path
from typing import Protocol

ALLOWED_PREFIX = "realtime"


class Store(Protocol):
    def read(self, path: str) -> bytes | None: ...
    def write(self, path: str, data: bytes) -> None: ...
    def create_exclusive(self, path: str, data: bytes) -> bool: ...   # False if the object exists
    def delete(self, path: str) -> None: ...
    def list(self, prefix: str) -> list[str]: ...


class LocalStore:
    def __init__(self, root: str | Path):
        self.root = Path(root).resolve()        # resolved once: _p() and list() compare against resolved paths

    def _p(self, path: str) -> Path:
        p = (self.root / path).resolve()
        if self.root not in p.parents and p != self.root:
            raise ValueError(f"path outside the store: {path}")
        return p

    def read(self, path: str) -> bytes | None:
        p = self._p(path)
        return p.read_bytes() if p.exists() else None

    def write(self, path: str, data: bytes) -> None:
        p = self._p(path)
        p.parent.mkdir(parents=True, exist_ok=True)
        tmp = p.with_name(p.name + ".tmp")
        tmp.write_bytes(data)
        os.replace(tmp, p)                      # atomic on the same file system

    def create_exclusive(self, path: str, data: bytes) -> bool:
        p = self._p(path)
        p.parent.mkdir(parents=True, exist_ok=True)
        try:
            fd = os.open(p, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
        except FileExistsError:
            return False
        with os.fdopen(fd, "wb") as f:
            f.write(data)
        return True

    def delete(self, path: str) -> None:
        self._p(path).unlink(missing_ok=True)

    def list(self, prefix: str) -> list[str]:
        base = self._p(prefix)
        if not base.exists():
            return []
        return sorted(str(p.relative_to(self.root)).replace(os.sep, "/") for p in base.rglob("*") if p.is_file())


class OciStore:
    """Object Storage through the VM's instance principal (dynamic group). Paths are relative to the prefix."""

    def __init__(self, bucket: str, namespace: str, prefix: str, client=None):
        prefix = prefix.strip("/")
        if prefix != ALLOWED_PREFIX and not prefix.startswith(ALLOWED_PREFIX + "/"):
            raise ValueError(f"prefix {prefix!r} is outside the approved prefix {ALLOWED_PREFIX}/")
        self.bucket, self.ns, self.prefix = bucket, namespace, prefix
        if client is None:
            import oci
            signer = oci.auth.signers.InstancePrincipalsSecurityTokenSigner()
            client = oci.object_storage.ObjectStorageClient(config={"region": signer.region}, signer=signer,
                                                            retry_strategy=oci.retry.DEFAULT_RETRY_STRATEGY)
        self.c = client

    def _name(self, path: str) -> str:
        parts = [p for p in path.split("/") if p]
        if any(p in (".", "..") for p in parts):
            raise ValueError(f"path outside the store: {path}")
        return "/".join([self.prefix, *parts])

    @staticmethod
    def _status(e: Exception) -> int | None:
        return getattr(e, "status", None)

    def read(self, path: str) -> bytes | None:
        try:
            return self.c.get_object(self.ns, self.bucket, self._name(path)).data.content
        except Exception as e:
            if self._status(e) == 404:
                return None
            raise

    def write(self, path: str, data: bytes) -> None:
        self.c.put_object(self.ns, self.bucket, self._name(path), data)

    def create_exclusive(self, path: str, data: bytes) -> bool:
        try:
            self.c.put_object(self.ns, self.bucket, self._name(path), data, if_none_match="*")
            return True
        except Exception as e:
            if self._status(e) in (409, 412):
                return False
            raise

    def delete(self, path: str) -> None:
        try:
            self.c.delete_object(self.ns, self.bucket, self._name(path))
        except Exception as e:
            if self._status(e) != 404:
                raise

    def list(self, prefix: str) -> list[str]:
        base, out, start = self._name(prefix) + "/", [], None
        while True:
            r = self.c.list_objects(self.ns, self.bucket, prefix=base, start=start, fields="name").data
            out += [o.name[len(self.prefix) + 1:] for o in r.objects]
            start = r.next_start_with
            if not start:
                return sorted(out)


def open_store(url: str):
    """oci://bucket@namespace/prefix -> OciStore; anything else is a local directory."""
    if url.startswith("oci://"):
        rest = url[len("oci://"):]
        loc, _, prefix = rest.partition("/")
        bucket, _, ns = loc.partition("@")
        if not (bucket and ns and prefix):
            raise ValueError(f"expected oci://bucket@namespace/prefix, got {url}")
        return OciStore(bucket, ns, prefix)
    return LocalStore(url)
