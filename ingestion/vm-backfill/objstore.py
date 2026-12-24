"""Object Storage access for the VM backfill tools: OCI SDK (instance principal on the dbt VM, API key elsewhere) or a
local folder (tests). Only the calls the tools need; every call retries with the SDK default strategy."""
from __future__ import annotations

import io
import os
import pathlib
import shutil

import pyarrow.parquet as pq

NAMESPACE = "examplens"
SMALL_FILE = 4 * 1024 * 1024        # read whole object below this size, else ranged GETs (footer + needed chunks)


class OciStore:
    def __init__(self, auth: str = "instance_principal", region: str = "eu-frankfurt-1"):
        import oci  # imported here so the local tests need no OCI SDK
        self._oci = oci
        if auth == "instance_principal":
            signer = oci.auth.signers.InstancePrincipalsSecurityTokenSigner()
            self.c = oci.object_storage.ObjectStorageClient({"region": region}, signer=signer)
        else:
            self.c = oci.object_storage.ObjectStorageClient(oci.config.from_file())
        self.retry = oci.retry.DEFAULT_RETRY_STRATEGY

    def list(self, bucket: str, prefix: str) -> list[tuple[str, int]]:
        out, start = [], None
        while True:
            r = self.c.list_objects(NAMESPACE, bucket, prefix=prefix, start=start, limit=1000, fields="size",
                                    retry_strategy=self.retry).data
            out += [(o.name, int(o.size or 0)) for o in r.objects]
            start = r.next_start_with
            if not start:
                return out

    def get(self, bucket: str, name: str, start: int | None = None, end: int | None = None) -> bytes:
        kw = {"range": f"bytes={start}-{end}"} if start is not None else {}
        return self.c.get_object(NAMESPACE, bucket, name, retry_strategy=self.retry, **kw).data.content

    def put_file(self, bucket: str, name: str, path: str) -> None:
        um = self._oci.object_storage.UploadManager(self.c, allow_parallel_uploads=True)
        um.upload_file(NAMESPACE, bucket, name, path)

    def put_bytes(self, bucket: str, name: str, data: bytes) -> None:
        self.c.put_object(NAMESPACE, bucket, name, data, retry_strategy=self.retry)

    def put_new(self, bucket: str, name: str, path: str) -> None:
        """Create-only upload (if-none-match: *): fails instead of overwriting. Needs OBJECT_CREATE only.
        One PUT (up to 50 GiB): the object becomes visible only once the upload is complete."""
        with open(path, "rb") as f:
            self.c.put_object(NAMESPACE, bucket, name, f, if_none_match="*", retry_strategy=self.retry)

    def rename(self, bucket: str, src: str, dst: str) -> None:
        d = self._oci.object_storage.models.RenameObjectDetails(source_name=src, new_name=dst)
        self.c.rename_object(NAMESPACE, bucket, d, retry_strategy=self.retry)

    def delete(self, bucket: str, name: str) -> None:
        self.c.delete_object(NAMESPACE, bucket, name, retry_strategy=self.retry)


class LocalStore:
    """Folder <root>/<bucket>/<name>; same interface, for tests."""

    def __init__(self, root: str):
        self.root = pathlib.Path(root)

    def _p(self, bucket, name):
        return self.root / bucket / name

    def list(self, bucket, prefix):
        base = self.root / bucket
        if not base.exists():
            return []
        out = []
        for p in base.rglob("*"):
            if p.is_file():
                n = p.relative_to(base).as_posix()
                if n.startswith(prefix):
                    out.append((n, p.stat().st_size))
        return sorted(out)

    def get(self, bucket, name, start=None, end=None):
        with open(self._p(bucket, name), "rb") as f:
            if start is None:
                return f.read()
            f.seek(start)
            return f.read(end - start + 1)

    def put_file(self, bucket, name, path):
        self._p(bucket, name).parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(path, self._p(bucket, name))

    def put_bytes(self, bucket, name, data):
        self._p(bucket, name).parent.mkdir(parents=True, exist_ok=True)
        self._p(bucket, name).write_bytes(data)

    def put_new(self, bucket, name, path):
        if self._p(bucket, name).exists():
            raise FileExistsError(name)
        self.put_file(bucket, name, path)

    def rename(self, bucket, src, dst):
        self._p(bucket, dst).parent.mkdir(parents=True, exist_ok=True)
        os.replace(self._p(bucket, src), self._p(bucket, dst))

    def delete(self, bucket, name):
        self._p(bucket, name).unlink()


class RangeFile(io.RawIOBase):
    """Seekable read-only file over ranged GETs."""

    def __init__(self, store, bucket, name, size):
        self.store, self.bucket, self.name, self.size, self.pos = store, bucket, name, size, 0

    def readable(self): return True
    def seekable(self): return True
    def tell(self): return self.pos

    def seek(self, off, whence=0):
        self.pos = off if whence == 0 else self.pos + off if whence == 1 else self.size + off
        return self.pos

    def readinto(self, b):
        if self.pos >= self.size or not len(b):
            return 0
        end = min(self.pos + len(b), self.size) - 1
        data = self.store.get(self.bucket, self.name, self.pos, end)
        b[:len(data)] = data
        self.pos += len(data)
        return len(data)


def open_parquet(store, bucket, name, size, **kw) -> pq.ParquetFile:
    if size <= SMALL_FILE:
        return pq.ParquetFile(io.BytesIO(store.get(bucket, name)), **kw)
    return pq.ParquetFile(io.BufferedReader(RangeFile(store, bucket, name, size), buffer_size=8 << 20), **kw)


def make_store(spec: str):
    """'oci' (instance principal), 'oci-key' (~/.oci/config) or 'local:<folder>'."""
    if spec == "oci":
        return OciStore("instance_principal")
    if spec == "oci-key":
        return OciStore("api_key")
    if spec.startswith("local:"):
        return LocalStore(spec[6:])
    raise SystemExit(f"unknown store {spec}")
