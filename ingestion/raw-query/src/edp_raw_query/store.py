"""Object Storage access, read-only: OCI SDK (API key from ~/.oci/config, or instance principal on an OCI VM) or a local
folder laid out as <root>/<bucket>/<object name> (tests, downloaded copies)."""
from __future__ import annotations

import io
import os
import pathlib

DEFAULT_NAMESPACE = "examplens"
DEFAULT_REGION = "eu-frankfurt-1"
SMALL_FILE = 4 * 1024 * 1024        # read whole object below this size, else ranged GETs (footer + needed chunks)


class OciStore:
    """auth: 'api_key' (OCI config file + profile), 'instance_principal' (OCI VM), or 'auto' (config file if it
    exists, else instance principal)."""

    def __init__(self, auth="auto", config_file=None, profile=None, region=None, namespace=None):
        import oci
        config_file = os.path.expanduser(config_file or os.environ.get("OCI_CONFIG_FILE", "~/.oci/config"))
        profile = profile or os.environ.get("OCI_CLI_PROFILE", "DEFAULT")
        if auth == "auto":
            auth = "api_key" if os.path.exists(config_file) else "instance_principal"
        if auth == "instance_principal":
            signer = oci.auth.signers.InstancePrincipalsSecurityTokenSigner()
            self.c = oci.object_storage.ObjectStorageClient({"region": region or DEFAULT_REGION}, signer=signer)
        elif auth == "api_key":
            cfg = oci.config.from_file(config_file, profile)
            if region:
                cfg["region"] = region
            self.c = oci.object_storage.ObjectStorageClient(cfg)
        else:
            raise ValueError(f"unknown auth {auth}")
        self.auth = auth
        self.ns = namespace or os.environ.get("RAWQ_NAMESPACE", DEFAULT_NAMESPACE)
        self.retry = oci.retry.DEFAULT_RETRY_STRATEGY

    def list(self, bucket: str, prefix: str) -> list[tuple[str, int]]:
        out, start = [], None
        while True:
            r = self.c.list_objects(self.ns, bucket, prefix=prefix, start=start, limit=1000, fields="size",
                                    retry_strategy=self.retry).data
            out += [(o.name, int(o.size or 0)) for o in r.objects]
            start = r.next_start_with
            if not start:
                return out

    def get(self, bucket: str, name: str, start: int | None = None, end: int | None = None) -> bytes:
        kw = {"range": f"bytes={start}-{end}"} if start is not None else {}
        return self.c.get_object(self.ns, bucket, name, retry_strategy=self.retry, **kw).data.content


class LocalStore:
    def __init__(self, root: str):
        self.root = pathlib.Path(root)

    def list(self, bucket, prefix):
        base = self.root / bucket
        if not base.exists():
            return []
        return sorted((p.relative_to(base).as_posix(), p.stat().st_size) for p in base.rglob("*")
                      if p.is_file() and p.relative_to(base).as_posix().startswith(prefix))

    def get(self, bucket, name, start=None, end=None):
        with open(self.root / bucket / name, "rb") as fh:
            if start is None:
                return fh.read()
            fh.seek(start)
            return fh.read(end - start + 1)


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


def make_store(spec="auto", **kw):
    """'auto' | 'api_key' | 'instance_principal' (OCI), or 'local:<folder>'. kw: config_file, profile, region,
    namespace."""
    if hasattr(spec, "list"):
        return spec
    if spec.startswith("local:"):
        return LocalStore(spec[6:])
    return OciStore(spec, **kw)
