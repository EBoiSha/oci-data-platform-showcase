from __future__ import annotations

from types import SimpleNamespace

import pytest

from edp_realtime import cli
from edp_realtime.store import LocalStore, OciStore, open_store


class ServiceError(Exception):
    def __init__(self, status):
        super().__init__(status)
        self.status = status


class FakeObjectStorage:
    """The four calls OciStore uses, with Object Storage's status codes and paging."""

    def __init__(self, page: int = 2):
        self.objects: dict[str, bytes] = {}
        self.page = page

    def get_object(self, ns, bucket, name):
        if name not in self.objects:
            raise ServiceError(404)
        return SimpleNamespace(data=SimpleNamespace(content=self.objects[name]))

    def put_object(self, ns, bucket, name, data, if_none_match=None):
        if if_none_match == "*" and name in self.objects:
            raise ServiceError(412)
        self.objects[name] = data

    def delete_object(self, ns, bucket, name):
        if name not in self.objects:
            raise ServiceError(404)
        del self.objects[name]

    def list_objects(self, ns, bucket, prefix, start=None, fields=None):
        names = sorted(n for n in self.objects if n.startswith(prefix) and (start is None or n >= start))
        nxt = names[self.page] if len(names) > self.page else None
        return SimpleNamespace(data=SimpleNamespace(objects=[SimpleNamespace(name=n) for n in names[:self.page]],
                                                    next_start_with=nxt))


@pytest.fixture
def oci_store():
    return OciStore("prod", "ns", "realtime", client=FakeObjectStorage())


def test_oci_store_roundtrip_and_prefix(oci_store):
    oci_store.write("SRCC/T/state/CURRENT.json", b"x")
    assert oci_store.c.objects == {"realtime/SRCC/T/state/CURRENT.json": b"x"}
    assert oci_store.read("SRCC/T/state/CURRENT.json") == b"x"
    assert oci_store.read("missing") is None
    oci_store.delete("SRCC/T/state/CURRENT.json")
    oci_store.delete("SRCC/T/state/CURRENT.json")          # deleting twice is fine


def test_oci_store_exclusive_create(oci_store):
    assert oci_store.create_exclusive("SRCC/T/LOCK.json", b"a") is True
    assert oci_store.create_exclusive("SRCC/T/LOCK.json", b"b") is False
    assert oci_store.read("SRCC/T/LOCK.json") == b"a"


def test_oci_store_list_pages(oci_store):
    for i in range(5):
        oci_store.write(f"SRCC/T/state/{i}.parquet", b"")
    oci_store.write("SRCC/T2/state/0.parquet", b"")
    assert oci_store.list("SRCC/T/state") == [f"SRCC/T/state/{i}.parquet" for i in range(5)]


def test_oci_store_refuses_other_prefixes_and_dot_paths():
    for prefix in ("raw", "", "realtimeX", "/raw/realtime"):
        with pytest.raises(ValueError, match="approved prefix"):
            OciStore("prod", "ns", prefix, client=FakeObjectStorage())
    s = OciStore("prod", "ns", "realtime/poc", client=FakeObjectStorage())
    with pytest.raises(ValueError):
        s.write("../raw/x", b"")


def test_open_store(tmp_path):
    assert isinstance(open_store(str(tmp_path)), LocalStore)
    with pytest.raises(ValueError):
        open_store("oci://prod/realtime")                     # namespace missing
    with pytest.raises(ValueError, match="approved prefix"):
        open_store("oci://prod@ns/raw")


def test_env_file(tmp_path, monkeypatch):
    f = tmp_path / ".env"
    f.write_text("# comment\nEDP_RT_DSN=host:1/svc\nEDP_RT_USER='EDPUSER'\n\nEDP_RT_PASSWORD=\"p=w\"\n", encoding="utf-8")
    for k in ("EDP_RT_DSN", "EDP_RT_USER", "EDP_RT_PASSWORD"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setenv("EDP_RT_USER", "FROM_ENV")
    cli.load_env_file(str(f))
    import os
    assert (os.environ["EDP_RT_DSN"], os.environ["EDP_RT_USER"], os.environ["EDP_RT_PASSWORD"]) == ("host:1/svc", "FROM_ENV", "p=w")


def test_probe_store_local(tmp_path, capsys):
    assert cli.main(["probe-store", "--store", str(tmp_path)]) == 0
    assert '"delete": true' in capsys.readouterr().out


def test_local_store_with_a_relative_or_symlinked_root(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    s = LocalStore("data/")
    s.write("a/x.json", b"1")
    assert s.list("a") == ["a/x.json"] and s.read("a/x.json") == b"1"
    (tmp_path / "link").symlink_to(tmp_path / "data")
    assert LocalStore(tmp_path / "link").list("a") == ["a/x.json"]
    with pytest.raises(ValueError, match="outside"):
        s.read("../other")
