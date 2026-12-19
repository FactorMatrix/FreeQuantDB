from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta

import pytest



def test_concurrent_full_and_scoped_scans_match_fresh_results(data_root):
    from fqdb.catalog.magnet import MagnetCatalog
    from test_magnet_web import _description, _index

    catalog = MagnetCatalog(data_root)
    scopes = ["xx/a/base/1d", "xx/b/base/1d"]
    for scope in scopes:
        catalog.write_dataset(scope, _index(scope, ["symbol", "date"], "symbol", "date"))
        catalog.write_package(scope, "20261118", _description())
    with ThreadPoolExecutor(max_workers=2) as pool:
        whole = pool.submit(catalog.scan, readonly=True)
        scoped = pool.submit(catalog.scan, readonly=True, scope=scopes[1]).result(timeout=15)
        assert whole.result(timeout=15)["packages"][1:] == scoped["packages"]
    assert [p["scope"] for p in scoped["packages"]] == scopes[1:]
    assert scoped == catalog.scan(scope=scopes[1], readonly=True)


def test_large_missing_scope_rejects_escaping_links(data_root):
    import json

    from workbench_http import Resident
    from gateway_helpers import loopback_config
    from test_magnet_web import _description, _index

    owner = Resident(loopback_config(data_root / "SYNTHETIC-client"))
    root = owner.store.root
    scope = "xx/synthetic/base/1d"
    catalog = owner.catalog
    catalog.write_dataset(scope, _index(scope, ["symbol", "date"], "symbol", "date"))
    export = root / "catalog" / scope / "2024"
    for offset in range(128):
        day = date(2024, 1, 1) + timedelta(days=offset)
        path = export / f"{day.month:02d}" / (day.strftime("%Y%m%d") + ".parquet.json")
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(_description(first=day.isoformat())), encoding="utf-8")
    outside = data_root / "SYNTHETIC-unrelated"
    outside.mkdir()
    try:
        snapshot = catalog.scan(scope=scope, readonly=True)
        assert len(snapshot["packages"]) == 128
        assert {package["local_status"] for package in snapshot["packages"]} == {"missing"}

        visible = root / "data" / scope
        visible.mkdir(parents=True, exist_ok=True)
        assert catalog.scan(scope=scope, readonly=True) == snapshot
        try:
            (visible / "2024").symlink_to(outside, target_is_directory=True)
        except (NotImplementedError, OSError):
            pytest.skip("This platform does not permit creating symlinks.")
        escaped = catalog.scan(scope=scope, readonly=True)
        assert len(escaped["packages"]) == 128
        assert {package["local_status"] for package in escaped["packages"]} == {"invalid"}
        assert len(list(outside.iterdir())) == 0
    finally:
        owner.close()
