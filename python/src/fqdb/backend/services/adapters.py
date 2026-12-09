"""Configure a source adapter and publish validated results into the data root."""

import time

import pyarrow as pa
import pyarrow.parquet as pq

from fqdb.adapters import FetchRequest, adapter, describe_adapters
from fqdb.backend.spring import manage
from fqdb.layout import runtime_path
from fqdb.util import day


class UpstreamSources:
    def __init__(self, owner):
        self.owner, self.store, self.config = owner, owner.store, owner.config

    def source_list(self):
        rows = []
        for item in self.config.read().get("source_adapters", []):
            try:
                info = adapter(item["adapter"], item.get("settings", {})).availability()
            except Exception as exc:
                info = {"status": "unavailable", "reason": str(exc)}
            rows.append(item | {"availability": info})
        return {"available": describe_adapters(), "sources": rows}

    def fetch(self, args, progress=None):
        source = manage("source.lookup", {"current": self.config.read().get("source_adapters", []), "id": args["source"]})
        schema = self.store.dataset(args["dataset"])
        provider = adapter(source["adapter"], source.get("settings", {}))
        plan = manage("source.request", {
            "dataset": args["dataset"], "frequency": args["frequency"], "frequencies": list(schema.frequencies),
            "start_date": args["start_date"], "end_date": args["end_date"], "symbols": list(args.get("symbols", [])),
            "version": int(args.get("version", 1)), "dry_run": bool(args.get("dry_run", True)),
            "real": provider.real_network, "authorized": args.get("authorize_real"),
            "calendar": list(schema.calendars.get(args["frequency"], [])),
        })
        values = plan["request"]
        request = FetchRequest(**(values | {"symbols": tuple(values["symbols"])}))
        if plan["dry_run"]:
            return {
                "dry_run": True,
                "source": source["id"],
                "request": request.to_dict(),
                "availability": provider.availability(),
                "network_performed": False,
                "external_publication": False,
            }
        data = provider.fetch(request, schema.for_frequency(request.frequency))
        if progress:
            progress(1, 3, "upstream records fetched; checking explicit source dates")
        verification = {
            "expected": plan["expected"], "start_date": request.start_date, "end_date": request.end_date,
            "symbols": request.symbols, "empty": data.empty,
        }
        if data.empty:
            return {
                "published": [],
                "source_unavailable": manage("source.verify", verification),
                "source": source["id"],
                "external_publication": False,
            }
        supplied_dates = data.attrs.get("trading_dates") if request.frequency == "1m" else None
        date_mode = manage("source.rows", {
            "frequency": request.frequency, "external_count": len(supplied_dates) if supplied_dates is not None else None,
            "has_trading_date": "trading_date" in data, "rows": len(data),
        })
        source_days = [day(d) for d in supplied_dates] if date_mode == "external" else data.trading_date.astype(str).tolist()
        unavailable = manage("source.verify", verification | {
            "actual_dates": sorted(set(source_days)),
            "actual_symbols": data["instrument"].drop_duplicates().tolist() if request.symbols else [],
        })
        directory = runtime_path(self.store.root, "staging")
        path = directory / ("upstream-" + str(time.time_ns()) + ".parquet")
        from fqdb.schema.market import arrow_schema

        table = pa.Table.from_pandas(
            data,
            schema=arrow_schema(schema, request.frequency),
            preserve_index=False,
        )
        try:
            pq.write_table(table, path, compression="zstd")
            with self.owner.storage_lock:
                result = self.owner.publisher.publish(
                    request.dataset,
                    request.frequency,
                    path,
                    plan["version"],
                    progress=progress,
                    **({"trading_dates": source_days} if request.frequency == "1m" else {}),
                )
        finally:
            path.unlink(missing_ok=True)
        if progress:
            progress(3, 3, "immutable daily versions validated and registered locally")
        return {
            "published": result["entries"],
            "source_unavailable": unavailable,
            "synthetic": schema.synthetic,
            "source": source["id"],
            "external_publication": False,
        }

    def configure(self, args):
        settings = args.get("settings", {})
        identity = manage("source.configure_fields", {"id": str(args["id"]), "settings_keys": list(settings)})
        provider = adapter(args["adapter"], settings)
        item = {"id": identity, "adapter": args["adapter"], "settings": settings}
        rows = manage("source.configure", {
            "current": self.config.read().get("source_adapters", []), "item": item,
            "real": provider.real_network, "allow_real": bool(settings.get("allow_real_fetch")),
            "authorized": args.get("authorize_real"),
        })
        self.config.update(source_adapters=rows)
        return {"source": item, "availability": provider.availability()}

    def fetch_action(self, args):
        if manage("source.action", {"background": bool(args.get("background")), "dry_run": bool(args.get("dry_run", True))}):
            return self.owner.jobs.submit("source_fetch", args | {"background": False})
        return self.fetch(args)
