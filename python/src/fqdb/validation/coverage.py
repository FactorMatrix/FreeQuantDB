from datetime import date, timedelta

import pyarrow.parquet as pq

from fqdb.backend.spring import manage

from ..publish.paths import resolve_file
from ..schema.trading_days import minute_day_groups


def dates(start, end):
    first, last = date.fromisoformat(start), date.fromisoformat(end)
    for offset in range((last - first).days + 1):
        yield (first + timedelta(days=offset)).isoformat()


def coverage(
    schema, frequency, entries, local, start=None, end=None, root=None, deep=False, observed_days=None
):
    observations = observed_days or {}
    def facts(entry):
        return {"period": entry.period, "hash": entry.info_hash, "days": list(entry.days or observations.get(entry.info_hash, [])),
                "sparse": entry.sparse, "observed": entry.info_hash in observations}

    result = manage("quality.coverage", {
        "start": start, "end": end, "calendar": schema.calendars.get(frequency) or [],
        "published": [facts(entry) for entry in entries], "local": [facts(entry) for entry, _ in local],
    })
    local_by_hash = {e.info_hash: e for e, _ in local}
    symbols, pending = [], []
    minute_indexes = {}
    def flush():
        if pending:
            symbols.extend(manage("quality.records", {"rows": pending}))
            pending.clear()

    for d, identity in result.pop("sources").items():
        meta = schema.instruments.get(d)
        if not meta:
            pending.append({"date": d})
            if len(pending) >= 1024:
                flush()
            continue
        counts = None
        if deep and identity is not None and root:
            local_entry = local_by_hash[identity]
            path = resolve_file(root, local_entry)
            try:
                name = "instrument"
                if local_entry.sparse and frequency == "1d":
                    table = pq.read_table(
                        path, columns=[name], filters=[("trading_date", "=", date.fromisoformat(d))]
                    )
                else:
                    with pq.ParquetFile(path) as parquet:
                        if local_entry.sparse:
                            if path not in minute_indexes:
                                minute_indexes[path] = (
                                    minute_day_groups(parquet, local_entry.start, local_entry.end) or {}
                                )
                            groups = minute_indexes[path]
                        else:
                            groups = local_entry.day_groups
                        table = parquet.read_row_groups(groups[d], columns=[name])
                counts = table.to_pandas()[name].value_counts()
            except Exception:
                pass
        for symbol, spec in meta.items():
            pending.append({"date": d, "symbol": symbol, "spec": spec,
                            "actual": int(counts.get(symbol, 0)) if counts is not None else None})
            if len(pending) >= 1024:
                flush()
    flush()
    return result | {"instruments": symbols}
