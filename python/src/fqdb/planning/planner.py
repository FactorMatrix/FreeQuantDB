from fqdb.backend.spring import wait_native_job


def plan(store, dataset, frequency, start_date=None, end_date=None, year=None, month=None, *,
         granularity=None, allow_daily_fallback=False, public_periods=None):
    periods = None if public_periods is None else [p for d, f, p in public_periods if (d, f) == (dataset, frequency)]
    return wait_native_job("quality.package_plan", {
        "root": str(store.root), "dataset": dataset, "frequency": frequency,
        "start_date": str(start_date) if start_date else None, "end_date": str(end_date) if end_date else None,
        "year": year, "month": month, "granularity": granularity, "allow_daily_fallback": allow_daily_fallback,
        "public_periods": periods,
    })["result"]
