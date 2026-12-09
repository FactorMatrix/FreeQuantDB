from fqdb.backend.spring import manage


def select(store, dataset, frequency, start_date=None, end_date=None, year=None, month=None):
    bounds = manage("catalog.index_bounds", {
        "frequency": frequency, "frequencies": list(store.dataset(dataset).frequencies),
        "start_date": str(start_date) if start_date else None, "end_date": str(end_date) if end_date else None,
        "year": year or None, "month": month or None,
    })
    first, last = bounds["first"], bounds["last"]
    return store.entries(dataset, frequency, first, last), first, last
