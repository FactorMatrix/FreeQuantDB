"""Project only the stored task fields used by Spring's dashboard views."""


def task_facts(task):
    if task is None:
        return None
    body = task["body"]
    entry = body["entry"]
    return {
        **{k: task[k] for k in ("id", "status", "reason", "progress", "attempts", "updated_at", "metrics")},
        "kind": body["kind"], "origin": body.get("origin"),
        "entry": {k: entry[k] for k in (
            "file", "dataset", "frequency", "trading_date", "period_kind", "period", "start_date", "end_date",
            "size", "version",
        ) if k in entry},
    }
