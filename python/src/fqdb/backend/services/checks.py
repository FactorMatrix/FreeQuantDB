"""Transport for native market audits, progress notifications and registered Python codecs."""

from fqdb.backend.spring import manage, wait_native_job
from fqdb.catalog.magnet import MagnetCatalog
from fqdb.catalog.models import Entry
from fqdb.validation.files import codec_answer, quality_contract
from fqdb.validation.quality import RULES


class Checks:
    def __init__(self, store, lock, activate_downloads):
        self.store = store
        self.activate_downloads = activate_downloads

    def check(self, dataset, frequency=None, start_date=None, end_date=None, deep=False, progress=None, **scope):
        if frequency is None:
            frequency = MagnetCatalog(self.store.root).resolve_scope(dataset)["frequency"]
        begin = wait_native_job("quality.audit_begin", {
            "root": str(self.store.root), "dataset": dataset, "frequency": frequency,
            "start_date": str(start_date) if start_date else None, "end_date": str(end_date) if end_date else None,
            "deep": deep, "plugins": list(RULES), "contract": quality_contract(dataset), **scope,
        })
        cursor = {"id": begin["cursor"]}
        request, schema = cursor, None
        try:
            if progress:
                progress(0, begin["total"], "checking local packages")
            while True:
                reply = wait_native_job("quality.audit_step", request)
                if "report" in reply:
                    return reply["report"]
                if progress:
                    progress(reply["done"], reply["total"], "checking local packages")
                request = cursor
                if "callback" in reply:
                    if schema is None:
                        schema = self.store.dataset(dataset).for_frequency(frequency)
                    entry = Entry(**reply["entry"])
                    answer = codec_answer(reply["callback"], entry, schema, self.store.root)
                    request = cursor | {"answer": answer}
        finally:
            manage("quality.audit_close", cursor)

    def repair(self, report, dry_run=True):
        result = wait_native_job("quality.repair_report", {
            "root": str(self.store.root), "report": report, "dry_run": dry_run,
        })["value"]
        if not dry_run:
            self.activate_downloads(result["task_ids"])
        return result
