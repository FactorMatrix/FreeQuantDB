"""Public bridge for publication, aggregation and explicit native-torrent imports."""

from base64 import b64encode
from pathlib import Path

import pyarrow as pa

from .. import __version__
from ..backend.spring import wait_native_job
from ..catalog.models import Entry
from ..schema.base import Dataset
from .input import frames_by_day
from .archive_inputs import frames_from_inputs
from .spool import ArrowCodec


class Publisher:
    def __init__(self, store, *, verify_seed=None):
        self.store = store
        self.verify_seed = verify_seed

    def publish(self, dataset, frequency, input_path, version=1, progress=None, *,
                granularity="day", period=None, trading_dates=None, complete=False, as_of=None):
        return self._run(dataset, frequency, granularity, period, progress, complete, as_of, version, False,
                         lambda schema: frames_by_day(input_path, schema, frequency, trading_dates, period, staging=self.store.root / ".state" / "staging"))

    def aggregate(self, dataset, frequency, granularity, period, *, progress=None, complete=False, as_of=None):
        return self._run(dataset, frequency, granularity, period, progress, complete, as_of, 1, True, None)

    def _run(self, dataset, frequency, kind, period, progress, complete, as_of, version, aggregate, input_frames):
        codec = ArrowCodec(progress)

        def callback(request):
            if request["action"] == "source":
                schema = Dataset(**request["schema"]).for_frequency(frequency)
                frames = (frames_from_inputs(self.store, schema, request["inputs"]) if "inputs" in request
                          else input_frames(schema))
                codec.source(schema, frames)
                return {}
            if request["action"] == "verify":
                self.verify_seed(Entry.from_dict(request["entry"]))
                return {}
            raise ValueError("Unknown publication callback")

        return codec.call("publication.run", {
            "root": str(self.store.root), "dataset": dataset, "frequency": frequency, "kind": kind,
            "period": str(period) if period is not None else None, "as_of": str(as_of) if as_of else None,
            "aggregate": aggregate, "requested": int(version or 1), "complete": complete, "creator": f"FreeQuantDB/{__version__}",
            "verify_seed": self.verify_seed is not None, "pyarrow": pa.__version__, "cpp": pa.cpp_version,
        }, callback)["value"]


def import_native_publication(store, entry, source, metadata):
    """Import an explicit single-file release while preserving its exact swarm identity."""
    return wait_native_job("publication.import_native", {
        "root": str(store.root), "entry": entry.to_dict(), "source": str(Path(source).absolute()),
        "metadata": b64encode(metadata).decode("ascii"),
    })["value"]
