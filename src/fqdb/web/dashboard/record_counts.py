"""Catalog-declared records, with finer packages taking precedence on the same date."""

from collections import defaultdict

from ...validation.coverage import dates


class RecordCounts:
    def __init__(self, packages, first, last, today):
        self.packages = {p["period"]: p for p in packages if first <= int(p["period"][:4]) <= last}
        self.lengths = {}
        self.days = {}
        owned = {}
        for key in sorted(self.packages, key=len):
            package = self.packages[key]
            daily = package.get("daily_rows")
            if daily is None and package["period_kind"] == "day" and package.get("rows") is not None:
                daily = {package["start_date"]: package["rows"]}
            # A coarse legacy package can contribute its whole total to a period.
            # Its date span does not declare individual days, including zeroes.
            coverage = daily if daily is not None else tuple(dates(package["start_date"], package["end_date"]))
            self.lengths[key] = len(coverage)
            for day in coverage:
                if day <= today:
                    owned[day] = key
                    if daily is not None:
                        self.days[day] = (package, daily[day])
        self.buckets = defaultdict(lambda: defaultdict(list))
        for day, key in owned.items():
            compact = day.replace("-", "")
            self.buckets[compact[:4]][key].append(day)
            self.buckets[compact[:6]][key].append(day)

    def total(self, period):
        bucket = self.buckets.get(period)
        if not bucket:
            return None
        count = 0
        for key, days in bucket.items():
            package = self.packages[key]
            daily = package.get("daily_rows")
            if daily is not None:
                count += sum(daily[day] for day in days)
            elif len(days) == self.lengths[key] and package.get("rows") is not None:
                count += package["rows"]
            else:
                return None
        return count
