"""Daily declarations from the current public package descriptors."""


def published_days(packages, first, last):
    """Use the most specific package that declares each day."""
    return {
        day: (package, count)
        for package in sorted(packages, key=lambda row: len(row["period"]))
        for day, count in package["daily_rows"].items()
        if first <= day <= last
    }
