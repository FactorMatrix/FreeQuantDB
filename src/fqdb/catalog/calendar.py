"""Daily declarations from the current public package descriptors."""


def published_days(packages, first, last):
    """Use positive records when present, preferring the most specific package."""
    days = {}
    for package in sorted(packages, key=lambda row: len(row["period"])):
        for day, count in package["daily_rows"].items():
            if first <= day <= last and (count or day not in days):
                days[day] = (package, count)
    return days
