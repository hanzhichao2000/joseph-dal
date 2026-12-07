from datetime import UTC, date, datetime, timedelta

from joseph_dal.universe import RolloverState, Rule, UniverseDeclaration


def history(days=240):
    start = date(2020, 1, 1)
    calendar = tuple(start + timedelta(days=i) for i in range(days))
    rows = []
    for i, day in enumerate(calendar):
        clock = datetime.combine(day, datetime.min.time(), tzinfo=UTC) + timedelta(hours=12)
        for product in ("A", "B"):
            for contract in range(6):
                rows.append(
                    {
                        "symbol": f"{product}{contract}",
                        "product": product,
                        "day": day,
                        "observed_at": clock - timedelta(hours=1),
                        "known_at": clock,
                        "listing_date": date(2019, 1, 1),
                        "maturity_date": date(2022, 1, 1) + timedelta(days=contract),
                        "open_interest": 100 + contract + i,
                        "volume": 10,
                        "settle": 20,
                        "availability": {"settle": clock + timedelta(days=2)} if i == 10 else {},
                    }
                )
    state = tuple(RolloverState(product, f"{product}0", ()) for product in ("A", "B"))
    declaration = UniverseDeclaration(
        products=["A", "B"], rule=Rule("r", "1", None, None, None, "open_interest", None)
    )
    return rows, calendar, state, declaration


def boundaries():
    rows, calendar, state, declaration = history(4)
    first = rows[0]
    clock = first["known_at"]
    first["availability"] = {"settle": clock + timedelta(days=1)}
    conflict = dict(first, open_interest=999)
    revision = dict(first, open_interest=500, known_at=clock + timedelta(hours=2))
    night = dict(
        first,
        day=calendar[1],
        observed_at=clock + timedelta(hours=10),
        known_at=clock + timedelta(hours=10),
        availability={},
    )
    rows.extend((conflict, revision, night))
    cutoffs = sorted(
        {row["known_at"] for row in rows} | {clock + timedelta(days=1), clock + timedelta(days=4)}
    )
    return rows, calendar, state, declaration, cutoffs
