"""Scenario generator: what happened at the tills, and when each upload reaches the ledger.

Deterministic for a seed. Produces:
- sales, returns (10% at another store), voids, loyalty earns/burns over 3 business days
  at 300 stores, as uploads with arrival times: most within minutes, some hours late,
  up to 47 h late;
- 3% of all uploads are orphan returns: a return uploaded before its sale;
- 12% of all uploads are duplicates (an event re-sent later);
- 20 store outages of 1-6 h; their events arrive together when the store reconnects.
  10 of them share one window (Tuesday 11:00-15:00), used by the gift-card scenario;
- 40 gift cards, each last used at 2-5 of those offline stores, with online drains
  during the outage. The offline redemptions themselves are created by the runner,
  because their size depends on the leases the ledger grants.
"""
import random
from dataclasses import dataclass, field
from datetime import datetime, timedelta

from .common import IST

START = datetime(2026, 3, 2, 6, 0, tzinfo=IST)            # Monday 06:00 IST: first tick
ACTIVITY = timedelta(hours=65)                              # tills busy until Wednesday 23:00
MAX_LATE = timedelta(hours=47)                              # under the 48 h parking expiry
GC_WINDOW = (datetime(2026, 3, 3, 11, 0, tzinfo=IST), datetime(2026, 3, 3, 15, 0, tzinfo=IST))
SETUP_AT = datetime(2026, 3, 2, 3, 0, tzinfo=IST)           # cards issued before the first tick


@dataclass
class Upload:
    payload: dict
    arrival: datetime


@dataclass
class Card:
    card_id: str
    balance: int
    stores: list[str]                 # in order of use: issued at the first, then used at the rest
    drains: list[tuple[datetime, int]] = field(default_factory=list)   # online redemptions during the outage


@dataclass
class Scenario:
    run: str
    seed: int
    stores: list[str]
    web_store: str
    uploads: list[Upload]
    outages: dict[str, tuple[datetime, datetime]]
    cards: list[Card]


def generate(run: str, seed: int = 1, total: int = 100_000, n_stores: int = 300) -> Scenario:
    rng = random.Random(seed)
    stores = [f"h{run}-s{i:03d}" for i in range(n_stores)]
    outage_stores = rng.sample(stores, 20)
    outages = {s: GC_WINDOW for s in outage_stores[:10]}
    for s in outage_stores[10:]:
        begin = START + timedelta(minutes=rng.randint(0, int(ACTIVITY.total_seconds() // 60) - 360))
        outages[s] = (begin, begin + timedelta(minutes=rng.randint(60, 360)))

    ids = iter(range(10**9))

    def event(kind: str, store: str, at: datetime, **fields) -> dict:
        return {"event_id": f"h{run}-{kind[0]}{next(ids)}", "type": kind, "store_id": store,
                "terminal_id": f"t{rng.randint(1, 8)}", "occurred_at": at.isoformat(), **fields}

    def arrival(store: str, at: datetime) -> datetime:
        r = rng.random()
        late = (timedelta(minutes=rng.uniform(0, 40)) if r < 0.75 else
                timedelta(minutes=rng.uniform(40, 360)) if r < 0.95 else
                timedelta(minutes=rng.uniform(360, MAX_LATE.total_seconds() / 60)))
        when = at + late
        begin, end = outages.get(store, (None, None))
        if begin and begin <= at < end:                     # buffered until the store reconnects
            when = max(when, end + timedelta(minutes=rng.uniform(0, 10)))
        return min(when, at + MAX_LATE)

    n_duplicates = round(total * 0.12)                       # 12% of all uploads are re-sends
    unique_target = total - n_duplicates
    n_orphans = round(total * 0.03)
    uploads: list[Upload] = []
    sales: list[Upload] = []
    returns: list[tuple[Upload, Upload]] = []                # (return, its sale)

    while len(uploads) < unique_target:
        r = rng.random()
        store = rng.choice(stores)
        at = START + timedelta(seconds=rng.uniform(0, ACTIVITY.total_seconds()))
        if r < 0.04:                                         # loyalty
            kind = "loyalty_earn" if rng.random() < 0.7 else "loyalty_burn"
            e = event(kind, store, at, account_id=f"h{run}-a{rng.randint(0, 999)}", points=rng.randint(10, 500))
            uploads.append(Upload(e, arrival(store, at)))
            continue
        sale = Upload(event("sale", store, at, amount=rng.randint(100, 20_000)), arrival(store, at))
        uploads.append(sale)
        sales.append(sale)
        follow = rng.random()
        if follow < 0.095:                                   # a later return, sometimes at another store
            r_store = store if rng.random() < 0.9 else rng.choice(stores)
            r_at = at + timedelta(minutes=rng.uniform(10, 360))
            ret = Upload(event("return", r_store, r_at, ref_sale=sale.payload["event_id"],
                               amount=rng.randint(1, sale.payload["amount"])), arrival(r_store, r_at))
            uploads.append(ret)
            returns.append((ret, sale))
        elif follow < 0.14:                                  # voided right after the sale
            v_at = at + timedelta(minutes=rng.uniform(1, 30))
            uploads.append(Upload(event("void", store, v_at, ref_sale=sale.payload["event_id"]),
                                  arrival(store, v_at)))

    # Orphan returns: the sale's upload is held back until after its return's.
    rng.shuffle(returns)
    made = 0
    for ret, sale in returns:
        if made == n_orphans:
            break
        sale_at = datetime.fromisoformat(sale.payload["occurred_at"])
        later = ret.arrival + timedelta(minutes=rng.uniform(30, 600))
        if later <= sale_at + MAX_LATE:
            sale.arrival = max(sale.arrival, later)
            made += 1

    # Duplicates: some uploads are sent again later (a terminal that never saw the ack).
    # The unique loop may overshoot by one (a sale and its return are added together),
    # so take the duplicates as whatever makes the total exact: 12% to within one upload.
    for original in rng.choices(uploads, k=total - len(uploads)):
        uploads.append(Upload(dict(original.payload), original.arrival + timedelta(minutes=rng.uniform(0, 720))))

    cards = []
    gc_stores = outage_stores[:10]
    for i in range(40):
        used_at = rng.sample(gc_stores, rng.randint(2, 5))
        card = Card(f"h{run}-c{i:02d}", rng.randint(500, 5000), used_at)
        for _ in range(3):
            card.drains.append((GC_WINDOW[0] + timedelta(hours=rng.randint(1, 3)), rng.randint(100, 2000)))
        cards.append(card)

    return Scenario(run, seed, stores, f"h{run}-web", uploads, outages, cards)
