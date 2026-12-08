"""Step 6: gift cards. Online redemption is exact; offline overspend is at most H per card."""
import itertools
import random
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import datetime, timedelta, timezone

import pytest

from conftest import BASE_URL, http, post_batch, run_together, sale, set_clock, uid, void
from ledger import giftcards, rebuild
from ledger.config import settings

H = 2500


def issue(card: str, amount: int, store: str = "store-hq"):
    return http.post(f"{BASE_URL}/giftcards", json={"card_id": card, "store_id": store, "amount": amount})


def redeem(card: str, amount: int, store: str = "store-web"):
    return http.post(f"{BASE_URL}/giftcards/{card}/redeem", json={"store_id": store, "amount": amount})


def lease(card: str, store: str):
    return http.post(f"{BASE_URL}/giftcards/{card}/leases", json={"store_id": store})


def card(card_id: str) -> dict:
    return http.get(f"{BASE_URL}/giftcards/{card_id}").json()


def gc_redeem(event_id: str, store: str, card_id: str, amount: int, ref_sale: str | None = None) -> dict:
    e = {"event_id": event_id, "type": "giftcard_redeem", "store_id": store, "terminal_id": "t1",
         "occurred_at": "2026-01-05T18:00:00+05:30", "amount": amount, "card_id": card_id}
    return {**e, "ref_sale": ref_sale} if ref_sale else e


class Clock:
    """Moves the shared test clock forward one minute at a time, so 'most recent store' is well defined."""
    def __init__(self):
        self.t = datetime(2026, 1, 5, 9, 0, tzinfo=timezone.utc)

    def tick(self):
        self.t += timedelta(minutes=1)
        set_clock(self.t.isoformat())


# ---------- issue and online redemption ----------

def test_issue_is_idempotent_and_a_different_reissue_is_rejected():
    c = uid("card")
    assert issue(c, 3000).status_code == 201
    assert issue(c, 3000).status_code == 201
    assert card(c)["balance"] == 3000
    assert issue(c, 9999).status_code == 409
    assert card(c)["balance"] == 3000


def test_two_online_redemptions_of_20_on_a_30_card_exactly_one_succeeds():
    for _ in range(10):
        c = uid("card")
        issue(c, 3000)
        codes = sorted(r.status_code for r in run_together([lambda: redeem(c, 2000)] * 2))
        assert codes == [200, 409]
        assert card(c)["balance"] == 1000


def test_forty_concurrent_online_redemptions_never_overspend():
    c = uid("card")
    issue(c, 1000)
    codes = [r.status_code for r in run_together([lambda: redeem(c, 100)] * 40)]
    assert codes.count(200) == 10 and codes.count(409) == 30
    assert card(c)["balance"] == 0 and card(c)["overspend"] == 0


def test_online_redemption_is_an_event_and_tender_not_sales(conn):
    c, store = uid("card"), uid("store")
    issue(c, 3000)
    r = redeem(c, 1200, store).json()
    assert conn.execute("SELECT type, source, amount FROM events WHERE event_id = %s",
                        (r["event_id"],)).fetchone() == ("giftcard_redeem", "online", 1200)
    assert conn.execute("SELECT sales, net_sales, giftcard_tender FROM totals WHERE store_id = %s",
                        (store,)).fetchone() == (0, 0, 1200)


def test_unknown_card_is_404():
    assert redeem(uid("card"), 100).status_code == 404


# ---------- offline redemption and overspend flag ----------

def test_offline_spend_at_two_stores_is_applied_once_and_the_overspend_reported():
    """Worked example: balance $30; stores X and Y each accepted $25 offline. On
    reconnect both apply (each upload sent twice); the card shows a $20 overspend."""
    c = uid("card")
    issue(c, 3000)
    x, y = [gc_redeem(uid("g"), uid("storeX"), c, 2500)], [gc_redeem(uid("g"), uid("storeY"), c, 2500)]
    for batch in (x, y, x, y):
        assert post_batch(batch).status_code == 200
    view = card(c)
    assert (view["balance"], view["overspend"]) == (-2000, 2000)
    flagged = {f["card_id"]: f["overspend"] for f in http.get(f"{BASE_URL}/giftcards/overspent").json()["cards"]}
    assert flagged[c] == 2000


def test_terminals_cannot_issue_cards():
    e = {"event_id": uid("i"), "type": "giftcard_issue", "store_id": "s", "card_id": uid("card"),
         "occurred_at": "2026-01-05T12:00:00+05:30", "amount": 100}
    assert post_batch([e]).status_code == 422


# ---------- leases ----------

def test_leases_go_only_to_the_last_three_stores_and_overcommit_stays_within_h():
    c, clock = uid("card"), Clock()
    stores = [uid("store") for _ in range(4)]
    clock.tick()
    issue(c, 3000, stores[0])
    for s in stores[1:]:
        clock.tick()
        redeem(c, 1, s)

    assert lease(c, stores[0]).json() == {"error": "not_eligible"}      # used longest ago
    granted = [lease(c, s).json() for s in stores[1:]]
    assert [g["overcommit"] for g in granted] == [H // 3] * 3
    assert sum(g["overcommit"] for g in granted) <= H
    assert lease(c, stores[1]).json()["lease_id"] == granted[0]["lease_id"]   # one active lease per holder

    settled = http.post(f"{BASE_URL}/leases/{granted[0]['lease_id']}/settle").json()
    assert settled["status"] == "settled"
    assert len(card(c)["leases"]) == 2


def test_terminal_holders_share_one_overcommit_budget(app_pool, monkeypatch):
    """With GC_LEASE_HOLDER=terminal one store can hold several leases; the budget H
    is still never exceeded (the last lease gets only what is left)."""
    monkeypatch.setattr(giftcards, "settings", replace(settings, gc_lease_holder="terminal"))
    c, store = uid("card"), uid("store")
    issue(c, 3000, store)
    granted = [giftcards.grant_lease(c, store, f"t{i}") for i in range(5)]
    assert [g["overcommit"] for g in granted] == [833, 833, 833, 1, 0]
    assert sum(g["overcommit"] for g in granted) == H


def test_escrow_is_reserved_from_online_spend_and_released_on_settle(app_pool, monkeypatch):
    monkeypatch.setattr(giftcards, "ESCROW", 1000)
    c, store = uid("card"), uid("store")
    issue(c, 3000, store)
    granted = giftcards.grant_lease(c, store, None)
    assert (granted["escrow"], granted["allowance"]) == (1000, 1000 + H // 3)
    assert card(c)["available"] == 2000
    assert redeem(c, 2001).status_code == 409                        # escrow is not spendable online
    assert redeem(c, 2000).status_code == 200
    giftcards.settle_lease(granted["lease_id"])
    giftcards.settle_lease(granted["lease_id"])                      # settling twice releases once
    assert (card(c)["escrow"], card(c)["available"]) == (0, 1000)


def test_randomized_online_and_offline_spending_never_overspends_more_than_h():
    """40 cards. Each was last used at 2-5 stores, which ask for leases (at most 3 get one).
    Leased stores spend offline up to their allowance while online redemptions drain
    the same cards; then the stores reconnect (uploading twice) and settle. For every
    card, overspend <= H, and every card below zero is on the overspent list."""
    rng, clock = random.Random(42), Clock()
    cards = {uid("card"): rng.randint(500, 5000) for _ in range(40)}
    offline: dict[str, list[dict]] = defaultdict(list)       # store -> its buffered redemptions
    leases = []
    for c, balance in cards.items():
        stores = [uid("store") for _ in range(rng.randint(2, 5))]
        clock.tick()
        issue(c, balance, stores[0])
        for s in stores[1:]:
            clock.tick()
            assert redeem(c, 1, s).status_code == 200
        cards[c] = balance - (len(stores) - 1)
        for s in stores:
            r = lease(c, s)
            if r.status_code == 201:
                g = r.json()
                leases.append(g["lease_id"])
                left = g["allowance"]                       # the terminal's offline rule
                while left > 0:
                    amount = min(left, rng.randint(1, 900))
                    offline[s].append(gc_redeem(uid("g"), s, c, amount))
                    left -= amount

    online_calls = [lambda c=c, a=rng.randint(50, 1500): redeem(c, a) for c in cards for _ in range(8)]
    uploads = [lambda evs=evs: post_batch(evs).status_code for evs in offline.values()] * 2
    with ThreadPoolExecutor(16) as pool:
        results = list(pool.map(lambda f: f(), online_calls + uploads))
    assert all(code == 200 for code in results[len(online_calls):])
    for lease_id in leases:
        assert http.post(f"{BASE_URL}/leases/{lease_id}/settle").status_code == 200

    flagged = {f["card_id"] for f in http.get(f"{BASE_URL}/giftcards/overspent").json()["cards"]}
    overspent = 0
    for c in cards:
        view = card(c)
        assert 0 <= view["overspend"] <= H, (c, view)
        assert view["escrow"] == 0
        if view["balance"] < 0:
            overspent += 1
            assert c in flagged and view["overspend"] == -view["balance"]
    assert overspent > 0                                     # the test really pushed cards past zero


# ---------- void restores the card ----------

def test_voided_gift_card_sale_restores_the_card_once_in_every_order(conn):
    """Sale paid by gift card, a void, and a second void: all 24 arrival orders, each
    event uploaded twice. The card always ends at its starting balance."""
    outcomes = set()
    for order in itertools.permutations(range(4)):
        c, store, s = uid("card"), uid("store"), uid("s")
        issue(c, 5000)
        events = [sale(s, store, 1500), gc_redeem(uid("g"), store, c, 1500, ref_sale=s),
                  void(uid("v"), store, s), void(uid("v"), store, s)]
        for i in order:
            assert post_batch([events[i]]).status_code == 200
            assert post_batch([events[i]]).status_code == 200
        restores = conn.execute(
            "SELECT count(*) FROM card_entries WHERE card_id = %s AND entry_id LIKE '%%:restore'", (c,)
        ).fetchone()[0]
        net, tender = conn.execute(
            "SELECT net_sales, giftcard_tender FROM totals WHERE store_id = %s", (store,)
        ).fetchone()
        outcomes.add((card(c)["balance"], restores, net, tender))
    assert outcomes == {(5000, 1, 0, 1500)}


def test_split_tender_void_restores_both_cards():
    c1, c2, store, s = uid("card"), uid("card"), uid("store"), uid("s")
    issue(c1, 1000)
    issue(c2, 1000)
    post_batch([gc_redeem(uid("g"), store, c1, 600, s), gc_redeem(uid("g"), store, c2, 400, s)])
    post_batch([void(uid("v"), store, s)])                  # parked: sale not here yet
    assert (card(c1)["balance"], card(c2)["balance"]) == (400, 600)
    post_batch([sale(s, store, 1000)])                      # releases the void, which restores both
    assert (card(c1)["balance"], card(c2)["balance"]) == (1000, 1000)


# ---------- rebuild covers the card read models ----------

def test_card_read_models_rebuild_exactly(app_pool):
    c, store, s = uid("card"), uid("store"), uid("s")
    issue(c, 4000)
    redeem(c, 500)
    post_batch([sale(s, store, 700), gc_redeem(uid("g"), store, c, 700, s), void(uid("v"), store, s)])
    before = card(c)
    assert rebuild.check()["ok"]
    rebuild.drop_and_rebuild()
    assert card(c) == before
    assert rebuild.check()["ok"]
