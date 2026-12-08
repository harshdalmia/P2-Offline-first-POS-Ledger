"""Step 7: loyalty balances converge in any order; negative balances are flagged from the final balance."""
import itertools
import random
from concurrent.futures import ThreadPoolExecutor

import psycopg
import pytest

from conftest import BASE_URL, http, post_batch, run_together, uid
from ledger import rebuild


def earn(account: str, points: int, store: str = "store-x") -> dict:
    return {"event_id": uid("le"), "type": "loyalty_earn", "store_id": store, "terminal_id": "t1",
            "occurred_at": "2026-01-05T12:00:00+05:30", "account_id": account, "points": points}


def burn(account: str, points: int, store: str = "store-x") -> dict:
    return {**earn(account, points, store), "event_id": uid("lb"), "type": "loyalty_burn"}


def burn_online(account: str, points: int):
    return http.post(f"{BASE_URL}/loyalty/{account}/burn", json={"store_id": "store-web", "points": points})


def account(account_id: str) -> dict:
    return http.get(f"{BASE_URL}/loyalty/{account_id}").json()


def policy_log(account_id: str) -> list[dict]:
    return http.get(f"{BASE_URL}/loyalty/{account_id}/policy-log").json()["log"]


def in_debt() -> dict[str, int]:
    return {a["account_id"]: a["debt"] for a in http.get(f"{BASE_URL}/loyalty/negative").json()["accounts"]}


def test_two_offline_burns_converge_to_minus_100_in_every_order():
    """Worked example: 500 points; offline, store X burns 300 and store Y burns 300.
    Every upload order (each upload sent twice) ends at -100, flagged as a debt of 100,
    never as the intermediate -600 an order like burn, burn, earn passes through."""
    finals = set()
    for order in itertools.permutations(range(3)):
        acct = uid("acct")
        events = [earn(acct, 500), burn(acct, 300, "store-X"), burn(acct, 300, "store-Y")]
        for i in order:
            assert post_batch([events[i]]).status_code == 200
            assert post_batch([events[i]]).status_code == 200
        view = account(acct)
        log = policy_log(acct)
        finals.add((view["balance"], view["debt"], in_debt().get(acct),
                    log[0]["action"], log[-1]["balance_after"]))
    # The flag is the same in every order; the log is the history of how it got there,
    # and always starts with the debt being opened and ends at the final balance.
    assert finals == {(-100, 100, 100, "debt_opened", -100)}


def test_twenty_concurrent_online_burns_of_300_on_500_points_exactly_one_succeeds():
    acct = uid("acct")
    post_batch([earn(acct, 500)])
    codes = [r.status_code for r in run_together([lambda: burn_online(acct, 300)] * 20)]
    assert codes.count(200) == 1 and codes.count(409) == 19
    assert account(acct)["balance"] == 200


def test_online_burns_are_blocked_while_in_debt_and_earns_pay_the_debt_first():
    acct = uid("acct")
    post_batch([earn(acct, 500), burn(acct, 300), burn(acct, 300)])
    assert account(acct)["debt"] == 100
    assert burn_online(acct, 50).status_code == 409
    post_batch([earn(acct, 300)])
    assert (account(acct)["balance"], account(acct)["debt"]) == (200, 0)
    assert acct not in in_debt()
    assert burn_online(acct, 150).status_code == 200
    assert account(acct)["balance"] == 50


def test_randomized_mixed_run_balances_equal_the_sum_of_entries(conn):
    """30 accounts (each opened with an earn), then offline earns and burns from 6 stores uploaded in shuffled batches
    (each batch twice), with online burns racing them. Each final balance equals the
    independently computed sum: every offline event once, plus the online burns that
    succeeded."""
    rng = random.Random(7)
    accounts = [uid("acct") for _ in range(30)]
    opening = [earn(a, 300) for a in accounts]            # accounts exist before online burns race
    assert post_batch(opening).status_code == 200
    offline = [earn(a, rng.randint(1, 400), f"store-{rng.randint(1, 6)}") if rng.random() < 0.6
               else burn(a, rng.randint(1, 300), f"store-{rng.randint(1, 6)}")
               for a in accounts for _ in range(12)]
    rng.shuffle(offline)
    batches = [offline[i:i + 25] for i in range(0, len(offline), 25)]
    calls = [lambda b=b: post_batch(b) for b in batches] * 2
    calls += [lambda a=a, p=rng.randint(1, 200): burn_online(a, p) for a in accounts for _ in range(4)]
    rng.shuffle(calls)
    with ThreadPoolExecutor(12) as pool:
        responses = list(pool.map(lambda f: f(), calls))

    online_ok = [r.json() for r in responses if r.request.url.path.endswith("/burn") and r.status_code == 200]
    assert all(r.status_code in (200, 409) for r in responses), [r.text for r in responses if r.status_code not in (200, 409)]
    expected = {a: 0 for a in accounts}
    for e in opening + offline:
        expected[e["account_id"]] += e["points"] if e["type"] == "loyalty_earn" else -e["points"]
    for r in online_ok:
        burned = conn.execute("SELECT account_id, points FROM events WHERE event_id = %s", (r["event_id"],)).fetchone()
        expected[burned[0]] -= burned[1]
    assert any(v < 0 for v in expected.values())          # the run really drove some accounts into debt
    debts = in_debt()
    for a in accounts:
        view = account(a)
        assert view["balance"] == expected[a]
        assert view["debt"] == max(0, -expected[a]) and (a in debts) == (expected[a] < 0)
        entries = conn.execute("SELECT sum(points) FROM loyalty_entries WHERE account_id = %s", (a,)).fetchone()[0]
        assert entries == expected[a]
        debt_rows = [r for r in policy_log(a) if r["action"] != "online_burn_refused"]
        last_debt = max(0, -debt_rows[-1]["balance_after"]) if debt_rows else 0
        assert last_debt == view["debt"]                   # every change in debt was logged


def test_loyalty_read_models_rebuild_exactly(app_pool):
    acct = uid("acct")
    post_batch([earn(acct, 500), burn(acct, 700)])
    burn_online(acct, 1)                                   # declined: in debt
    assert rebuild.check()["ok"]
    rebuild.drop_and_rebuild()
    assert account(acct) == {"account_id": acct, "balance": -200, "debt": 200}
    assert rebuild.check()["ok"]


@pytest.mark.parametrize("change", [
    {"points": 12.5},                 # points are integers
    {"points": 0},
    {"amount": 100},                  # loyalty events carry no money
    {"account_id": None},
])
def test_invalid_loyalty_event_is_rejected(change):
    e = {k: v for k, v in {**earn(uid("acct"), 10), **change}.items() if v is not None}
    assert post_batch([e]).status_code == 422


def test_unknown_account_is_404():
    assert http.get(f"{BASE_URL}/loyalty/{uid('acct')}").status_code == 404
    assert burn_online(uid("acct"), 10).status_code == 404


# ---------- the policy log ----------

def test_policy_log_records_opening_refusal_and_clearing_of_a_debt():
    acct = uid("acct")
    earn500, burn_x, burn_y = earn(acct, 500), burn(acct, 300, "store-X"), burn(acct, 300, "store-Y")
    post_batch([earn500, burn_x])                         # 200: no debt, nothing logged
    assert policy_log(acct) == []
    post_batch([burn_y])                                  # -100: debt opened
    post_batch([burn_y])                                  # duplicate: nothing new
    refused = burn_online(acct, 50)
    assert (refused.status_code, refused.json()["error"]) == (409, "declined_in_debt")
    post_batch([earn(acct, 30)])                          # -70: debt changed
    post_batch([earn(acct, 170)])                         # 100: debt cleared
    assert burn_online(acct, 500).json()["error"] == "declined"   # short, not in debt: not a policy act

    log = [(r["action"], r["balance_before"], r["balance_after"], r["points"]) for r in policy_log(acct)]
    assert log == [
        ("debt_opened", 200, -100, None),
        ("online_burn_refused", -100, -100, 50),
        ("debt_changed", -100, -70, None),
        ("debt_cleared", -70, 100, None),
    ]
    assert policy_log(acct)[0]["event_ids"] == [burn_y["event_id"]]


def test_policy_log_is_append_only(conn):
    acct = uid("acct")
    post_batch([burn(acct, 10)])
    with pytest.raises(psycopg.errors.RestrictViolation):
        conn.execute("UPDATE loyalty_policy_log SET balance_after = 0 WHERE account_id = %s", (acct,))
    with pytest.raises(psycopg.errors.RestrictViolation):
        conn.execute("DELETE FROM loyalty_policy_log WHERE account_id = %s", (acct,))
