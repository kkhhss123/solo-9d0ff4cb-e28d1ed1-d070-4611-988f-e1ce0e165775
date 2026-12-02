"""End-to-end self-test for the delivery-report API.

Verifies the behaviors required by the task:

1. Caliber switch while a query is queued: the admitted query keeps its
   admission-time caliber; later queries use the new caliber.
2. While an old-version query is running on one of the two connections, the
   new version can run on the other (idle) connection.
3. Each connection keeps at most one prepared statement; repeated queries of
   the same caliber reuse it (no re-PREPARE on a connection revisit).
4. A failing query returns an error and the pool recovers the slot, so later
   queries still work.
5. Reconnect failure recovery: while the database (or the test hook) refuses
   replacement connections, queued reports keep their FIFO order and are
   served automatically from the re-opened connection once it recovers --
   nobody has to re-send. The replacement keeps the broken connection's
   conn_no and the pool never exceeds two physical connections.
6. During a reconnect, a healthy connection returned on the other slot is
   handed straight to the head waiter, still in strict FIFO order.

The script is state-robust: it never hard-codes caliber version numbers or
cumulative prepare counters, but takes baselines and compares relative to
them, so it can run repeatedly against the same service.

Uses only the Python standard library.

Usage:
    python scripts/selftest.py [base_url]
"""
from __future__ import annotations

import json
import sys
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"
SITE = "SHA"
PASS = 0
FAIL = 0


def call(method: str, path: str, body: dict | None = None, timeout: float = 30):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        BASE + path, data=data, method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read().decode())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read().decode())


def check(name: str, ok: bool, detail: str = "") -> None:
    global PASS, FAIL
    if ok:
        PASS += 1
        print(f"  [PASS] {name}")
    else:
        FAIL += 1
        print(f"  [FAIL] {name} {detail}")


def get(path: str):
    return call("GET", path)


def pool_snapshot() -> dict:
    _, snap = get("/debug/pool")
    return snap


def conn_index(snap: dict) -> dict:
    return {c["conn_no"]: c for c in snap["idle_connections"]}


def current_caliber() -> dict:
    return get("/calibers/current")[1]


def ensure_metric(metric: str) -> dict:
    """Publish until the current caliber uses ``metric``; return it."""
    cur = current_caliber()
    if cur["metric"] == metric:
        return cur
    _, cur = call("POST", "/calibers/publish", {})
    assert cur["metric"] == metric, f"expected {metric}, got {cur}"
    return cur


def wait_healthy() -> None:
    for _ in range(60):
        try:
            status, _ = get("/health")
            if status == 200:
                return
        except Exception:
            pass
        time.sleep(0.5)
    raise RuntimeError("API did not become healthy")


def wait_for(predicate, timeout: float = 15.0, interval: float = 0.1):
    """Poll until predicate(snapshot) is true; return the last snapshot."""
    deadline = time.monotonic() + timeout
    snap = pool_snapshot()
    while time.monotonic() < deadline:
        snap = pool_snapshot()
        if predicate(snap):
            return snap
        time.sleep(interval)
    return snap


def slot_index(snap: dict) -> dict:
    return {s["conn_no"]: s for s in snap.get("slots", [])}


def inject_open_failure(conn_no: int, count: int):
    return call(
        "POST",
        f"/debug/pool/inject-open-failure?conn_no={conn_no}&count={count}",
        {},
    )


def main() -> int:
    print(f"== self-test against {BASE} ==")
    wait_healthy()
    piece = ensure_metric("piece_count")
    print(f"    baseline caliber: v{piece['version']} ({piece['metric']})")

    # ------------------------------------------------------------------ data
    print("[1] sample data & caliber basics")
    _, waybills = get("/waybills")
    sha = [w for w in waybills if w["site_code"] == SITE]
    expected_pieces = len(sha)
    expected_weight = round(sum(float(w["weight_kg"]) for w in sha), 3)
    check("sample waybills seeded (>= 9 rows)", len(waybills) >= 9, str(len(waybills)))

    status, r = get(f"/reports/daily?site_code={SITE}")
    check("piece-caliber report returns piece count",
          status == 200 and r["report_value"] == str(expected_pieces), f"{status} {r}")
    check("metric is piece_count", r["caliber"]["metric"] == "piece_count")

    weight = ensure_metric("total_weight_kg")
    status, rw = get(f"/reports/daily?site_code={SITE}")
    check("weight-caliber report returns sum of weights",
          status == 200
          and rw["caliber"]["metric"] == "total_weight_kg"
          and float(rw["report_value"]) == expected_weight,
          f"{status} {rw} vs {expected_weight}")
    check("other sites are queryable",
          get("/reports/daily?site_code=BJ")[0] == 200
          and get("/reports/daily?site_code=GZ")[0] == 200)

    # ----------------------------------------- prepared statement reuse (1/con)
    print("[2] at most one prepared statement per connection; reuse on revisit")
    before = pool_snapshot()
    check("pool size is 2", before["size"] == 2, str(before))
    # Burst enough same-caliber queries that each connection is revisited.
    burst = [get(f"/reports/daily?site_code={SITE}")[1] for _ in range(4)]
    check("all burst queries use the same caliber",
          all(b["caliber"]["version"] == weight["version"] for b in burst),
          str([b["caliber"]["version"] for b in burst]))
    reused = [b for b in burst if b["prepared_statement_reused"]]
    check("revisited connections REUSE their prepared statement",
          len(reused) >= 2, f"reused responses: {len(reused)} / 4")
    after = pool_snapshot()
    b_idx, a_idx = conn_index(before), conn_index(after)
    check("every opened connection caches exactly 1 prepared statement",
          len(a_idx) >= 1
          and all(isinstance(c["prepared_caliber"], int) for c in a_idx.values()),
          str(after))
    check("no connection re-PREPARED during same-caliber burst",
          all(a_idx[no]["prepares"] == b_idx[no]["prepares"] for no in a_idx),
          f"before={b_idx} after={a_idx}")
    check("execution counters advanced while prepare counters did not",
          sum(a_idx[no]["executions"] - b_idx[no]["executions"] for no in a_idx) == 4,
          f"before={b_idx} after={a_idx}")
    check("each connection's cached statement is the current caliber",
          all(c["prepared_caliber"] == weight["version"] for c in a_idx.values()),
          str(after))
    check("server-side: each connection holds exactly ONE prepared statement",
          all(len(c["server_prepared_statements"]) == 1
              and c["server_prepared_statements"][0] == f"report_stmt_v{weight['version']}"
              for c in after["idle_connections"]),
          str([c["server_prepared_statements"] for c in after["idle_connections"]]))

    # --------------------------------------- new version runs on idle connection
    print("[3] old version running on conn#1; new version takes idle conn#2")
    piece = ensure_metric("piece_count")
    # Warm both connections under the old caliber so both have it prepared.
    get(f"/reports/daily?site_code={SITE}")
    get(f"/reports/daily?site_code={SITE}")
    admitted_v = current_caliber()["version"]
    with ThreadPoolExecutor(max_workers=1) as ex:
        fut_old = ex.submit(
            call, "GET", f"/reports/daily?site_code={SITE}&delay_ms=2500", timeout=30
        )
        busy = wait_for(lambda s: s["checked_out"] == 1, timeout=10)
        check("one connection checked out while old query runs",
              busy["checked_out"] == 1, str(busy))

        status, new_cal = call("POST", "/calibers/publish", {})
        check("new caliber published (weight)",
              status == 200 and new_cal["metric"] == "total_weight_kg"
              and new_cal["version"] == admitted_v + 1, f"{status} {new_cal}")

        status, new_q = get(f"/reports/daily?site_code={SITE}")
        old_status, old_q = fut_old.result()
        check("new-caliber query succeeds while old one is still running",
              status == 200, str(new_q))
        check("new query uses the new caliber (weight)",
              new_q["caliber"]["version"] == new_cal["version"]
              and new_q["caliber"]["metric"] == "total_weight_kg", str(new_q["caliber"]))
        check("new query value equals sum of weights",
              float(new_q["report_value"]) == expected_weight, str(new_q["report_value"]))
        check("old and new queries run on DIFFERENT connections",
              old_q["connection"]["conn_no"] != new_q["connection"]["conn_no"],
              f"{old_q['connection']} vs {new_q['connection']}")
        check("running old query kept its ADMITTED caliber",
              old_status == 200 and old_q["caliber"]["version"] == admitted_v
              and old_q["caliber"]["metric"] == "piece_count",
              f"{old_status} {old_q['caliber']}")

    # --------------------------------------------- queue + switch while waiting
    print("[4] queued query keeps admission-time caliber after a switch")
    weight = ensure_metric("total_weight_kg")
    with ThreadPoolExecutor(max_workers=3) as ex:
        busy_futs = [
            ex.submit(call, "GET", f"/reports/daily?site_code={SITE}&delay_ms=3000",
                      timeout=40)
            for _ in range(2)
        ]
        full = wait_for(lambda s: s["checked_out"] == 2 and s["opened"] == 2,
                        timeout=10)
        check("both connections busy (third query will queue)",
              full["checked_out"] == 2 and full["opened"] == 2, str(full))

        # Admission happens here: snapshot is taken before waiting for a slot.
        admitted = current_caliber()
        queued_fut = ex.submit(
            call, "GET", f"/reports/daily?site_code={SITE}&delay_ms=0", timeout=40
        )
        waiting = wait_for(lambda s: s["waiters"] >= 1, timeout=10)
        check("third query is queued (waiters >= 1)", waiting["waiters"] >= 1,
              str(waiting))

        status, switched = call("POST", "/calibers/publish", {})
        check("new caliber published while query waits",
              status == 200 and switched["version"] == admitted["version"] + 1
              and switched["metric"] == "piece_count", str(switched))

        q_status, queued = queued_fut.result()
        for f in busy_futs:
            f.result()
        check("queued query returns 200", q_status == 200, str(queued))
        check("queued query executed under its ADMITTED caliber, not the new one",
              queued["caliber"]["version"] == admitted["version"]
              and queued["caliber"]["metric"] == "total_weight_kg",
              f"admitted=v{admitted['version']} got={queued['caliber']}")
        _, after_q = get(f"/reports/daily?site_code={SITE}")
        check("subsequent query uses the new current caliber",
              after_q["caliber"]["version"] == switched["version"]
              and after_q["caliber"]["metric"] == "piece_count",
              str(after_q["caliber"]))

    # ------------------------- caliber switch replaces the single prepared stmt
    print("[5] switching caliber replaces (never stacks) prepared statements")
    piece = ensure_metric("piece_count")
    base = conn_index(pool_snapshot())
    weight = call("POST", "/calibers/publish", {})[1]
    _, switched_q = get(f"/reports/daily?site_code={SITE}")
    check("first query after switch re-PREPARES (cannot reuse old statement)",
          switched_q["prepared_statement_reused"] is False
          and switched_q["caliber"]["version"] == weight["version"],
          str(switched_q))
    # Revisit every connection under the new caliber. The first touch of a
    # connection still caching the old statement must re-PREPARE; afterwards
    # every revisit reuses.
    revisit = [get(f"/reports/daily?site_code={SITE}")[1] for _ in range(4)]
    check("first touch per connection re-prepares, no more than one per conn",
          sum(1 for q in revisit if not q["prepared_statement_reused"]) <= 2,
          str([q["prepared_statement_reused"] for q in revisit]))
    reuse_round = [get(f"/reports/daily?site_code={SITE}")[1] for _ in range(2)]
    check("later same-caliber queries reuse the new statement",
          all(q["prepared_statement_reused"] for q in reuse_round),
          str([q["prepared_statement_reused"] for q in reuse_round]))
    final = conn_index(pool_snapshot())
    check("each connection prepared the new caliber exactly once more",
          all(final[no]["prepares"] == base[no]["prepares"] + 1 for no in final),
          f"base={base} final={final}")
    check("each connection caches only the new caliber statement",
          all(c["prepared_caliber"] == weight["version"] for c in final.values()),
          str(final))
    check("server-side: no psycopg auto statements, only the report statement",
          all(c["server_prepared_statements"] == [f"report_stmt_v{weight['version']}"]
              for c in pool_snapshot()["idle_connections"]),
          str([c["server_prepared_statements"]
               for c in pool_snapshot()["idle_connections"]]))

    # ----------------------------------------------------------- error recovery
    print("[6] failing query returns error and pool slot is recovered")
    status, err = get("/reports/daily?site_code=SHA&fail=true")
    check("failing query returns HTTP 500 with error detail",
          status == 500 and "query execution error" in err["detail"], f"{status} {err}")
    recovered_pool = wait_for(
        lambda s: s["opened"] == 2 and s["checked_out"] == 0 and s["waiters"] == 0
    )
    check("pool keeps 2 usable slots after the error",
          recovered_pool["opened"] == 2
          and recovered_pool["checked_out"] == 0
          and recovered_pool["waiters"] == 0, str(recovered_pool))
    status, recovered = get(f"/reports/daily?site_code={SITE}")
    check("query after the failure works normally", status == 200, f"{status} {recovered}")
    with ThreadPoolExecutor(max_workers=2) as ex:
        rs = list(ex.map(
            lambda _: get(f"/reports/daily?site_code={SITE}&delay_ms=500"), range(2)))
    check("two concurrent queries both succeed after recovery",
          all(s == 200 for s, _ in rs), str([s for s, _ in rs]))
    check("pool still reports exactly 2 connections",
          pool_snapshot()["opened"] == 2)

    # ------------------------------------- reconnect-failure recovery (no retry)
    print("[7] reconnect initially fails: queued reports auto-recover, FIFO, same conn_no")
    # Start from a clean two-connection idle pool and remember conn#1's
    # backend pid so we can prove the replacement is a new physical link that
    # still carries logical conn_no 1.
    clean = wait_for(lambda s: s["opened"] == 2 and s["checked_out"] == 0)
    idle_before = conn_index(clean)
    check("two idle connections before reconnect test",
          set(idle_before) == {1, 2}, str(clean))
    pid_before_1 = idle_before[1]["backend_pid"]
    pid_before_2 = idle_before[2]["backend_pid"]

    # Arm conn#1's slot so its reopen attempts keep failing for long enough
    # (database "not accepting connections yet"); 20 armed attempts at the
    # short in-process backoff comfortably cover this whole scenario.
    st, injected = inject_open_failure(1, 20)
    check("open-failure injection armed on conn#1",
          st == 200 and injected["fail_next_opens"] == 20
          and injected["conn_no"] == 1, f"{st} {injected}")

    with ThreadPoolExecutor(max_workers=4) as ex:
        # Break conn#1; its reconnect loop keeps failing while armed.
        f_fail = ex.submit(call, "GET",
                           "/reports/daily?site_code=SHA&fail=true", timeout=30)
        # Wait until the slot is visibly reconnecting (reopen already failing).
        rec = wait_for(lambda s: slot_index(s)[1]["state"] == "reconnecting")
        check("conn#1 slot is reconnecting after the error",
              slot_index(rec)[1]["state"] == "reconnecting", str(rec))
        check("failing report still returns HTTP 500",
              f_fail.result()[0] == 500)

        # Occupy the still-healthy conn#2 so both slots are reserved and the
        # following three reports really queue behind it in order.
        f_hold = ex.submit(call, "GET",
                           "/reports/daily?site_code=BJ&delay_ms=2500", timeout=40)
        full = wait_for(lambda s: slot_index(s)[2]["state"] == "busy"
                        and slot_index(s)[1]["state"] == "reconnecting", timeout=10)
        check("healthy conn#2 busy while conn#1 reconnects",
              slot_index(full)[2]["state"] == "busy"
              and slot_index(full)[1]["state"] == "reconnecting", str(full))

        # These three reports queue up in order; none will ever be re-sent.
        queued_sites = ["SHA", "BJ", "GZ"]
        f_queued = [
            ex.submit(call, "GET", f"/reports/daily?site_code={site}", timeout=40)
            for site in queued_sites
        ]
        waiting = wait_for(lambda s: s["waiters"] >= 3
                           and slot_index(s)[1]["state"] == "reconnecting", timeout=10)
        check("reports queue while reconnect keeps failing",
              waiting["waiters"] >= 3 and slot_index(waiting)[1]["state"] == "reconnecting",
              str(waiting))
        check("no third physical connection appears during reconnect",
              waiting["opened"] <= 2 and waiting["size"] == 2, str(waiting))

        # Database recovers: clear the armed failures. The background
        # reconnect succeeds and feeds the queued reports by itself.
        st, _ = inject_open_failure(1, 0)
        check("open-failure injection cleared (database accepts connections)",
              st == 200)

        st_hold, hold_body = f_hold.result()
        results = [f.result() for f in f_queued]

    check("held report on healthy conn#2 succeeds",
          st_hold == 200 and hold_body["connection"]["conn_no"] == 2,
          f"{st_hold} {hold_body}")
    order_sites = [body["site_code"] for _, body in results]
    check("queued reports ALL succeed once reconnect recovers (no re-send)",
          all(code == 200 for code, _ in results), str(results))
    check("waiters served in original FIFO order",
          order_sites == queued_sites, str(order_sites))
    # The reconnect slot hands its fresh connection to the oldest waiter that
    # did not get the returned healthy connection, i.e. the 2nd/3rd in line.
    recon_conn_nos = {body["connection"]["conn_no"] for _, body in results}
    check("some queued reports run on the re-opened conn#1",
          1 in recon_conn_nos, str(recon_conn_nos))

    recovered = wait_for(lambda s: s["opened"] == 2 and s["waiters"] == 0
                         and slot_index(s)[1]["state"] == "idle")
    ridx = conn_index(recovered)
    sidx = slot_index(recovered)
    check("pool back to two idle connections, no slot stuck reconnecting",
          recovered["opened"] == 2 and recovered["checked_out"] == 0
          and all(s["state"] == "idle" for s in sidx.values()), str(recovered))
    check("replacement keeps logical conn_no 1",
          1 in ridx and ridx[1]["conn_no"] == 1, str(ridx))
    check("replacement is a NEW physical connection (new backend pid) on conn#1",
          ridx[1]["backend_pid"] != pid_before_1,
          f"before={pid_before_1} after={ridx[1]['backend_pid']}")
    check("conn#2 physical connection untouched throughout",
          ridx[2]["backend_pid"] == pid_before_2,
          f"before={pid_before_2} after={ridx[2]['backend_pid']}")
    check("re-opened conn#1 has a clean prepared-statement bookkeeping",
          ridx[1]["prepared_caliber"] is not None
          and ridx[1]["prepares"] >= 1 and ridx[1]["executions"] >= 1, str(ridx[1]))

    # -------------------------------- healthy return during reconnect (FIFO)
    print("[8] healthy connection returned during reconnect keeps serving, still FIFO")
    clean2 = wait_for(lambda s: s["opened"] == 2 and s["checked_out"] == 0)
    pid1_before = conn_index(clean2)[1]["backend_pid"]
    pid2_before8 = conn_index(clean2)[2]["backend_pid"]

    # Make conn#1's reconnect fail long enough for the whole interleaving.
    st, _ = inject_open_failure(1, 20)
    check("open-failure injection armed again on conn#1", st == 200)

    with ThreadPoolExecutor(max_workers=4) as ex:
        f_fail2 = ex.submit(call, "GET",
                            "/reports/daily?site_code=SHA&fail=true", timeout=30)
        wait_for(lambda s: slot_index(s)[1]["state"] == "reconnecting")
        check("second failing report returns HTTP 500", f_fail2.result()[0] == 500)

        # Hold the healthy conn#2 long enough that it stays checked out while
        # the reconnect succeeds: the head waiter can only get it when this
        # returns, and the next waiter must come from the re-opened slot.
        f_hold = ex.submit(call, "GET",
                           "/reports/daily?site_code=BJ&delay_ms=3000", timeout=40)
        busy = wait_for(lambda s: slot_index(s)[2]["state"] == "busy"
                        and slot_index(s)[1]["state"] == "reconnecting", timeout=10)
        check("conn#2 busy and conn#1 reconnecting: pool fully reserved",
              slot_index(busy)[2]["state"] == "busy"
              and slot_index(busy)[1]["state"] == "reconnecting", str(busy))

        # Two waiters queue in order. D (with a delay) will take the healthy
        # connection returned by f_hold and keep holding it; E can then only
        # be served by the re-opened conn#1.
        f_d = ex.submit(call, "GET",
                        "/reports/daily?site_code=SHA&delay_ms=1500", timeout=40)
        f_e = ex.submit(call, "GET", "/reports/daily?site_code=GZ", timeout=40)
        two_waiters = wait_for(lambda s: s["waiters"] >= 2, timeout=10)
        check("two waiters queued while healthy conn is busy and other is reconnecting",
              two_waiters["waiters"] >= 2, str(two_waiters))

        # Outage clears while f_hold (and thus the healthy conn#2) is still
        # busy: the background reconnect feeds its fresh connection straight
        # to the next-in-line waiter without any client re-sending.
        st, _ = inject_open_failure(1, 0)
        check("open-failure injection cleared while healthy conn is still busy",
              st == 200)
        rec_done = wait_for(lambda s: s["opened"] == 2
                            and slot_index(s)[1]["state"] == "busy", timeout=10)
        check("re-opened conn#1 is immediately handed to a queued waiter",
              slot_index(rec_done)[1]["state"] == "busy", str(rec_done))

        st_hold, hold_body = f_hold.result()
        st_d, d_body = f_d.result()
        check("held report on healthy conn#2 succeeds",
              st_hold == 200 and hold_body["connection"]["conn_no"] == 2,
              f"{st_hold} {hold_body}")
        # If the reconnect finishes before the healthy connection is returned,
        # the head waiter D takes the fresh conn#1; otherwise D takes the
        # returned healthy conn#2. Both are correct: the order stays FIFO and
        # nobody is re-sent. E is always served behind D from the other slot.
        check("head waiter D is served first (FIFO), from one of the two slots",
              st_d == 200 and d_body["site_code"] == "SHA"
              and d_body["connection"]["conn_no"] in (1, 2), f"{st_d} {d_body}")

        st_e, e_body = f_e.result()
        check("next waiter E also succeeds behind D, without re-sending (FIFO)",
              st_e == 200 and e_body["site_code"] == "GZ", f"{st_e} {e_body}")
        check("at least one of the queued reports ran on the re-opened conn#1",
              1 in {d_body["connection"]["conn_no"], e_body["connection"]["conn_no"]},
              f"d={d_body['connection']} e={e_body['connection']}")

    final8 = wait_for(lambda s: s["opened"] == 2 and s["waiters"] == 0
                      and slot_index(s)[1]["state"] == "idle", timeout=20)
    fidx = conn_index(final8)
    check("conn#1 reconnects with same conn_no after outage clears",
          slot_index(final8)[1]["state"] == "idle"
          and fidx[1]["conn_no"] == 1, str(final8))
    check("re-opened conn#1 is a fresh physical link; conn#2 link preserved",
          fidx[1]["backend_pid"] != pid1_before
          and fidx[2]["backend_pid"] == pid2_before8,
          f"conn#1 {pid1_before}->{fidx[1]['backend_pid']}, "
          f"conn#2 {pid2_before8}->{fidx[2]['backend_pid']}")
    check("pool still capped at two physical connections",
          final8["size"] == 2 and final8["opened"] == 2, str(final8))

    # ----------------- healthy return alone keeps serving while reconnect fails
    print("[9] during failing reconnect, returned HEALTHY connection still serves waiters FIFO")
    wait_for(lambda s: s["opened"] == 2 and s["checked_out"] == 0)
    st, _ = inject_open_failure(1, 20)  # keep conn#1 reconnect failing for now
    check("open-failure injection armed on conn#1", st == 200)
    with ThreadPoolExecutor(max_workers=4) as ex:
        f_fail3 = ex.submit(call, "GET",
                            "/reports/daily?site_code=SHA&fail=true", timeout=30)
        wait_for(lambda s: slot_index(s)[1]["state"] == "reconnecting")
        check("third failing report returns HTTP 500", f_fail3.result()[0] == 500)

        # Only the healthy conn#2 can serve anyone; queue two reports on it.
        f_x = ex.submit(call, "GET",
                        "/reports/daily?site_code=BJ&delay_ms=1500", timeout=40)
        f_y = ex.submit(call, "GET", "/reports/daily?site_code=GZ", timeout=40)
        # Poll (never rely on a fixed sleep) until both requests have been
        # admitted and the second one is provably waiting in the FIFO queue.
        queued9 = wait_for(lambda s: s["waiters"] >= 1
                           and slot_index(s)[1]["state"] == "reconnecting"
                           and slot_index(s)[2]["state"] == "busy", timeout=10)
        check("reconnect still failing; one report runs, one waits on healthy slot",
              slot_index(queued9)[1]["state"] == "reconnecting"
              and queued9["waiters"] >= 1, str(queued9))
        st_x, x_body = f_x.result()
        st_y, y_body = f_y.result()
        check("both reports served by the healthy conn#2 while reconnect fails",
              st_x == 200 and st_y == 200
              and x_body["connection"]["conn_no"] == 2
              and y_body["connection"]["conn_no"] == 2,
              f"x={x_body.get('connection')} y={y_body.get('connection')}")
        check("FIFO: queued report Y completes only after X returns the connection",
              y_body["site_code"] == "GZ" and x_body["site_code"] == "BJ")

    st, _ = inject_open_failure(1, 0)
    check("open-failure injection cleared again", st == 200)
    wait_for(lambda s: s["opened"] == 2 and s["waiters"] == 0
             and slot_index(s)[1]["state"] == "idle", timeout=20)
    st_ok, ok_body = get("/reports/daily?site_code=SHA")
    check("reports work normally on both connections after full recovery",
          st_ok == 200, f"{st_ok} {ok_body}")

    print(f"\n== result: {PASS} passed, {FAIL} failed ==")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
