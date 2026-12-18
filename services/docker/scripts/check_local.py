"""Run once on a freshly seeded cluster. Creates real test users and bookings."""
import argparse
import concurrent.futures
import json
import time
from urllib.request import Request, build_opener, ProxyHandler
from urllib.error import HTTPError
from uuid import uuid4


def call(base, method, path, body=None, token=None, extra_headers=None):
    headers = {"Accept": "application/json"}
    if body is not None:
        headers["Content-Type"] = "application/json"
    if token:
        headers["Authorization"] = "Bearer " + token
    headers.update(extra_headers or {})
    req = Request(base + path, data=json.dumps(body).encode() if body is not None else None,
                  method=method, headers=headers)
    try:
        with build_opener(ProxyHandler({})).open(req, timeout=30) as resp:
            return resp.status, json.load(resp)
    except HTTPError as exc:
        return exc.code, json.loads(exc.read())


def check(result, expected, label):
    status, payload = result
    assert status == expected, f"{label}: expected HTTP {expected}, got {status}: {str(payload)[:180] if 'access_token' not in payload else '[token response]'}"
    print(f"PASS {label}: HTTP {status}", flush=True)
    return payload


def run(base):
    password = "LocalTestPassword123"
    tokens, users = [], []
    check(call(base, "GET", "/health"), 200, "Gateway health")
    check(call(base, "GET", "/api/resources"), 401, "Missing token")
    check(call(base, "GET", "/api/resources", token="invalid"), 401, "Invalid token")
    for _ in range(3):
        login = "integration_" + uuid4().hex[:12]
        body = {"login": login, "password": password}
        registered = check(call(base, "POST", "/api/auth/register", body), 201, "Registration")
        check(call(base, "POST", "/api/auth/register", body), 409, "Duplicate login")
        check(call(base, "POST", "/api/auth/login", {**body, "password": "WrongPassword123"}),
              401, "Wrong password")
        logged = check(call(base, "POST", "/api/auth/login", body), 200, "Login")
        assert logged["user_id"] == registered["user_id"]
        tokens.append(logged["access_token"])
        users.append(logged["user_id"])
    cat = check(call(base, "GET", "/api/resources", token=tokens[0]), 200, "Catalog")
    assert cat["partial"] is False
    assert {item["res_id"] for item in cat["items"]} == {7, 8, 9}, cat
    for resource, expected_slots in [(7, {70, 71}), (8, {80}), (9, {90})]:
        data = check(call(base, "GET", f"/api/resources/{resource}/schedule", token=tokens[0]),
                     200, f"Schedule {resource}")
        assert {slot["slot_id"] for slot in data["slots"]} == expected_slots
        assert all(slot["capacity"] >= slot["free_seats"] >= 0 for slot in data["slots"])
        if resource == 7:
            assert all(slot["capacity"] == slot["free_seats"] for slot in data["slots"]), "Use a fresh test database: slots 70 and 71 must be free."
    check(call(base, "GET", "/api/resources/999/schedule", token=tokens[0]), 404, "Unknown resource")
    check(call(base, "POST", "/api/bookings", {"resource_id": 7, "slot_id": 70, "request_id": str(uuid4()), "usr_id": users[1]}, tokens[0]), 422, "Client cannot set user ID")
    bodies = [{"resource_id": 7, "slot_id": 70, "request_id": str(uuid4())} for _ in range(2)]
    def book(index):
        return call(base, "POST", "/api/bookings", bodies[index], tokens[index],
                    {"X-User-ID": str(users[2])})
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(book, range(2)))
    assert sorted(status for status, _ in results) == [201, 409], results
    winner = next(i for i, (status, _) in enumerate(results) if status == 201)
    loser = 1 - winner
    assert results[loser][1]["detail"] == "no_free_places"
    print("PASS concurrent booking: one confirmed, one rejected")
    for i in [winner, loser]:
        assert book(i) == results[i], "Idempotent replay changed the stored outcome"
    print("PASS repeated request_id returns stored outcome")
    conflict = check(call(base, "POST", "/api/bookings", {**bodies[winner], "slot_id": 71}, tokens[winner]),
                     409, "Idempotency key with changed payload")
    assert conflict["detail"] == "idempotency_conflict"
    duplicate = check(call(base, "POST", "/api/bookings", {**bodies[winner], "request_id": str(uuid4())}, tokens[winner]),
                      409, "Duplicate user booking")
    assert duplicate["detail"] == "already_booked"
    # Send the same new operation on two instances in parallel.
    identical = {"resource_id": 7, "slot_id": 71, "request_id": str(uuid4())}
    def in_flight(_):
        return call(base, "POST", "/api/bookings", identical, tokens[2])
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        two = list(pool.map(in_flight, range(2)))
    assert all(status in (201, 202) for status, _ in two), two
    final = next((body for status, body in two if status == 201), None)
    if final is None:
        raise AssertionError(f"Neither simultaneous request confirmed: {two}")
    for _ in range(2):
        assert in_flight(0) == (201, final)
    print("PASS in-flight retry returns one booking_id")
    for _ in range(40):
        _, data = call(base, "GET", "/api/resources/7/schedule", token=tokens[0])
        free = {slot["slot_id"]: slot["free_seats"] for slot in data["slots"]}
        if free == {70: 0, 71: 1}:
            break
        time.sleep(0.25)
    else:
        raise AssertionError(f"Free seats did not converge: {free}")
    print("PASS schedule reflects confirmed bookings")
    return {"winner": winner, "users": users, "tokens": tokens, "bodies": bodies,
            "confirmed": results[winner][1]}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:8000")
    args = parser.parse_args()
    run(args.url.rstrip("/"))
    print("All HTTP integration checks passed.")
