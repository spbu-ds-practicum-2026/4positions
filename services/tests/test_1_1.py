"""Тест 1.1. Запись на тренировку и обновление расписания."""

import json
import re
from urllib.parse import urlsplit
from uuid import uuid4

from .common import ScenarioFailed, expect, passed, show, step
from services.timebook.hashing import load_cluster_config


TITLE = "Запись на тренировку и обновление расписания"
RESOURCE = 7
SLOT = 70

SYNC_READY = """
SELECT EXISTS (
    SELECT 1 FROM pg_stat_replication
    WHERE state = 'streaming' AND sync_state IN ('sync', 'quorum')
)
"""
PAUSE_STATE = "SELECT pg_get_wal_replay_pause_state()"


def schedule(cluster, token, resource_id, slot_id, title, shard_id, replica_dsn, free_seats):
    before = cluster.read_log()
    payload = cluster.request("GET", f"/api/resources/{resource_id}/schedule",
                              f"расписание тренировки {resource_id}", 200, token=token)
    slot = next((item for item in payload.get("slots", []) if item["slot_id"] == slot_id), None)
    if slot is None:
        raise ScenarioFailed(f"В ответе расписания отсутствует слот {slot_id}: {payload}")
    show(f"Ответ: {title} · слот {slot['slot_id']} · {slot['date']} {slot['time']}")
    show(f"       Свободно мест: {slot['free_seats']} из {slot['capacity']}")
    expect("ресурс в расписании", payload.get("res_id"), resource_id)
    expect("вместимость слота", slot["capacity"], 1)
    expect("число свободных мест", slot["free_seats"], free_seats)

    # В изолированном стенде между снимками журнала выполняется один запрос расписания.
    events = list((cluster.read_log() - before).elements())
    expect("число записей журнала о чтении", len(events), 1)
    event = re.search(r"op=(\S+) instance=(\S+) shard=(\S+) dsn=(\S+)", events[0])
    if event is None:
        raise ScenarioFailed(f"Не удалось разобрать запись журнала: {events[0]}")
    operation, _, shard, dsn = event.groups()
    show(f"Источник чтения: {urlsplit(dsn).hostname} ({shard})")
    expect("шард чтения", shard, shard_id)
    expect("чтение без перехода на мастер", operation, "read")
    expect("адрес узла чтения", urlsplit(dsn).hostname, urlsplit(replica_dsn).hostname)
    return slot


def run(cluster):
    ring, shards = load_cluster_config(cluster.config_path)
    shard_id = ring.get_shard(RESOURCE)
    endpoints = shards[shard_id]
    master = urlsplit(endpoints.master_dsn).hostname
    replica = urlsplit(endpoints.replica_dsn).hostname
    database = urlsplit(endpoints.master_dsn).path.lstrip("/")
    if not replica:
        raise ScenarioFailed("Для теста 1.1 требуется реплика.")

    step(1, 4, "Регистрация и расписание до бронирования")
    expect("реплика находится в режиме восстановления",
           cluster.sql(replica, database, "SELECT pg_is_in_recovery()"), "t")
    state = cluster.wait_sql(master, database, SYNC_READY, "t")
    expect("синхронная реплика подключена", state, "t")

    # Восстанавливаем предусловие в тестовой БД, если ранее этот слот уже бронировали.
    expect("применение WAL включено", cluster.sql(replica, database, PAUSE_STATE), "not paused")
    cluster.sql(master, database, f"""
        BEGIN;
        DELETE FROM bookings WHERE slot_id = {SLOT};
        DELETE FROM idempotency_keys WHERE slot_id = {SLOT};
        UPDATE slot_seats SET state = 'free', reserved_by_user = NULL,
            reserved_request_id = NULL, reserved_until = NULL,
            booked_by_user = NULL, booking_id = NULL WHERE slot_id = {SLOT};
        COMMIT;
    """)
    fixture_lsn = cluster.sql(master, database, "SELECT pg_current_wal_flush_lsn()")
    cluster.wait_sql(replica, database,
                     f"SELECT pg_last_wal_replay_lsn() >= '{fixture_lsn}'::pg_lsn", "t")

    login = "test_1_1_" + uuid4().hex[:12]
    credentials = {"login": login, "password": "TimeBookTestPassword123"}
    registered = cluster.request("POST", "/api/auth/register",
                                 f"регистрация пользователя {login}", 201, body=credentials)
    user_id = registered["user_id"]
    show(f"Ответ: создан пользователь {user_id}")
    logged = cluster.request("POST", "/api/auth/login",
                             f"вход пользователя {login}", 200, body=credentials)
    token = logged.get("access_token")
    show(f"Ответ: пользователь {logged.get('user_id')}, JWT получен — {'да' if token else 'нет'}")
    expect("идентификатор пользователя совпадает", logged.get("user_id"), user_id)
    expect("получен токен доступа", isinstance(token, str) and bool(token), True)

    catalog = cluster.request("GET", "/api/resources", "каталог тренировок", 200, token=token)
    resources = {item["res_id"]: item["title"] for item in catalog["items"]}
    show("Ответ: " + ", ".join(f"{key} — {title}" for key, title in resources.items()))
    expect("каталог полный", catalog.get("partial"), False)
    expect("тренировка присутствует в каталоге", RESOURCE in resources, True)
    title = resources[RESOURCE]
    schedule(cluster, token, RESOURCE, SLOT, title, shard_id, endpoints.replica_dsn, 1)
    passed("регистрация, вход и одно свободное место")

    step(2, 4, "Бронирование при задержке реплики")
    try:
        cluster.sql(replica, database, "SELECT pg_wal_replay_pause()")
        cluster.wait_sql(replica, database, PAUSE_STATE, "paused")
        show(f"Действие: применение WAL на {replica} приостановлено")
        expect("реплика продолжает синхронно принимать WAL",
               cluster.sql(master, database, SYNC_READY), "t")

        body = {"resource_id": RESOURCE, "slot_id": SLOT, "request_id": str(uuid4())}
        confirmed = cluster.request("POST", "/api/bookings",
                                    f"бронь тренировки {RESOURCE}, слота {SLOT}, "
                                    f"пользователь {user_id}, заявка {body['request_id']}",
                                    201, token=token, body=body)
        booking_id = confirmed.get("booking_id")
        status = confirmed.get("status")
        description = "бронь подтверждена" if status == "confirmed" else f"статус — {status}"
        show(f"Ответ: {description}, номер брони {booking_id}")
        expect("бронирование подтверждено", confirmed.get("status"), "confirmed")
        expect("получен номер брони", isinstance(booking_id, int) and booking_id > 0, True)

        rows = json.loads(cluster.sql(master, database, f"""
            SELECT COALESCE(json_agg(b), '[]'::json)
            FROM (SELECT booking_id, slot_id, user_id, status FROM bookings
                  WHERE slot_id = {SLOT} ORDER BY booking_id) b
        """))
        show(f"Брони слота на {master}: {len(rows)}")
        for booking in rows:
            show(f"  Бронь {booking['booking_id']} · слот {booking['slot_id']} · "
                 f"пользователь {booking['user_id']} · {booking['status']}")
        expect("на мастере одна подтверждённая бронь пользователя", rows,
               [{"booking_id": booking_id, "slot_id": SLOT, "user_id": user_id, "status": "confirmed"}])
        target_lsn = cluster.sql(master, database, "SELECT pg_current_wal_flush_lsn()")
        cluster.wait_sql(master, database, f"""
            SELECT EXISTS (SELECT 1 FROM pg_stat_replication
                           WHERE sync_state IN ('sync', 'quorum') AND flush_lsn >= '{target_lsn}'::pg_lsn)
        """, "t")
        passed("бронь сохранена на мастере и подтверждена репликой")

        step(3, 4, "Расписание при задержке реплики")
        expect("применение WAL всё ещё приостановлено",
               cluster.sql(replica, database, PAUSE_STATE), "paused")
        schedule(cluster, token, RESOURCE, SLOT, title, shard_id, endpoints.replica_dsn, 1)
        passed("реплика показывает прежние данные")
    finally:
        step(4, 4, "Расписание после обновления реплики")
        cluster.sql(replica, database, "SELECT pg_wal_replay_resume()")
        cluster.wait_sql(replica, database, PAUSE_STATE, "not paused")
        show("Действие: применение WAL возобновлено")

    caught_up = cluster.wait_sql(replica, database,
                                 f"SELECT pg_last_wal_replay_lsn() >= '{target_lsn}'::pg_lsn", "t")
    expect(f"реплика применила WAL до {target_lsn}", caught_up, "t")
    show("Реплика: догнала мастер")
    schedule(cluster, token, RESOURCE, SLOT, title, shard_id, endpoints.replica_dsn, 0)
    passed("расписание обновилось")
