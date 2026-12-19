"""2.4 — two simultaneous bookings for different seats."""
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from .common import booking_body, expect, passed, step

TITLE = 'Бронирование двух мест в группе'


def run(cluster):
    step(1, 2, 'Одновременные заявки двух пользователей')
    shard = cluster.reset_slot(7, 71)
    users = [cluster.user(), cluster.user()]
    bodies = [booking_body(7, 71), booking_body(7, 71)]
    barrier = Barrier(2)
    def book(index):
        barrier.wait(timeout=5)
        return cluster.book(users[index], bodies[index], 201, detail='confirmed')[1]
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(book, range(2)))
    expect('номера броней различаются', results[0]['booking_id'] != results[1]['booking_id'], True)
    passed('обе заявки получили подтверждение')
    step(2, 2, 'Проверка мест в БД')
    cluster.check_booked(shard, 71, list(zip(users, results)))
    passed('два разных места заняты')
