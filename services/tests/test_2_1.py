"""2.1 — two users competing for the last seat."""
from concurrent.futures import ThreadPoolExecutor
from .common import booking_body, expect, passed, step

TITLE = 'Две заявки на последнее место'


def run(cluster):
    step(1, 2, 'Резерв пользователя А и конкурирующие заявки')
    shard = cluster.reset_slot(7, 70)
    a, b = cluster.user(), cluster.user()
    first, second = booking_body(), booking_body()
    with ThreadPoolExecutor(max_workers=1) as pool, cluster.gate(shard, first, 'after'):
        future = pool.submit(cluster.book, a, first)
        cluster.held(first, 'after')
        seats = cluster.show_seats(shard, 70)
        expect('резерв А зафиксирован', (seats[0]['state'], seats[0]['reserved_by_user']), ('reserved', a.id))
        cluster.book(a, first, 202, detail='processing')
        cluster.book(b, second, 409, detail='no_free_places')
        passed('повтор ожидает, Б получает отказ')
        step(2, 2, 'Подтверждение заявки А')
        cluster.release(first, 'after')
        code, result = future.result(timeout=15)
        expect('код подтверждения', code, 201)
        cluster.check_booked(shard, 70, [(a, result)])
        passed('единственная бронь принадлежит А')
