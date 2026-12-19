"""2.2 — rollback while the original seat lock is held."""
from concurrent.futures import ThreadPoolExecutor
from .common import booking_body, expect, passed, step

TITLE = 'Откат до фиксации резерва'


def run(cluster):
    step(1, 3, 'Захват места без фиксации транзакции')
    shard = cluster.reset_slot(7, 70)
    a, b = cluster.user(), cluster.user()
    first, second = booking_body(), booking_body()
    with ThreadPoolExecutor(max_workers=1) as pool, cluster.gate(shard, first, 'before'):
        future = pool.submit(cluster.book, a, first)
        cluster.held(first, 'before')
        expect('резерв ещё невидим', cluster.seats(shard, 70)[0]['state'], 'free')
        expect('заявка А ещё не зафиксирована', cluster.idem(shard, first), [])
        failed = cluster.book(b, second, 409, detail='no_free_places')
        passed('Б получает отказ при удержании места транзакцией А')
        step(2, 3, 'Обрыв соединения с БД и откат А')
        cluster.marker(first, 'abort').touch()
        code, _ = future.result(timeout=15)
        expect('ответ после обрыва', code, 503)
        expect('нет данных А', cluster.idem(shard, first), [])
        expect('место свободно', cluster.show_seats(shard, 70)[0]['state'], 'free')
        expect('сохранённый отказ Б', cluster.book(b, second, 409), failed)
        passed('откат освобождает место, прежний результат Б сохранён')
    step(3, 3, 'Новая заявка Б')
    result = cluster.book(b, booking_body(), 201, detail='confirmed')[1]
    cluster.check_booked(shard, 70, [(b, result)])
    passed('новая заявка Б подтверждена')
