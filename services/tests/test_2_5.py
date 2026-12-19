"""2.5 — duplicate in-flight request on two TimeBook instances."""
from concurrent.futures import ThreadPoolExecutor
from .common import booking_body, expect, passed, step, show

TITLE = 'Одновременная отправка одинаковых заявок'


def run(cluster):
    step(1, 3, 'Первая транзакция удерживает request_id')
    shard = cluster.reset_slot(7, 71)
    user = cluster.user()
    body = booking_body(7, 71)
    with ThreadPoolExecutor(max_workers=1) as pool, cluster.gate(shard, body, 'before', 'after'):
        future = pool.submit(cluster.book, user, body)
        cluster.held(body, 'before')
        expect('резерв ещё не зафиксирован', cluster.idem(shard, body), [])
        cluster.book(user, body, 202, detail='processing')
        nodes = cluster.attempts(body)
        show(f'Экземпляры TimeBook: {nodes}')
        expect('две разные ноды', set(nodes), {'timebook_1', 'timebook_2'})
        passed('второй экземпляр вернул processing до фиксации')
        step(2, 3, 'Фиксация единственного резерва')
        cluster.release(body, 'before')
        cluster.held(body, 'after')
        seats = cluster.show_seats(shard, 71)
        expect('состояния мест', sorted(row['state'] for row in seats), ['free','reserved'])
        expect('владелец резерва', next(row['reserved_by_user'] for row in seats if row['state']=='reserved'), user.id)
        passed('один резерв, второе место свободно')
        step(3, 3, 'Подтверждение и повтор')
        cluster.release(body, 'after')
        code, result = future.result(timeout=15)
        expect('код подтверждения', code, 201)
        expect('повтор возвращает ту же бронь', cluster.book(user, body, 201), (201, result))
        cluster.check_booked(shard, 71, [(user, result)], free=1)
        passed('одна подтверждённая бронь')
