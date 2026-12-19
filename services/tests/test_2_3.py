"""2.3 — real 30-second reservation expiry."""
import time
from concurrent.futures import ThreadPoolExecutor
from .common import booking_body, expect, passed, show, step, wait_for

TITLE = 'Истечение срока резерва'


def run(cluster):
    step(1, 4, 'Резерв А и повтор через 5 секунд')
    shard = cluster.reset_slot(7, 70)
    a, b = cluster.user(), cluster.user()
    first, second = booking_body(), booking_body()
    with ThreadPoolExecutor(max_workers=1) as pool, cluster.gate(shard, first, 'after'):
        future = pool.submit(cluster.book, a, first)
        cluster.held(first, 'after')
        start = time.monotonic()
        original_connection = cluster.events(first, 'http_request')[0]['connection']
        expect('резерв А', cluster.seats(shard, 70)[0]['reserved_by_user'], a.id)
        time.sleep(max(0, start + 5 - time.monotonic()))
        cluster.book(a, first, 202, detail='processing')
        passed('действующий резерв обрабатывается')
        step(2, 4, 'Повтор через 31 секунду и бронь Б')
        show('Ожидаем фактического истечения 30-секундного резерва...')
        time.sleep(max(0, start + 31 - time.monotonic()))
        cluster.book(a, first, 409, detail='reservation_expired')
        saved = cluster.idem(shard, first)
        result = cluster.book(b, second, 201, detail='confirmed')[1]
        passed('место освободилось и забронировано Б')
        step(3, 4, 'Возобновление первоначальной заявки А')
        cluster.release(first, 'after')
        status, _ = future.result(timeout=15)
        show(f'Первоначальное соединение с Gateway завершилось HTTP {status} (тайм-аут Gateway — 10 с)')
        expect('тайм-аут первоначального запроса Gateway', status, 503)
        # Gateway has its ordinary 10 s timeout. The proxy can still observe
        # the actual response from TimeBook once the interrupted operation resumes.
        responses = wait_for(lambda: [e for e in cluster.events(first, 'http_response')
                                     if e['node'].startswith('timebook_') and e['status']==409
                                     and e['body'].get('detail')=='reservation_expired'
                                     and e.get('connection') == original_connection],
                             'исходная заявка А завершилась на TimeBook', 15)
        expect('ответ исходной операции', responses[0]['body']['detail'], 'reservation_expired')
        cluster.book(a, first, 409, detail='reservation_expired')
        passed('истёкший резерв не подтверждается')
        step(4, 4, 'Состояние места и сохранённый результат')
        expect('результат А не изменился', cluster.idem(shard, first), saved)
        cluster.check_booked(shard, 70, [(b, result)])
        passed('единственная бронь принадлежит Б')

