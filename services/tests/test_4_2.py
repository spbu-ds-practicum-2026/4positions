"""4.2 — primary failover and synchronization of the recovered node."""
import subprocess
from .common import booking_body, expect, passed, show, step

TITLE = 'Переключение на реплику и восстановление прежнего мастера'


def run(cluster):
    step(1, 5, 'Брони на синхронном шарде и отказ мастера')
    shard = cluster.reset_slot(7, 70)
    cluster.reset_slot(7, 71)
    a, b, c = cluster.user(), cluster.user(), cluster.user()
    first = booking_body()
    original = cluster.book(a, first, 201, detail='confirmed')[1]
    filler = cluster.book(a, booking_body(7,71), 201, detail='confirmed')[1]
    cluster.sync(shard)
    cluster.promote(shard)
    current = cluster.shard(7)
    passed('старый мастер изолирован до promotion')
    step(2, 5, 'Повтор первоначальной заявки на новом мастере')
    expect('прежний результат', cluster.book(a, first, 201), (201, original))
    cluster.check_booked(current, 70, [(a,original)])
    passed('первая бронь сохранена')
    step(3, 5, 'Новая бронь при работе одного узла')
    second = cluster.book(b, booking_body(7,71), 201, detail='confirmed')[1]
    cluster.check_booked(current, 71, [(a,filler),(b,second)])
    passed('последнее место подтверждено')
    step(4, 5, 'Восстановление прежнего мастера как реплики')
    current = cluster.recover(current)
    expect('прежний мастер стал репликой', current.replica, shard.master)
    expect('режим восстановления', cluster.sql(current.replica,current.database,'SELECT pg_is_in_recovery()'), 't')
    for slot in (70,71):
        master = cluster.bookings(current, slot)
        replica = cluster.bookings(current, slot, node=current.replica)
        show(f'Брони слота {slot} на реплике: {[r["booking_id"] for r in replica]}')
        expect('содержимое реплики', replica, master)
    passed('обе операции сохранены на восстановленном узле')
    step(5, 5, 'Запрет конфликтующей записи')
    try:
        cluster.sql(current.replica,current.database, f"INSERT INTO bookings(slot_id,seat_no,user_id) VALUES(71,2,{c.id})")
    except subprocess.CalledProcessError as exc:
        show(f'Ответ PostgreSQL: {exc.stderr.strip()}')
        expect('причина отказа', 'read-only' in exc.stderr.lower(), True)
    else:
        raise AssertionError('Запись на реплику неожиданно разрешена')
    cluster.book(c, booking_body(7,71), 409, detail='no_free_places')
    cluster.check_booked(current,71,[(a,filler),(b,second)])
    passed('конфликтующая запись запрещена')
