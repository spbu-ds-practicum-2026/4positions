"""4.5 — replica failure permits reads but blocks writes on the affected shard."""
import time
from .common import booking_body, expect, passed, show, step, SYNC_READY

TITLE = 'Отказ синхронной реплики'


def run(cluster):
    step(1, 4, 'Чтение с исправной реплики')
    shard = cluster.reset_slot(7,70)
    cluster.reset_slot(8,80)
    cluster.reset_slot(9,90)
    user = cluster.user()
    cluster.schedule(user,7,70,1,1)
    passed('расписание прочитано с реплики')
    step(2, 4, 'Отказ реплики и чтение с мастера')
    try:
        cluster.stop(shard.replica)
        cluster.schedule(user,7,70,1,1,fallback=True)
        passed('расписание доступно после отказа')
        step(3, 4, 'Запрет записи на один шард')
        failed = booking_body()
        started = time.monotonic()
        cluster.book(user,failed,503,detail='timebook_unavailable')
        elapsed = time.monotonic()-started
        show(f'Время ответа: {elapsed:.2f} с')
        expect('в пределах тайм-аута Gateway',elapsed<12,True)
        expect('заявка не записана',cluster.idem(shard,failed),[])
        expect('место осталось свободным',cluster.seats(shard,70)[0]['state'],'free')
        for resource,slot in ((8,80),(9,90)):
            cluster.book(user,booking_body(resource,slot),201,detail='confirmed')
        passed('остальные шарды принимают брони')
    finally:
        cluster.start_nodes(shard.replica)
        cluster.sync(shard)
    step(4, 4, 'Восстановление реплики и новая заявка')
    expect('синхронная реплика',cluster.sql(shard.master,shard.database,SYNC_READY),'t')
    result = cluster.book(user,booking_body(),201,detail='confirmed')[1]
    cluster.check_booked(shard,70,[(user,result)])
    passed('после восстановления запись снова доступна')
