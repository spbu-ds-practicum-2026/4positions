"""4.3 — the active primary is lost with no current standby."""
import json
from .common import ScopedDocker, booking_body, expect, passed, step, wait_for

TITLE = 'Второй отказ до восстановления реплики'


def run(cluster):
    step(1, 3, 'Первое переключение и подтверждение при одном мастере')
    shard = cluster.reset_slot(7,70)
    a,b = cluster.user(),cluster.user()
    expect('на старой копии ещё нет брони', cluster.bookings(shard,70), [])
    cluster.promote(shard)
    current = cluster.shard(7)
    expect('актуальная реплика отсутствует', current.replica, None)
    body = booking_body()
    original = cluster.book(a,body,201,detail='confirmed')[1]
    cluster.check_booked(current,70,[(a,original)])
    passed('бронь подтверждена на новом мастере')
    step(2, 3, 'Второй отказ и запрет записи')
    saved_config = json.loads(cluster.config_path.read_text())
    with cluster.coordinator():
        cluster.stop(current.master)
        cluster.book(b,booking_body(),503,detail='timebook_unavailable')
        expect('конфигурация не переключилась на старую копию',json.loads(cluster.config_path.read_text()),saved_config)
        expect('устаревший узел остановлен',cluster.running(shard.master),False)
        expect('маркер изоляции', (cluster.runtime / f'fenced-{shard.master}').exists(), True)
        passed('запись закрыта, устаревшая копия не продвинута')
    step(3, 3, 'Восстановление актуальных данных')
    cluster.start_nodes(current.master)
    wait_for(lambda: cluster.running(current.master),'новый мастер запущен')
    # Wait until PostgreSQL accepts a query, not just until the container starts.
    wait_for(lambda: ScopedDocker(cluster).role(current.master,current.database)=='master','БД готова')
    expect('исходная бронь',cluster.book(a,body,201),(201,original))
    cluster.check_booked(current,70,[(a,original)])
    cluster.recover(current)
    passed('сохранена только подтверждённая бронь А')

