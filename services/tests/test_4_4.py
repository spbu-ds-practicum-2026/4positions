"""4.4 — a second failover after restoring synchronous replication."""
from .common import booking_body, expect, passed, step

TITLE = 'Отказ после восстановления реплики'


def run(cluster):
    step(1, 3, 'Первое переключение и восстановление реплики')
    shard = cluster.reset_slot(7,70)
    user = cluster.user()
    cluster.promote(shard)
    current = cluster.recover(cluster.shard(7))
    cluster.sync(current)
    passed('синхронная реплика восстановлена')
    step(2, 3, 'Бронирование при синхронной репликации')
    body = booking_body()
    result = cluster.book(user,body,201,detail='confirmed')[1]
    cluster.sync(current)
    expect('бронь на синхронной копии',cluster.bookings(current,70,node=current.replica),cluster.bookings(current,70))
    passed('бронь сохранена на обоих узлах')
    step(3, 3, 'Второе переключение и повтор заявки')
    cluster.promote(current)
    current = cluster.shard(7)
    expect('сохранённый результат',cluster.book(user,body,201),(201,result))
    cluster.check_booked(current,70,[(user,result)])
    cluster.recover(current)
    passed('второе переключение сохранило бронь')
