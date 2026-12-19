"""1.2 — duplicate user booking with a new request ID."""
from .common import booking_body, expect, passed, step

TITLE = 'Повторная запись на тот же слот'


def run(cluster):
    step(1, 2, 'Исходная бронь пользователя А')
    shard = cluster.reset_slot(7, 71)
    user = cluster.user()
    body = booking_body(7, 71)
    original = cluster.book(user, body, 201, detail='confirmed')[1]
    cluster.check_booked(shard, 71, [(user, original)], free=1)
    passed('одно место занято')
    step(2, 2, 'Новая заявка на тот же слот')
    duplicate = cluster.book(user, booking_body(7, 71), 409, detail='already_booked')[1]
    expect('исходный booking_id', duplicate['booking_id'], original['booking_id'])
    cluster.check_booked(shard, 71, [(user, original)], free=1)
    passed('исходная бронь сохранена, второе место свободно')
