"""4.1 — partial catalog with one shard unavailable."""
from .common import expect, passed, show, step, wait_for

TITLE = 'Каталог при отказе шарда'


def catalog(cluster, user, expected, partial):
    data = cluster.request('GET', '/api/resources', 'каталог тренировок', 200, token=user.token)
    show('Ответ: ' + ', '.join(f"{row['res_id']} — {row['title']}" for row in data['items']) + f" · partial={data['partial']}")
    expect('ресурсы', {row['res_id'] for row in data['items']}, set(expected))
    expect('частичный каталог', data['partial'], partial)


def run(cluster):
    step(1, 3, 'Полный каталог')
    user = cluster.user()
    shard = cluster.shard(9)
    cluster.reset_slot(7, 70)
    catalog(cluster, user, [7,8,9], False)
    passed('три тренировки доступны')
    step(2, 3, 'Отказ обоих узлов одного шарда')
    try:
        cluster.stop(shard.master, shard.replica)
        catalog(cluster, user, [7,8], True)
        cluster.schedule(user, 7, 70, 1, 1)
        passed('исправные шарды доступны')
    finally:
        cluster.start_nodes(shard.master, shard.replica)
        wait_for(lambda: cluster.running(shard.master) and cluster.running(shard.replica), 'узлы запущены')
        cluster.sync(shard)
    step(3, 3, 'Восстановление каталога')
    catalog(cluster, user, [7,8,9], False)
    passed('снова доступны все три ресурса')
