"""4.6 — coordinator cannot verify fencing during a network failure."""
import json
from .common import booking_body, expect, passed, show, step, wait_for

TITLE = 'Невозможность подтвердить изоляцию мастера'


def run(cluster):
    step(1, 4, 'Мастер работает, но координатор теряет доступ к Docker API')
    shard = cluster.reset_slot(7,70)
    user = cluster.user()
    saved_config = json.loads(cluster.config_path.read_text())
    restriction = cluster.runtime / 'restrict-coordinator'
    restriction.write_text(shard.master,encoding='utf-8')
    with cluster.coordinator() as log:
        try:
            wait_for(lambda:'failover deferred' in log.read_text(encoding='utf-8'), 'координатор обнаружил отказ',40)
            show(log.read_text(encoding='utf-8').strip())
            expect('мастер продолжает работать',cluster.running(shard.master),True)
            expect('реплика не продвинута',cluster.sql(shard.replica,shard.database,'SELECT pg_is_in_recovery()'),'t')
            expect('адрес не изменился',json.loads(cluster.config_path.read_text()),saved_config)
            passed('без подтверждения изоляции продвижения нет')
            step(2, 4, 'TimeBook теряет доступ к мастеру')
            network = f'{cluster.project}_backend'
            container = cluster.container_id(shard.master)
            cluster.command('network','disconnect',network,container)
            try:
                cluster.book(user,booking_body(),503,detail='timebook_unavailable')
                expect('конфигурация прежняя',json.loads(cluster.config_path.read_text()),saved_config)
                expect('контейнер всё ещё запущен',cluster.running(shard.master),True)
                passed('при неизвестном состоянии запись закрыта')
            finally:
                cluster.command('network','connect','--alias',shard.master,network,container)
            step(3, 4, 'Восстановление доступа координатора')
            restriction.unlink()
            cluster.await_promotion(shard,log)
            passed('изоляция подтверждена до смены мастера')
        finally:
            restriction.unlink(missing_ok=True)
    step(4, 4, 'Новая заявка после переключения')
    current = cluster.shard(7)
    result = cluster.book(user,booking_body(),201,detail='confirmed')[1]
    cluster.check_booked(current,70,[(user,result)])
    cluster.recover(current)
    passed('бронирование восстановлено')
