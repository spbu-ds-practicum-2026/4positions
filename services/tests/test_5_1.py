"""5.1 — migrate a resource while a genuine booking is in progress."""
import json
import subprocess
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy

from .common import Shard, booking_body, expect, passed, show, step
from services.docker.scripts.failover_manager import publish
from services.timebook.hashing import ConsistentHashRing, load_cluster_config

TITLE = 'Перенос тренировки с начатой заявкой'
INSTANCE_URLS = ('--instance-url', 'http://timebook_1:8001',
                 '--instance-url', 'http://timebook_2:8001')


def snapshot(cluster, shard, resource, slot, *, node=None):
    queries = {
        'resources': f'SELECT * FROM resources WHERE res_id={resource}',
        'slots': f'SELECT * FROM slots WHERE res_id={resource} ORDER BY slot_id',
        'slot_seats': f'SELECT * FROM slot_seats WHERE slot_id={slot} ORDER BY seat_no',
        'bookings': f'SELECT * FROM bookings WHERE slot_id={slot} ORDER BY booking_id',
        'idempotency_keys': f'SELECT * FROM idempotency_keys WHERE resource_id={resource} ORDER BY request_id',
    }
    return {table: cluster.rows(shard, query, node=node) for table, query in queries.items()}


def migrate(cluster, *args):
    # The proxy already uses the TimeBook image and has a writable /cluster
    # mount. Execute the real migration CLI without changing service mounts.
    return cluster.compose('exec', '-T', 'test_proxy', 'python', '/app/migrate.py',
                           '--old-config', '/cluster/config.json',
                           '--new-config', '/cluster/config-new.json', *args, timeout=90)


def run(cluster):
    step(1, 4, 'Выбор тренировок и проверка владельцев')
    old_config = json.loads(cluster.config_path.read_text(encoding='utf-8'))
    old_ring, _ = load_cluster_config(cluster.config_path)
    new_ring = ConsistentHashRing(old_ring.shards + ['shard_4'], old_ring.vnodes_per_shard)
    x = next(i for i in range(10, 10000) if new_ring.get_shard(i) == 'shard_4')
    y = next(i for i in (7, 8, 9) if new_ring.get_shard(i) == old_ring.get_shard(i))
    y_slot, y_capacity = {7: (70, 1), 8: (80, 3), 9: (90, 2)}[y]
    slot = x * 10000 + 10
    source = cluster.shard(x)
    stable = cluster.reset_slot(y, y_slot)
    target = Shard('shard_4', 'postgresql://timebook_user:local_timebook@shard_4_master:5432/timebook_shard_4',
                   'postgresql://timebook_user:local_timebook@shard_4_replica:5432/timebook_shard_4')
    cluster.compose('--profile', 'migration', 'up', '-d', '--wait', '--wait-timeout', '120',
                    'shard_4_replica', timeout=180, stream=True)
    cluster.sync(target)
    cluster.sql(source.master, source.database, f"""BEGIN;
        INSERT INTO resources(res_id,title) VALUES({x}, 'Migration training');
        INSERT INTO slots(slot_id,res_id,slot_date,slot_time,capacity) VALUES({slot},{x},'2026-12-20','19:00-20:00',1);
        INSERT INTO slot_seats(slot_id,seat_no) VALUES({slot},1); COMMIT;""")
    cluster.sync(source)
    stable_before = snapshot(cluster, stable, y, y_slot)
    new_config = deepcopy(old_config)
    new_config['shards']['shard_4'] = {
        'master_dsn': target.master_dsn, 'replica_dsn': target.replica_dsn,
        'write_enabled': True, 'booking_id_start': 3000001,
    }
    (cluster.runtime / 'config-new.json').write_text(json.dumps(new_config, indent=2), encoding='utf-8')
    a, b = cluster.user(), cluster.user()
    show(f'Тренировка X={x}: {source.id} → shard_4; Y={y}: {stable.id} → {stable.id}')
    for resource, sid, capacity in ((x, slot, 1), (y, y_slot, y_capacity)):
        instances = {cluster.schedule(a, resource, sid, capacity, capacity) for _ in range(2)}
        expect('чтение обоими экземплярами', instances, {'timebook-1', 'timebook-2'})
    passed('исходные владельцы совпадают')

    step(2, 4, 'Резерв X и подготовка переноса')
    body, denied_body = booking_body(x, slot), booking_body(x, slot)
    with ThreadPoolExecutor(max_workers=2) as pool, cluster.gate(source, body, 'after'):
        booking = pool.submit(cluster.book, a, body)
        cluster.held(body, 'after')
        seat = cluster.show_seats(source, slot)[0]
        expect('зафиксирован резерв А', (seat['state'], seat['reserved_by_user']), ('reserved', a.id))
        # The paused request already holds its own proxy connection. Restore
        # the real shard addresses before the CLI captures its migration plan.
        publish(cluster.config_path, old_config)
        preparation = pool.submit(migrate, cluster)
        cluster.wait_sql(source.master, source.database, f'SELECT migrating FROM resources WHERE res_id={x}', 't')
        cluster.book(a, body, 202, detail='processing')
        denied = cluster.book(b, denied_body, 503, detail='timebook_unavailable')[1]
        expect('ответ при миграции', denied, {
            'code': 'timebook_unavailable', 'result': 'unknown', 'retry_with_same_request_id': True,
        })
        expect('копирование ещё не началось', cluster.rows(target, f'SELECT res_id FROM resources WHERE res_id={x}'), [])
        expect('перенос ожидает резерв', preparation.done(), False)
        passed('повтор ожидает, новые заявки закрыты, перенос ждёт исходную')

        step(3, 4, 'Подтверждение и сверка подготовленных копий')
        cluster.release(body, 'after')
        code, result = booking.result(timeout=15)
        expect('подтверждение', code, 201)
        show(preparation.result(timeout=45))
    expect('старое кольцо ещё действует', json.loads(cluster.config_path.read_text(encoding='utf-8')), old_config)
    expect('временный отказ не записан', cluster.idem(source, denied_body), [])
    cluster.sync(source)
    cluster.sync(target)
    before = snapshot(cluster, source, x, slot)
    after = snapshot(cluster, target, x, slot)
    for table in before:
        show(f'{table}: {len(before[table])} → {len(after[table])} записей')
        expect(f'данные таблицы {table}', after[table], before[table])
    expect('копия на реплике нового шарда', snapshot(cluster, target, x, slot, node=target.replica), before)
    expect('обе копии всё ещё заблокированы', (before['resources'][0]['migrating'], after['resources'][0]['migrating']), (True, True))
    cluster.check_booked(target, slot, [(a, result)])
    passed('данные перенесены, исходная бронь сохранена, запись пока закрыта')

    step(4, 4, 'Переключение кольца и запрет записи на прежнем владельце')
    # A missing acknowledgement must prevent activation, even after the
    # new ring has been published by the migration utility.
    cluster.stop('timebook_2')
    try:
        try:
            migrate(cluster, '--apply-config', *INSTANCE_URLS, '--routing-timeout', '3')
        except subprocess.CalledProcessError as exc:
            expect('отсутствие подтверждения второго экземпляра',
                   'Routing not confirmed by every instance' in (exc.stderr or ''), True)
            show('Ответ утилиты: ' + next(line for line in exc.stderr.splitlines() if 'TimeoutError: Routing not confirmed' in line))
        else:
            raise AssertionError('Утилита открыла запись без подтверждения второго экземпляра')
        expect('новое кольцо опубликовано утилитой', json.loads(cluster.config_path.read_text(encoding='utf-8')), new_config)
        expect('новый шард закрыт до подтверждения', snapshot(cluster, target, x, slot), before)
        expect('источник не удалён до подтверждения', snapshot(cluster, source, x, slot), before)
        pending = booking_body(x, slot)
        for _ in range(2):
            cluster.book(b, pending, 503, detail='timebook_unavailable')
        actual = [e for e in cluster.events(pending, 'http_response') if e['node'] == 'timebook_1']
        expect('отказ нового владельца до подтверждения', len(actual), 1)
        expect('сервер действительно блокирует новые заявки', actual[0]['body'], denied)
        expect('временный отказ на новом шарде не записан', cluster.idem(target, pending), [])
    finally:
        cluster.start_nodes('timebook_2')

    output = migrate(cluster, '--apply-config', *INSTANCE_URLS)
    show(output)
    acknowledgements = {line.split()[2] for line in output.splitlines() if line.startswith('routing acknowledged: ')}
    expect('подтверждение обоих экземпляров', acknowledgements, {'timebook-1', 'timebook-2'})
    expect('новый владелец X', cluster.shard(x).id, 'shard_4')
    expect('владелец Y остался прежним', cluster.shard(y).id, stable.id)
    expect('журнал миграции завершён', (cluster.runtime / '.config.json.migration.json').exists(), False)
    expect('блокировка координатора снята', (cluster.runtime / 'manager.lock').exists(), False)
    cluster.sync(target)
    cluster.sync(source)
    expected_active = deepcopy(before)
    expected_active['resources'][0]['migrating'] = False
    expect('данные активного владельца', snapshot(cluster, target, x, slot), expected_active)
    expect('новый шард синхронизирован', snapshot(cluster, target, x, slot, node=target.replica), expected_active)
    empty = {table: [] for table in before}
    expect('данные старого владельца удалены', snapshot(cluster, source, x, slot), empty)
    expect('данные удалены и на старой реплике', snapshot(cluster, source, x, slot, node=source.replica), empty)
    expect('стабильная тренировка не изменилась', snapshot(cluster, stable, y, y_slot), stable_before)
    for resource, sid, free, capacity in ((x, slot, 0, 1), (y, y_slot, y_capacity, y_capacity)):
        instances = {cluster.schedule(a, resource, sid, free, capacity) for _ in range(2)}
        expect('чтение обоими экземплярами', instances, {'timebook-1', 'timebook-2'})
    previous_attempts = len(cluster.attempts(body))
    for _ in range(2):
        expect('повтор после миграции', cluster.book(a, body, 201), (201, result))
    expect('повтор через оба TimeBook', set(cluster.attempts(body)[previous_attempts:]), {'timebook_1', 'timebook_2'})
    cluster.check_booked(target, slot, [(a, result)])

    # Exercise the actual former repository. After deletion the new service
    # raises ResourceNotFound instead of returning a migration refusal.
    old_request = booking_body(x, slot)
    script = '''import json,sys
from database import ResourceNotFound, ShardRepository
from main import _payload_hash
repo=ShardRepository(sys.argv[1],sys.argv[2],sys.argv[3])
res,slot,user=int(sys.argv[4]),int(sys.argv[5]),int(sys.argv[6]); req=sys.argv[7]
try:
    out=repo.create_booking(res,slot,user,req,_payload_hash({'op':'book','res_id':res,'slot_id':slot,'usr_id':user,'request_id':req}))
except ResourceNotFound as exc:
    print(json.dumps({'exception':type(exc).__name__}))
else:
    print(json.dumps({'status':out.status_code,'body':out.payload}))'''
    response = json.loads(cluster.compose('exec', '-T', 'timebook_1', 'python', '-c', script,
                          source.id, source.master_dsn, source.replica_dsn, str(x), str(slot), str(b.id), old_request['request_id']))
    show(f'Ответ прежнего владельца: {response}')
    expect('старый владелец отклоняет заявку', response, {'exception': 'ResourceNotFound'})
    expect('старый шард не создал новых записей', snapshot(cluster, source, x, slot), empty)
    passed('оба экземпляра переключены, исходная бронь сохранена, прежний шард закрыт')
