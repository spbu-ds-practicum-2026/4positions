"""5.1 — migrate a resource while a genuine booking is in progress."""
import json
from concurrent.futures import ThreadPoolExecutor
from .common import Shard, booking_body, expect, passed, show, step, wait_for
from services.docker.scripts.failover_manager import publish
from services.timebook.hashing import ConsistentHashRing, load_cluster_config

TITLE = 'Перенос тренировки с начатой заявкой'


def snapshot(cluster, shard, resource, slot):
    queries = {
        'resources': f'SELECT res_id,title FROM resources WHERE res_id={resource}',
        'slots': f'SELECT * FROM slots WHERE res_id={resource} ORDER BY slot_id',
        'slot_seats': f'SELECT * FROM slot_seats WHERE slot_id={slot} ORDER BY seat_no',
        'bookings': f'SELECT * FROM bookings WHERE slot_id={slot} ORDER BY booking_id',
        'idempotency_keys': f'SELECT * FROM idempotency_keys WHERE resource_id={resource} ORDER BY request_id',
    }
    return {table: cluster.rows(shard, query) for table, query in queries.items()}


def run(cluster):
    step(1, 4, 'Выбор тренировок и проверка владельцев')
    old_ring, _ = load_cluster_config(cluster.config_path)
    new_ring = ConsistentHashRing(old_ring.shards + ['shard_4'], old_ring.vnodes_per_shard)
    x = next(i for i in range(10,10000) if new_ring.get_shard(i)=='shard_4')
    y = next(i for i in (7,8,9) if new_ring.get_shard(i)==old_ring.get_shard(i))
    y_slot, y_capacity = {7:(70,1),8:(80,3),9:(90,2)}[y]
    slot = x * 10000 + 10
    source = cluster.shard(x)
    stable = cluster.reset_slot(y,y_slot)
    target = Shard('shard_4','postgresql://timebook_user:local_timebook@shard_4_master:5432/timebook_shard_4',
                   'postgresql://timebook_user:local_timebook@shard_4_replica:5432/timebook_shard_4')
    cluster.compose('--profile','migration','up','-d','--wait','--wait-timeout','120','shard_4_replica',timeout=180,stream=True)
    cluster.sync(target)
    cluster.sql(source.master, source.database, f"""BEGIN;
        INSERT INTO resources(res_id,title) VALUES({x}, 'Migration training');
        INSERT INTO slots(slot_id,res_id,slot_date,slot_time,capacity) VALUES({slot},{x},'2026-12-20','19:00-20:00',1);
        INSERT INTO slot_seats(slot_id,seat_no) VALUES({slot},1); COMMIT;""")
    cluster.sync(source)
    a,b = cluster.user(),cluster.user()
    show(f'Тренировка X={x}: {source.id} → shard_4; Y={y}: {stable.id} → {stable.id}')
    for resource, sid, capacity in ((x,slot,1),(y,y_slot,y_capacity)):
        instances = {cluster.schedule(a,resource,sid,capacity,capacity) for _ in range(2)}
        expect('чтение обоими экземплярами',instances,{'timebook-1','timebook-2'})
    passed('исходные владельцы совпадают')
    step(2, 4, 'Резерв X и запуск переноса')
    body = booking_body(x,slot)
    migrate_code = 'from migrate import migrate_resource; import sys; migrate_resource(sys.argv[1], sys.argv[2], int(sys.argv[3]))'
    with ThreadPoolExecutor(max_workers=2) as pool, cluster.gate(source,body,'after'):
        booking = pool.submit(cluster.book,a,body)
        cluster.held(body,'after')
        expect('зафиксирован резерв А',cluster.show_seats(source,slot)[0]['reserved_by_user'],a.id)
        migrate = pool.submit(cluster.compose,'exec','-T','timebook_1','python','-c',migrate_code,
                              source.master_dsn,target.master_dsn,str(x),timeout=70)
        cluster.wait_sql(source.master,source.database,f'SELECT migrating FROM resources WHERE res_id={x}','t')
        denied = cluster.book(b,booking_body(x,slot),503,detail='timebook_unavailable')[1]
        expect('причина отказа',denied.get('reason'),'resource_migrating')
        expect('перенос ещё не копировал ресурс',cluster.rows(target,f'SELECT res_id FROM resources WHERE res_id={x}'),[])
        expect('перенос ожидает резерв',migrate.done(),False)
        passed('новые заявки закрыты, перенос ждёт исходную')
        step(3, 4, 'Подтверждение и сверка перенесённых данных')
        cluster.release(body,'after')
        code,result = booking.result(timeout=15)
        expect('подтверждение',code,201)
        migrate.result(timeout=45)
    cluster.sync(target)
    before = snapshot(cluster,source,x,slot)
    after = snapshot(cluster,target,x,slot)
    for table in before:
        show(f'{table}: {len(before[table])} → {len(after[table])} записей')
        expect(f'данные таблицы {table}',after[table],before[table])
    cluster.check_booked(target,slot,[(a,result)])
    passed('данные и исходная бронь перенесены')
    step(4, 4, 'Публикация кольца и запрет записи на прежнем владельце')
    config = json.loads(cluster.config_path.read_text())
    config['shards']['shard_4'] = {'master_dsn': target.master_dsn, 'replica_dsn':target.replica_dsn,
                                  'write_enabled':True,'booking_id_start':3000001}
    publish(cluster.config_path,config)
    for resource, sid, free, capacity in ((x,slot,0,1),(y,y_slot,y_capacity,y_capacity)):
        parents = {cluster.schedule(a,resource,sid,free,capacity) for _ in range(2)}
        expect('чтение обоими экземплярами',parents,{'timebook-1','timebook-2'})
    expect('новый владелец X',cluster.shard(x).id,'shard_4')
    expect('владелец Y остался прежним',cluster.shard(y).id,stable.id)
    previous_attempts = len(cluster.attempts(body))
    for _ in range(2):
        expect('повтор после миграции',cluster.book(a,body,201),(201,result))
    expect('повтор через оба TimeBook',set(cluster.attempts(body)[previous_attempts:]),{'timebook_1','timebook_2'})
    # Directly exercise the actual old shard repository as required by the plan.
    old_request = booking_body(x,slot)
    script = '''import json,sys
from database import ShardRepository
from main import _payload_hash
repo=ShardRepository(sys.argv[1],sys.argv[2],sys.argv[3])
res,slot,user=int(sys.argv[4]),int(sys.argv[5]),int(sys.argv[6]); req=sys.argv[7]
out=repo.create_booking(res,slot,user,req,_payload_hash({'op':'book','res_id':res,'slot_id':slot,'usr_id':user,'request_id':req}))
print(json.dumps({'status':out.status_code,'body':out.payload}))'''
    response = json.loads(cluster.compose('exec','-T','timebook_1','python','-c',script,
                           source.id,source.master_dsn,source.replica_dsn,str(x),str(slot),str(b.id),old_request['request_id']))
    show(f'Ответ прежнего владельца: HTTP {response["status"]}, {response["body"]}')
    expect('старый владелец отклоняет заявку',response['status'],503)
    unchanged = snapshot(cluster,source,x,slot)
    for table in before:
        expect(f'число записей {table} на старом шарде',len(unchanged[table]),len(before[table]))
        expect(f'содержимое {table} на старом шарде',unchanged[table],before[table])
    passed('владельцы обновлены, прежний шард не принимает записи')
