"""Shared helpers for the isolated Docker test project."""
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
from collections import Counter
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from threading import Lock
from urllib.parse import urlsplit
from uuid import uuid4

from services.docker.scripts.check_local import call
from services.docker.scripts.failover_manager import Docker, publish
from services.timebook.hashing import load_cluster_config

ROOT = Path(__file__).resolve().parents[2]
SYNC_READY = "SELECT EXISTS (SELECT 1 FROM pg_stat_replication WHERE state='streaming' AND sync_state IN ('sync','quorum'))"
OUTPUT_LOCK = Lock()


class ScenarioFailed(Exception):
    """The observed result does not match the test plan."""


def show(message):
    with OUTPUT_LOCK:
        print(message, flush=True)


def step(number, total, title):
    show(f"\n[{number}/{total}] {title.upper()}\n")


def expect(label, actual, expected):
    if actual != expected:
        raise ScenarioFailed(f"{label}. Ожидалось: {expected!r}, получено: {actual!r}")


def passed(label):
    show(f"Проверка: {label} — ПРОЙДЕНО")


def wait_for(predicate, label, timeout=30):
    deadline = time.monotonic() + timeout
    while True:
        result = predicate()
        if result:
            return result
        if time.monotonic() >= deadline:
            raise ScenarioFailed(f"{label}: не выполнено за {timeout} с")
        time.sleep(0.15)


@dataclass(frozen=True)
class Shard:
    id: str
    master_dsn: str
    replica_dsn: str | None

    @property
    def master(self):
        return urlsplit(self.master_dsn).hostname

    @property
    def replica(self):
        return urlsplit(self.replica_dsn).hostname if self.replica_dsn else None

    @property
    def database(self):
        return urlsplit(self.master_dsn).path.lstrip('/')


@dataclass(frozen=True)
class User:
    id: int
    token: str


def booking_body(resource=7, slot=70):
    return {'resource_id': resource, 'slot_id': slot, 'request_id': str(uuid4())}


class Cluster:
    def __init__(self, runtime, *, no_cache=False):
        self.runtime = runtime
        self.project = runtime.name
        self.config_path = runtime / 'config.json'
        self.controls = runtime / 'proxy'
        self.base_url = None
        self.no_cache = no_cache
        self.start_attempted = False
        self.compose_exe = shutil.which('docker-compose') if os.name == 'nt' else None
        self.env = {**os.environ, 'TIMEBOOK_RUNTIME_DIR': './' + runtime.relative_to(ROOT).as_posix(),
                    'TIMEBOOK_TEST_PROJECT': self.project,
                    'TIMEBOOK_GATEWAY_PORT': '0', 'JWT_TTL_SECONDS': '1800',
                    'RATE_LIMIT_PER_MINUTE': '10000', 'COMPOSE_PROFILES': '',
                    'COMPOSE_PARALLEL_LIMIT': '1',
                    'GOMAXPROCS': os.environ.get('GOMAXPROCS', '2'),
                    'GOMEMLIMIT': os.environ.get('GOMEMLIMIT', '96MiB')}

    def command(self, *args, timeout=30, stream=False, env=None, executable='docker'):
        result = subprocess.run([executable, *args], cwd=ROOT, env=env or self.env, check=True,
                                timeout=timeout, capture_output=not stream, text=True,
                                encoding='utf-8', errors='replace')
        return result.stdout.strip() if not stream else None

    def compose(self, *args, timeout=30, stream=False, env=None):
        # Docker Desktop also ships a standalone Compose executable. Calling it
        # directly avoids launching a second CLI process for every SQL query.
        prefix = () if self.compose_exe else ('compose',)
        return self.command(*prefix, '-f', str(ROOT / 'compose.yaml'),
                            '-f', str(ROOT / 'services/tests/compose.test.yaml'),
                            '-p', self.project, *args, timeout=timeout, stream=stream, env=env,
                            executable=self.compose_exe or 'docker')

    def start(self):
        show(f"Поднимаем тестовый стенд {self.project}...")
        self.controls.mkdir(exist_ok=True)
        # Build one image at a time to keep Docker/BuildKit memory usage low.
        # Both TimeBook instances and the proxy share the same fresh image.
        build_options = ('--no-cache',) if self.no_cache else ()
        for service in ('api_gateway', 'auth_service', 'timebook_1', 'client'):
            show(f'Собираем образ {service}...')
            self.compose('build', *build_options, service, timeout=900, stream=True)
        self.start_attempted = True
        try:
            self.compose('up', '-d', '--no-build', '--wait', '--wait-timeout', '240', 'api_gateway',
                         timeout=900, stream=True)
        except subprocess.SubprocessError:
            show('\nСостояние и последние журналы контейнеров перед очисткой стенда:')
            try:
                self.compose('ps', '-a', stream=True)
                self.compose('logs', '--no-color', '--tail', '30', stream=True)
            except subprocess.SubprocessError:
                pass  # Docker Engine may have stopped; keep the original error.
            raise
        self.base_url = 'http://' + self.compose('port', 'api_gateway', '8000')
        show(f"Стенд готов. Адрес Gateway: {self.base_url}")

    def request(self, method, path, description, expected_status, *, body=None, token=None):
        show(f"Запрос: {description}")
        status, payload = call(self.base_url, method, path, body=body, token=token)
        if status != expected_status:
            show(f"Ответ: HTTP {status} { {k:v for k,v in payload.items() if k != 'access_token'} }")
        expect('код ответа', status, expected_status)
        return payload

    def user(self):
        login = 'test_' + uuid4().hex[:16]
        credentials = {'login': login, 'password': 'TimeBookTestPassword123'}
        registered = self.request('POST', '/api/auth/register', f'регистрация {login}', 201, body=credentials)
        show(f"Ответ: пользователь {registered['user_id']} создан")
        logged = self.request('POST', '/api/auth/login', f'вход {login}', 200, body=credentials)
        expect('пользователь', logged.get('user_id'), registered['user_id'])
        token = logged.get('access_token')
        expect('JWT получен', bool(token), True)
        show(f"Ответ: пользователь {logged['user_id']}, JWT получен")
        return User(logged['user_id'], token)

    def book(self, user, body, expected=None, *, detail=None):
        show(f"Запрос: бронь тренировки {body['resource_id']}, слота {body['slot_id']}, "
             f"пользователь {user.id}, заявка {body['request_id']}")
        status, payload = call(self.base_url, 'POST', '/api/bookings', body=body, token=user.token)
        label = payload.get('detail') or payload.get('code') or payload.get('status')
        labels = {'confirmed': 'бронь подтверждена', 'processing': 'запрос обрабатывается',
                  'already_booked': 'пользователь уже записан', 'no_free_places': 'свободных мест нет',
                  'reservation_expired': 'срок резерва истёк', 'timebook_unavailable': 'бронирование временно недоступно'}
        number = f", бронь {payload['booking_id']}" if 'booking_id' in payload else ''
        show(f"Ответ (пользователь {user.id}): HTTP {status} · {labels.get(label, label)}{number}")
        if expected is not None:
            expect('код ответа', status, expected)
        if detail is not None:
            expect('результат заявки', label, detail)
        return status, payload

    def sql(self, node, database, statement):
        return self.compose('exec', '-T', node, 'psql', '-X', '-v', 'ON_ERROR_STOP=1',
                            '-U', 'timebook_user', '-d', database, '-Atc', statement)

    def wait_sql(self, node, database, statement, expected, timeout=30):
        wait_for(lambda: self.sql(node, database, statement) == expected,
                 f'{node}: ожидалось {expected!r}', timeout)
        return expected

    def shard(self, resource):
        ring, endpoints = load_cluster_config(self.config_path)
        sid = ring.get_shard(resource)
        ep = endpoints[sid]
        return Shard(sid, ep.master_dsn, ep.replica_dsn)

    def read_log(self):
        logs = self.compose('logs', '--no-color', '--no-log-prefix', 'timebook_1', 'timebook_2')
        return Counter(line for line in logs.splitlines() if 'op=read ' in line or 'op=read_fallback_master ' in line)

    def schedule(self, user, resource, slot, free, capacity, *, fallback=False, node=None):
        shard = self.shard(resource)
        before = self.read_log()
        data = self.request('GET', f'/api/resources/{resource}/schedule', f'расписание тренировки {resource}',
                            200, token=user.token)
        row = next(item for item in data['slots'] if item['slot_id'] == slot)
        show(f"Ответ: слот {slot} · {row['date']} {row['time']} · свободно {row['free_seats']} из {row['capacity']}")
        expect('вместимость и свободные места', (row['capacity'], row['free_seats']), (capacity, free))
        events = list((self.read_log() - before).elements())
        expect('записи о чтении', len(events), 1)
        operation, instance, sid, dsn = re.search(r'op=(\S+) instance=(\S+) shard=(\S+) dsn=(\S+)', events[0]).groups()
        show(f'Источник чтения: {instance} → {urlsplit(dsn).hostname} ({sid})')
        expect('шард', sid, shard.id)
        expect('узел', urlsplit(dsn).hostname, node or (shard.master if fallback or not shard.replica else shard.replica))
        expect('операция чтения', operation, 'read_fallback_master' if fallback else 'read')
        return instance

    def sync(self, shard):
        if shard.replica:
            self.wait_sql(shard.master, shard.database, SYNC_READY, 't')
            lsn = self.sql(shard.master, shard.database, 'SELECT pg_current_wal_flush_lsn()')
            self.wait_sql(shard.replica, shard.database, f"SELECT pg_last_wal_replay_lsn() >= '{lsn}'::pg_lsn", 't')

    def reset_slot(self, resource, slot):
        shard = self.shard(resource)
        if shard.replica:
            self.sync(shard)
        self.sql(shard.master, shard.database, f"""BEGIN;
          DELETE FROM bookings WHERE slot_id={slot}; DELETE FROM idempotency_keys WHERE slot_id={slot};
          UPDATE slot_seats SET state='free', reserved_by_user=NULL, reserved_request_id=NULL,
             reserved_until=NULL, booked_by_user=NULL, booking_id=NULL WHERE slot_id={slot}; COMMIT;""")
        self.sync(shard)
        return shard

    def rows(self, shard, query, *, node=None):
        return json.loads(self.sql(node or shard.master, shard.database,
                                  f"SELECT COALESCE(json_agg(t), '[]'::json) FROM ({query}) t"))

    def seats(self, shard, slot, *, node=None):
        return self.rows(shard, f'SELECT seat_no,state,reserved_by_user,reserved_request_id,booked_by_user,booking_id FROM slot_seats WHERE slot_id={slot} ORDER BY seat_no', node=node)

    def bookings(self, shard, slot, *, node=None):
        return self.rows(shard, f'SELECT booking_id,seat_no,user_id,status FROM bookings WHERE slot_id={slot} ORDER BY seat_no', node=node)

    def idem(self, shard, body):
        return self.rows(shard, f"SELECT state,status_code,response_body FROM idempotency_keys WHERE request_id='{body['request_id']}'")

    def show_seats(self, shard, slot, *, node=None):
        rows = self.seats(shard, slot, node=node)
        for row in rows:
            who = row['booked_by_user'] or row['reserved_by_user']
            show(f"Место {row['seat_no']}: {row['state']}" + (f' · пользователь {who}' if who else '') +
                 (f" · бронь {row['booking_id']}" if row['booking_id'] else ''))
        return rows

    def check_booked(self, shard, slot, pairs, free=0):
        rows = self.bookings(shard, slot)
        expect('подтверждённые брони', sorted((r['user_id'],r['booking_id'],r['status']) for r in rows),
               sorted((u.id, b['booking_id'], 'confirmed') for u,b in pairs))
        seats = self.show_seats(shard, slot)
        expect('свободные места', sum(r['state']=='free' for r in seats), free)
        expect('занятые места', sorted((r['booked_by_user'],r['booking_id']) for r in seats if r['state']=='booked'),
               sorted((u.id,b['booking_id']) for u,b in pairs))
        expect('нет висящих резервов', any(r['state']=='reserved' for r in seats), False)

    def marker(self, body, action):
        return self.controls / f"{body['request_id']}.{action}"

    def events(self, body, kind=None):
        path = self.controls / 'events.jsonl'
        if not path.exists():
            return []
        events = []
        for line in path.read_text(encoding='utf-8').splitlines():
            try:
                row = json.loads(line)
            except json.JSONDecodeError:
                continue  # another process may be completing the last line
            if row.get('request_id') == body['request_id'] and (kind is None or row['event'] == kind):
                events.append(row)
        return events

    @contextmanager
    def gate(self, shard, body, *phases):
        original = json.loads(self.config_path.read_text(encoding='utf-8'))
        modified = json.loads(json.dumps(original))
        port = 5400 + int(shard.id.split('_')[-1]) + (10 if shard.master.endswith('_replica') else 0)
        modified['shards'][shard.id]['master_dsn'] = shard.master_dsn.replace(f'@{shard.master}:5432', f'@test_proxy:{port}') + '?sslmode=disable&gssencmode=disable'
        for phase in phases:
            self.marker(body, phase).touch()
        publish(self.config_path, modified)
        try:
            yield
        finally:
            for phase in (*phases, 'abort'):
                self.marker(body, phase).unlink(missing_ok=True)
            publish(self.config_path, original)

    def held(self, body, phase):
        wait_for(lambda: any(e.get('phase') == phase for e in self.events(body, 'hold')),
                 f'прокси остановил транзакцию ({phase})', 8)
        show(f"Прокси: {'до COMMIT' if phase == 'before' else 'после COMMIT резерва'}")

    def release(self, body, phase):
        self.marker(body, phase).unlink(missing_ok=True)
        show('Прокси: доставка данных возобновлена')

    def attempts(self, body):
        return [e['node'] for e in self.events(body, 'http_request') if e['node'].startswith('timebook_')]

    def stop(self, *nodes):
        self.compose('stop', '-t', '0', *nodes)
        show('Остановлены: ' + ', '.join(nodes))

    def start_nodes(self, *nodes):
        # Compose follows startup dependencies even after the roles have been
        # exchanged. Start only the requested containers, especially when the
        # original primary is intentionally still fenced.
        self.command('start', *(self.container_id(node) for node in nodes))
        for node in nodes:
            wait_for(lambda: self.command('inspect', '-f', '{{.State.Health.Status}}',
                                         self.container_id(node)) == 'healthy', f'{node} готов', 60)
        show('Запущены: ' + ', '.join(nodes))

    def container_id(self, node):
        return self.compose('ps', '-a', '-q', node)

    def running(self, node):
        return self.command('inspect', '-f', '{{.State.Running}}', self.container_id(node)) == 'true'

    @contextmanager
    def coordinator(self):
        log = self.runtime / 'coordinator.log'
        with log.open('w', encoding='utf-8') as output:
            process = subprocess.Popen([sys.executable, '-u', str(ROOT / 'services/tests/coordinator.py'), str(self.runtime)],
                                       cwd=ROOT, env=self.env, stdout=output, stderr=subprocess.STDOUT)
            try:
                yield log
            finally:
                process.terminate()
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()

    def await_promotion(self, shard, log):
        def changed():
            data = json.loads(self.config_path.read_text(encoding='utf-8'))['shards'][shard.id]
            return urlsplit(data['master_dsn']).hostname == shard.replica and data['replica_dsn'] is None
        wait_for(changed, 'смена мастера', 45)
        lines = log.read_text(encoding='utf-8').splitlines()
        fence = next(i for i,line in enumerate(lines) if line == f'FENCED {shard.master}')
        promote = next(i for i,line in enumerate(lines) if line == f'PROMOTED {shard.replica}')
        expect('изоляция до promotion', fence < promote, True)
        show(f'Координатор: {lines[fence]} → {lines[promote]}')
        expect('старый мастер остановлен', self.running(shard.master), False)
        expect('новый мастер', self.sql(shard.replica, shard.database, 'SELECT pg_is_in_recovery()'), 'f')

    def promote(self, shard):
        with self.coordinator() as log:
            self.stop(shard.master)
            self.await_promotion(shard, log)

    def recover(self, shard):
        result = subprocess.run([sys.executable, '-u', str(ROOT / 'services/tests/coordinator.py'),
                                 str(self.runtime), '--rejoin', shard.id], cwd=ROOT, env=self.env,
                                check=True, timeout=300, capture_output=True, text=True, encoding='utf-8', errors='replace')
        show(result.stdout.strip())
        _, endpoints = load_cluster_config(self.config_path)
        endpoint = endpoints[shard.id]
        recovered = Shard(shard.id, endpoint.master_dsn, endpoint.replica_dsn)
        self.sync(recovered)
        return recovered


class ScopedDocker(Docker):
    """Adapter for the existing coordinator, scoped to only the test project."""
    def __init__(self, cluster):
        self.cluster = cluster

    def run(self, *args, timeout=12):
        if args[0] == 'compose':
            return self.cluster.compose(*args[1:], timeout=timeout)
        return self.cluster.command(*args, timeout=timeout)

    def unavailable(self):
        # A separate unreachable endpoint represents loss of the coordinator's Docker API access.
        self.run('--host', 'tcp://127.0.0.1:1', 'version', timeout=5)

    def restricted(self, node):
        try:
            return (self.cluster.runtime / 'restrict-coordinator').read_text(encoding='utf-8').strip() == node
        except FileNotFoundError:
            return False

    def role(self, node, database):
        if self.restricted(node):
            try:
                self.unavailable()
            except (OSError, subprocess.SubprocessError):
                return None
        return super().role(node, database)

    def fence(self, node):
        if self.restricted(node):
            self.unavailable()
        super().fence(node)
        show(f'FENCED {node}')

    def sql(self, node, database, statement):
        result = super().sql(node, database, statement)
        if 'pg_promote(' in statement and result == 't':
            show(f'PROMOTED {node}')
        return result


@contextmanager
def fresh_cluster(*, no_cache=False):
    runtime_root = ROOT / 'runtime'
    runtime_root.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(prefix='timebook-test-', dir=runtime_root) as directory:
        cluster = Cluster(Path(directory), no_cache=no_cache)
        shutil.copyfile(ROOT / 'services/docker/config.template.json', cluster.config_path)
        original_error = False
        try:
            cluster.start()
            yield cluster
        except BaseException:
            original_error = True
            raise
        finally:
            if cluster.start_attempted:
                show('\nОстанавливаем тестовый стенд и освобождаем его тома.')
                for attempt in range(3):
                    try:
                        cluster.compose('--profile', 'migration', 'down', '--volumes', '--remove-orphans', timeout=120, stream=True)
                        break
                    except subprocess.SubprocessError:
                        if attempt == 2:
                            show(f'Не удалось очистить стенд {cluster.project}. Проверьте Docker Desktop.')
                            if not original_error:
                                raise
                        else:
                            time.sleep(5)
