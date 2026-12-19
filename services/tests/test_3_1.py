"""3.1 — actual client retries when an HTTP response is lost."""
import json
from .common import booking_body, expect, passed, show, step

TITLE = 'Потеря ответа после подтверждения'

CLIENT = '''
import json, os, httpx
from main import request
with httpx.Client(base_url='http://test_proxy:8003', timeout=4, trust_env=False) as client:
    result = request(client, 'POST', '/api/bookings', token=os.environ['TEST_TOKEN'],
                     body=json.loads(os.environ['TEST_BODY']))
print('RESULT=' + json.dumps(result))
'''


def run(cluster):
    step(1, 2, 'Подтверждение и потеря ответа клиенту')
    shard = cluster.reset_slot(7, 71)
    user = cluster.user()
    body = booking_body(7, 71)
    show(f"Запрос клиента: тренировка 7, слот 71, пользователь {user.id}, заявка {body['request_id']}")
    drop = cluster.marker(body, 'drop-http')
    drop.touch()
    try:
        env = {**cluster.env, 'TEST_TOKEN': user.token, 'TEST_BODY': json.dumps(body)}
        cluster.compose('build', 'client', timeout=180)
        output = cluster.compose('run', '--rm', '--no-deps', '-T', '-e', 'TEST_TOKEN', '-e', 'TEST_BODY',
                                 'client', 'python', '-c', CLIENT, timeout=180, env=env)
    finally:
        drop.unlink(missing_ok=True)
    result = None
    client_messages = []
    for line in output.splitlines():
        if line.startswith('RESULT='):
            result = json.loads(line[7:])
        else:
            client_messages.append(line)
    dropped = cluster.events(body, 'http_drop')
    expect('один потерянный ответ', len(dropped), 1)
    expect('первый ответ реально подтверждён', dropped[0]['status'], 201)
    show(f"Прокси: потерял ответ с бронью {dropped[0]['body']['booking_id']}")
    logs = cluster.compose('logs', '--no-color', '--no-log-prefix', 'timebook_1', 'timebook_2')
    commits = [line for line in logs.splitlines() if 'op=book ' in line and
               f"request_id={body['request_id']} " in line]
    expect('одна запись TimeBook о создании брони', len(commits), 1)
    expect('номер брони в журнале TimeBook', commits[0].split('booking_id=')[1].strip(),
           str(dropped[0]['body']['booking_id']))
    show(f"Журнал TimeBook: подтверждена бронь {dropped[0]['body']['booking_id']}")
    passed('первое подтверждение не доставлено')
    step(2, 2, 'Автоматический повтор и состояние БД')
    for line in client_messages:
        show(line)
    nodes = cluster.attempts(body)
    show(f"Попытки с исходным request_id: {nodes}")
    expect('две попытки на разных экземплярах', (len(nodes),set(nodes)), (2, {'timebook_1','timebook_2'}))
    expect('клиент получил прежнее подтверждение', result, dropped[0]['body'])
    show(f"Ответ клиента: бронь {result['booking_id']}, {result['status']}")
    cluster.check_booked(shard, 71, [(user, result)], free=1)
    passed('автоматический повтор не создал вторую бронь')
