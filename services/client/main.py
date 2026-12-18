"""Интерактивный HTTP-клиент TimeBook."""
import argparse
import os
from getpass import getpass
from time import sleep
from uuid import uuid4

import httpx


MESSAGES = {
    'auth_service_unavailable':'Сервис входа и регистрации временно недоступен.',
    'auth_db_unavailable': 'База пользователей временно недоступна. Проверьте подключение Auth Service к PostgreSQL.',
    'login_taken': 'Логин уже занят. Выберите другой логин.',
    'invalid_credentials': 'Неверный логин или пароль.',
    'invalid_token': 'Сессия истекла или недействительна. Войдите снова.',
    'no_free_places': 'Свободных мест нет.',
    'already_booked': 'У вас уже есть бронь на этот слот.',
    'idempotency_conflict': 'Этот идентификатор заявки уже использован для других данных.',
    'missing_token': 'Сначала войдите в аккаунт.',
    'rate_limit_exceeded': 'Слишком много запросов. Повторите позже.',
    'reservation_expired': 'Срок резерва истёк.',
    'resource_not_found': 'Тренировка не найдена.',
    'slot_not_found': 'Слот не найден.',
    'timebook_unavailable': 'Бронирование временно недоступно.',
}


def request(client, method, path, *, token=None, body=None):
    headers = {'Authorization': f'Bearer {token}'} if token else {}
    booking = method == 'POST' and path == '/api/bookings'
    for attempt in range(2 if booking else 1):
        try:
            response = client.request(method, path, headers=headers, json=body)
        except (httpx.TimeoutException, httpx.NetworkError, httpx.RemoteProtocolError) as exc:
            reason = 'Время ожидания ответа истекло.' if isinstance(exc, httpx.TimeoutException) else 'Не удалось получить ответ от API Gateway.'
            print(reason)
            if booking and attempt == 0:
                print('Повторяем заявку с исходным request_id.')
                sleep(0.25 * 2**attempt)
                continue
            if booking:
                print('Результат бронирования неизвестен. Проверьте последнюю заявку в пункте 5.')
            return None
        except httpx.RequestError:
            print('Нет связи с API Gateway.')
            return None

        try:
            data = response.json()
        except ValueError:
            data = {}
        if not isinstance(data, dict):
            data = {}
        if booking and attempt == 0 and (response.status_code == 504 or
                (response.status_code == 503 and data.get('retry_with_same_request_id') is True)):
            print('Результат не получен. Повторяем заявку с исходным request_id.')
            sleep(0.25 * 2**attempt)
            continue
        if not response.is_success:
            detail = data.get('detail', data.get('code'))
            if isinstance(detail, list):
                detail = ' '.join(str(error.get('msg', '')) for error in detail if isinstance(error, dict))
            message = MESSAGES.get(detail, detail) if isinstance(detail, str) else None
            print(f"\n{message or 'Не удалось выполнить запрос.'}\nКод ответа: HTTP {response.status_code}.")
            return None
        return data


def choose_resource(client, token):
    catalog = request(client, 'GET', '/api/resources', token=token)
    if catalog is None:
        return None
    if catalog.get('partial'):
        print('Каталог неполный: часть тренировок временно недоступна.')
    resources = set()
    for item in catalog.get('items', []):
        resource_id = item.get('resource_id', item.get('res_id'))
        if isinstance(resource_id, int):
            resources.add(resource_id)
            print(f"{resource_id}: {item.get('title', 'Тренировка')} {item.get('date', '')} {item.get('time', '')}")
    if not resources:
        print('Нет доступных тренировок.')
        return None
    return choose_id('Номер тренировки', resources)


def choose_id(prompt, options):
    while True:
        value = input(f'{prompt} (Enter — назад): ').strip()
        if not value:
            return None
        try:
            selected = int(value)
            if selected in options:
                return selected
        except ValueError:
            pass
        print('Введите один из доступных номеров.')


def choose_booking(client, token, book):
    resource_id = choose_resource(client, token)
    if resource_id is None:
        return None
    data = request(client, 'GET', f'/api/resources/{resource_id}/schedule', token=token)
    if data is None:
        return None
    available = set()
    for slot in data.get('slots', []):
        print(f"Слот {slot['slot_id']} | {slot['date']} {slot['time']} | "
              f"свободно {slot['free_seats']} из {slot['capacity']}")
        if slot['free_seats'] > 0:
            available.add(slot['slot_id'])
    if not available:
        print('Свободных слотов нет.')
    elif book:
        slot_id = choose_id('Номер свободного слота для бронирования', available)
        if slot_id is not None:
            return {'resource_id': resource_id, 'slot_id': slot_id, 'request_id': str(uuid4())}
    return None


def menu(client):
    token = last_booking = None
    while True:
        print('\n1. Регистрация\n2. Вход\n3. Расписание\n4. Забронировать\n'
              '5. Проверить последнюю заявку\n6. Выйти из аккаунта\n0. Закрыть')
        choice = input('Выберите действие: ').strip()
        if choice == '0':
            return
        if choice in ('1', '2'):
            action = 'register' if choice == '1' else 'login'
            body = {'login': input('Логин: '), 'password': getpass('Пароль: ')}
            data = request(client, 'POST', f'/api/auth/{action}', body=body)
            if data and data.get('access_token'):
                token = data['access_token']
                last_booking = None
                if choice == '1':
                    print('Регистрация прошла успешно. Вы вошли в аккаунт.')
                else:
                    print('Вход выполнен. Выберите тренировку для просмотра расписания.')
                    choose_booking(client, token, book=False)
        elif choice == '6':
            token = last_booking = None
        elif choice in ('3', '4', '5'):
            if not token:
                print('Сначала войдите в аккаунт.')
                continue
            if choice == '5':
                if last_booking is None:
                    print('Ещё нет заявки.')
                    continue
            else:
                body = choose_booking(client, token, book=choice == '4')
                if body is None:
                    continue
                last_booking = body
            print(f"Заявка {last_booking['request_id']}")
            result = request(client, 'POST', '/api/bookings', token=token, body=last_booking)
            if result and 'booking_id' in result:
                print(f"Бронь подтверждена. Номер {result['booking_id']}.")
            elif result and result.get('status') in ('processing', 'pending'):
                print('Запрос обрабатывается. Проверить результат можно в пункте 5.')
        else:
            print('Неизвестный пункт.')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--url', default=os.getenv('GATEWAY_URL', 'http://127.0.0.1:8000'),
                        help='Адрес API Gateway')
    args = parser.parse_args()
    with httpx.Client(base_url=args.url, timeout=15, trust_env=False) as client:
        try:
            menu(client)
        except (KeyboardInterrupt, EOFError):
            print('\nВыход.')


if __name__ == '__main__':
    main()
