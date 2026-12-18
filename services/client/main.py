"""Интерактивный HTTP-клиент TimeBook."""
import argparse
import os
from getpass import getpass
from time import sleep
from uuid import uuid4

import httpx


MESSAGES = {
    'auth_service_unavailable': 'Вход и регистрация временно недоступны.',
    'auth_db_unavailable': 'Вход и регистрация временно недоступны. Попробуйте позже.',
    'login_taken': 'Логин уже занят. Выберите другой логин.',
    'invalid_credentials': 'Неверный логин или пароль.',
    'invalid_token': 'Сессия истекла или недействительна. Войдите снова.',
    'no_free_places': 'Свободных мест нет.',
    'already_booked': 'У вас уже есть бронь на этот слот.',
    'idempotency_conflict': 'Эта заявка уже использована для другого бронирования.',
    'missing_token': 'Сначала войдите в аккаунт.',
    'rate_limit_exceeded': 'Слишком много запросов. Повторите позже.',
    'reservation_expired': 'Срок резерва истёк.',
    'resource_not_found': 'Тренировка не найдена.',
    'slot_not_found': 'Слот не найден.',
    'timebook_unavailable': 'Бронирование временно недоступно.',
}

CHECK_BOOKING = 'Результат бронирования неизвестен. Проверьте последнюю заявку в пункте 4.'


def request(client, method, path, *, token=None, body=None):
    headers = {'Authorization': f'Bearer {token}'} if token else {}
    booking = method == 'POST' and path == '/api/bookings'
    for attempt in range(2 if booking else 1):
        try:
            response = client.request(method, path, headers=headers, json=body)
        except (httpx.TimeoutException, httpx.NetworkError, httpx.RemoteProtocolError) as exc:
            reason = 'Время ожидания ответа истекло.' if isinstance(exc, httpx.TimeoutException) else 'Не удалось получить ответ от сервиса.'
            print(reason)
            if booking and attempt == 0:
                print('Повторяем ту же заявку.')
                sleep(0.25 * 2**attempt)
                continue
            if booking:
                print(CHECK_BOOKING)
            return None
        except httpx.RequestError:
            print('Нет связи с сервисом.')
            if booking:
                print(CHECK_BOOKING)
            return None

        try:
            data = response.json()
        except ValueError:
            data = {}
        if not isinstance(data, dict):
            data = {}
        retryable = booking and (response.status_code == 504 or
                                 (response.status_code == 503 and data.get('retry_with_same_request_id') is True))
        if retryable and attempt == 0:
            print('Результат не получен. Повторяем ту же заявку.')
            sleep(0.25 * 2**attempt)
            continue
        if not response.is_success:
            detail = data.get('detail', data.get('code'))
            message = MESSAGES.get(detail) if isinstance(detail, str) else None
            if response.status_code == 422 and path.startswith('/api/auth/'):
                message = ('Проверьте введённые данные. Логин должен содержать от 3 до 64 символов '
                           '(латинские буквы, цифры, точка, дефис или подчёркивание), '
                           'пароль — от 8 до 128 символов.')
            print(f"\n{message or 'Не удалось выполнить запрос. Попробуйте позже.'}")
            if retryable:
                print(CHECK_BOOKING)
            return None
        return data


def choose_resource(client, token):
    catalog = request(client, 'GET', '/api/resources', token=token)
    if catalog is None:
        return None
    if catalog.get('partial'):
        print('Каталог неполный: часть тренировок временно недоступна.')
    resources = []
    for item in catalog.get('items', []):
        resource_id = item.get('resource_id', item.get('res_id'))
        if isinstance(resource_id, int):
            resources.append((resource_id, item.get('title') or 'Тренировка'))
    if not resources:
        print('Нет доступных тренировок.')
        return None
    print('\nТренировки')
    for number, (_, title) in enumerate(resources, start=1):
        print(f'{number}. {title}')
    number = choose_option('Выберите тренировку', range(1, len(resources) + 1))
    if number is not None:
        return resources[number - 1]
    return None


def choose_option(prompt, options):
    while True:
        value = input(f'{prompt} (0 или Enter — назад): ').strip()
        if not value or value == '0':
            return None
        try:
            selected = int(value)
            if selected in options:
                return selected
        except ValueError:
            pass
        print('Введите один из доступных номеров.')


def choose_booking(client, token):
    resource = choose_resource(client, token)
    if resource is None:
        return None
    resource_id, title = resource
    data = request(client, 'GET', f'/api/resources/{resource_id}/schedule', token=token)
    if data is None:
        return None
    print(f'\nТренировка — {title}')
    available = {}
    for number, slot in enumerate(data.get('slots', []), start=1):
        free_seats = slot['free_seats']
        capacity = slot['capacity']
        availability = f'свободных мест {free_seats}/{capacity}'
        if free_seats > 0:
            available[number] = slot['slot_id']
        else:
            availability += ' (нет мест)'
        print(f"{number}. {slot['date']} {slot['time']} — {availability}")
    if not available:
        print('Свободных слотов нет.')
        return None
    number = choose_option('Выберите свободный слот для бронирования', available)
    if number is None:
        return None
    return {'resource_id': resource_id, 'slot_id': available[number], 'request_id': str(uuid4())}


def menu(client):
    token = last_booking = None
    while True:
        print('\n1. Регистрация\n2. Вход\n3. Посмотреть расписание и забронировать\n'
              '4. Проверить последнюю заявку\n5. Выйти из аккаунта\n0. Закрыть')
        choice = input('Выберите действие: ').strip()
        if choice == '0':
            return
        if choice in ('1', '2'):
            action = 'register' if choice == '1' else 'login'
            body = {'login': input('Логин: '), 'password': getpass('Пароль: ')}
            data = request(client, 'POST', f'/api/auth/{action}', body=body)
            if not data or not data.get('access_token'):
                continue
            token = data['access_token']
            last_booking = None
            if choice == '1':
                print('Регистрация прошла успешно. Вы вошли в аккаунт.')
                continue
            print('Вход выполнен. Выберите тренировку для просмотра расписания.')
            choice = '3'
        if choice == '5':
            token = last_booking = None
        elif choice in ('3', '4'):
            if not token:
                print('Сначала войдите в аккаунт.')
                continue
            if choice == '4':
                if last_booking is None:
                    print('Ещё нет заявки.')
                    continue
            else:
                body = choose_booking(client, token)
                if body is None:
                    continue
                last_booking = body
            result = request(client, 'POST', '/api/bookings', token=token, body=last_booking)
            if result and result.get('status') in ('processing', 'pending'):
                print('Заявка обрабатывается. Проверить результат можно в пункте 4.')
            elif result and 'booking_id' in result:
                print('Бронь подтверждена.')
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
