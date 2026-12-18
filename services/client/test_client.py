import json
import unittest
from contextlib import redirect_stdout
from io import StringIO
from unittest.mock import patch

import httpx

from services.client import main


class ClientTests(unittest.TestCase):
    def test_booking_committed_before_response_lost(self):
        body = {'resource_id': 7, 'slot_id': 70, 'request_id': 'original'}
        for error in (httpx.ReadTimeout, httpx.ReadError, httpx.RemoteProtocolError):
            with self.subTest(error=error):
                attempts = []
                saved = {}

                def gateway(request):
                    self.assertEqual(request.url.path, '/api/bookings')
                    self.assertEqual(request.headers['Authorization'], 'Bearer session')
                    received = json.loads(request.content)
                    attempts.append(received)
                    booking_id = saved.setdefault(received['request_id'], len(saved) + 41)
                    if len(attempts) == 1:
                        raise error('Response lost after commit', request=request)
                    return httpx.Response(201, json={'booking_id': booking_id})

                with httpx.Client(base_url='http://gateway', transport=httpx.MockTransport(gateway)) as client:
                    output = StringIO()
                    with redirect_stdout(output):
                        result = main.request(client, 'POST', '/api/bookings', token='session', body=body)
                self.assertEqual(attempts, [body, body])
                self.assertEqual(saved, {'original': 41})
                self.assertEqual(result, {'booking_id': 41})
                self.assertNotIn('request_id', output.getvalue())

    def test_login_opens_schedule(self):
        paths = []

        def gateway(request):
            paths.append(request.url.path)
            if request.url.path == '/api/auth/login':
                return httpx.Response(200, json={'access_token': 'session'})
            self.assertEqual(request.headers['Authorization'], 'Bearer session')
            if request.url.path == '/api/resources':
                return httpx.Response(200, json={'items': [{'resource_id': 7, 'title': 'Pilates'}]})
            slot = {'slot_id': 70, 'date': '2026-12-01', 'time': '10:00', 'capacity': 2, 'free_seats': 1}
            return httpx.Response(200, json={'slots': [slot]})

        output = StringIO()
        with httpx.Client(base_url='http://gateway', transport=httpx.MockTransport(gateway)) as client:
            with patch('builtins.input', side_effect=['2', 'demo', '1', '0', '0']), \
                    patch.object(main, 'getpass', return_value='password'), redirect_stdout(output):
                main.menu(client)
        self.assertEqual(paths, ['/api/auth/login', '/api/resources', '/api/resources/7/schedule'])
        self.assertIn('Тренировка — Pilates', output.getvalue())
        self.assertIn('свободных мест 1/2', output.getvalue())
        self.assertNotIn('70', output.getvalue())

    def test_booking_from_numbered_schedule_and_repeat(self):
        requests = []
        bookings = []
        resources = [{'res_id': 90001, 'title': 'Yoga'}, {'res_id': 90002, 'title': 'Pilates'}]
        slots = [
            {'slot_id': 99001, 'date': '2026-12-20', 'time': '19:00-20:00', 'capacity': 10, 'free_seats': 0},
            {'slot_id': 99002, 'date': '2026-12-20', 'time': '20:00-21:00', 'capacity': 10, 'free_seats': 10},
        ]

        def gateway(request):
            requests.append(request.url.path)
            if request.url.path == '/api/auth/register':
                return httpx.Response(201, json={'user_id': 77661, 'access_token': 'session'})
            self.assertEqual(request.headers['Authorization'], 'Bearer session')
            if request.url.path == '/api/resources':
                return httpx.Response(200, json={'items': resources})
            if request.url.path == '/api/resources/90002/schedule':
                return httpx.Response(200, json={'slots': slots})
            self.assertEqual(request.url.path, '/api/bookings')
            bookings.append(json.loads(request.content))
            return httpx.Response(201, json={'booking_id': 88001, 'status': 'confirmed'})

        output = StringIO()
        with httpx.Client(base_url='http://gateway', transport=httpx.MockTransport(gateway)) as client:
            with patch('builtins.input', side_effect=['1', 'demo', '3', '2', '1', '99', '2', '3', '2', '', '4', '0']), \
                    patch.object(main, 'getpass', return_value='password'), redirect_stdout(output):
                main.menu(client)

        self.assertEqual(requests, ['/api/auth/register', '/api/resources', '/api/resources/90002/schedule',
                                    '/api/bookings', '/api/resources', '/api/resources/90002/schedule', '/api/bookings'])
        self.assertEqual(bookings[0]['resource_id'], 90002)
        self.assertEqual(bookings[0]['slot_id'], 99002)
        self.assertEqual(bookings[0], bookings[1])
        shown = output.getvalue()
        self.assertIn('2. Pilates', shown)
        self.assertIn('1. 2026-12-20 19:00-20:00 — свободных мест 0/10 (нет мест)', shown)
        self.assertIn('2. 2026-12-20 20:00-21:00 — свободных мест 10/10', shown)
        self.assertEqual(shown.count('Бронь подтверждена.'), 2)
        for technical in ('90001', '90002', '99001', '99002', '88001', '77661',
                          'session', bookings[0]['request_id']):
            self.assertNotIn(technical, shown)

    def test_error_does_not_expose_technical_details(self):
        output = StringIO()
        response = httpx.Response(422, json={'detail': [{'msg': 'slot_id: invalid value 99001'}]})
        with httpx.Client(base_url='http://gateway', transport=httpx.MockTransport(lambda request: response)) as client:
            with redirect_stdout(output):
                self.assertIsNone(main.request(client, 'POST', '/api/bookings'))
        self.assertIn('Не удалось выполнить запрос.', output.getvalue())
        for technical in ('slot_id', '99001', '422', 'HTTP'):
            self.assertNotIn(technical, output.getvalue())
