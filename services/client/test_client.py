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
                    with redirect_stdout(StringIO()):
                        result = main.request(client, 'POST', '/api/bookings', token='session', body=body)
                self.assertEqual(attempts, [body, body])
                self.assertEqual(saved, {'original': 41})
                self.assertEqual(result, {'booking_id': 41})

    def test_login_opens_schedule(self):
        paths = []

        def gateway(request):
            paths.append(request.url.path)
            if request.url.path == '/api/auth/login':
                return httpx.Response(200, json={'access_token': 'session'})
            self.assertEqual(request.headers['Authorization'], 'Bearer session')
            if request.url.path == '/api/resources':
                return httpx.Response(200, json={'items': [{'resource_id': 7}]})
            slot = {'slot_id': 70, 'date': '2026-12-01', 'time': '10:00', 'capacity': 2, 'free_seats': 1}
            return httpx.Response(200, json={'slots': [slot]})

        output = StringIO()
        with httpx.Client(base_url='http://gateway', transport=httpx.MockTransport(gateway)) as client:
            with patch('builtins.input', side_effect=['2', 'demo', '7', '0']), \
                    patch.object(main, 'getpass', return_value='password'), redirect_stdout(output):
                main.menu(client)
        self.assertEqual(paths, ['/api/auth/login', '/api/resources', '/api/resources/7/schedule'])
        self.assertIn('Слот 70', output.getvalue())
