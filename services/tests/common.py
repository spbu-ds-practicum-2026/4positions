"""Общие средства сквозных проверок на отдельном Docker-стенде."""

import os
import shutil
import subprocess
import tempfile
import time
from collections import Counter
from contextlib import contextmanager
from pathlib import Path

from services.docker.scripts.check_local import call


ROOT = Path(__file__).resolve().parents[2]


class ScenarioFailed(Exception):
    """Фактический результат не соответствует тестплану."""


def show(message):
    print(message, flush=True)


def step(number, total, title):
    show(f"\n[{number}/{total}] {title.upper()}\n")


def expect(label, actual, expected):
    if actual != expected:
        raise ScenarioFailed(f"{label}. Ожидалось: {expected!r}, получено: {actual!r}")


def passed(label):
    show(f"Проверка: {label} — ПРОЙДЕНО")


class Cluster:
    def __init__(self, runtime):
        self.project = runtime.name
        self.config_path = runtime / "config.json"
        self.base_url = None
        self.env = {
            **os.environ,
            "TIMEBOOK_RUNTIME_DIR": "./" + runtime.relative_to(ROOT).as_posix(),
            "TIMEBOOK_GATEWAY_PORT": "0",
            "JWT_TTL_SECONDS": "1800",
            "RATE_LIMIT_PER_MINUTE": "120",
        }

    def compose(self, *args, timeout=30, stream=False):
        command = ["docker", "compose", "-f", str(ROOT / "compose.yaml"), "-p", self.project, *args]
        result = subprocess.run(
            command, cwd=ROOT, env=self.env, check=True, timeout=timeout,
            capture_output=not stream, text=True, encoding="utf-8", errors="replace",
        )
        return result.stdout.strip() if not stream else None

    def start(self):
        show(f"Поднимаем тестовый стенд {self.project}...")
        self.compose("up", "-d", "--build", "--wait", "--wait-timeout", "240", "api_gateway",
                     timeout=900, stream=True)
        address = self.compose("port", "api_gateway", "8000")
        self.base_url = f"http://{address}"
        show(f"Стенд готов. Адрес Gateway: {self.base_url}")

    def request(self, method, path, description, expected_status, *, body=None, token=None):
        show(f"Запрос: {description}")
        status, payload = call(self.base_url, method, path, body=body, token=token)
        if status != expected_status:
            show(f"Ответ: HTTP {status}")
            if isinstance(payload, dict):
                payload = {key: value for key, value in payload.items() if key != "access_token"}
            show(f"Данные ответа: {payload}")
        expect("код ответа", status, expected_status)
        return payload

    def sql(self, node, database, statement):
        return self.compose("exec", "-T", node, "psql", "-X", "-v", "ON_ERROR_STOP=1",
                            "-U", "timebook_user", "-d", database, "-Atc", statement)

    def wait_sql(self, node, database, statement, expected, timeout=30):
        deadline = time.monotonic() + timeout
        while True:
            actual = self.sql(node, database, statement)
            if actual == expected:
                return actual
            if time.monotonic() >= deadline:
                raise ScenarioFailed(f"{node}: ожидалось {expected!r}, получено {actual!r} "
                                     f"за {timeout} секунд")
            time.sleep(0.25)

    def read_log(self):
        logs = self.compose("logs", "--no-color", "--no-log-prefix", "timebook_1", "timebook_2")
        return Counter(
            line for line in logs.splitlines()
            if "op=read " in line or "op=read_fallback_master " in line
        )


@contextmanager
def fresh_cluster():
    """Создаёт свои тома, порт и конфигурацию на время сеанса тестирования."""
    runtime_root = ROOT / "runtime"
    runtime_root.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="timebook-test-", dir=runtime_root) as directory:
        runtime = Path(directory)
        cluster = Cluster(runtime)
        shutil.copyfile(ROOT / "services/docker/config.template.json", cluster.config_path)
        try:
            cluster.start()
            yield cluster
        finally:
            show("\nОстанавливаем тестовый стенд и освобождаем его тома.")
            cluster.compose("down", "--volumes", "--remove-orphans", timeout=120, stream=True)
