"""Меню автоматических проверок TimeBook по тестплану."""

import argparse
import subprocess
import sys
from contextlib import ExitStack
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from services.tests import test_1_1
from services.tests.common import fresh_cluster, show


SCENARIOS = {"1.1": test_1_1}


def run_test(number, cluster):
    scenario = SCENARIOS[number]
    show(f"\nТЕСТ {number} — {scenario.TITLE}")
    try:
        scenario.run(cluster)
    except KeyboardInterrupt:
        show(f"\nИТОГ ТЕСТА {number}: ПРЕРВАН")
        return False
    except Exception as exc:
        show(f"\nИТОГ ТЕСТА {number}: НЕ ПРОЙДЕН")
        show(f"Причина: {exc}")
        if isinstance(exc, subprocess.CalledProcessError) and exc.stderr:
            show(exc.stderr.strip())
        return False
    show(f"\nИТОГ ТЕСТА {number}: ПРОЙДЕН")
    return True


def menu():
    with ExitStack() as resources:
        cluster = None
        while True:
            show("\n=== TimeBook | Тестирование ===\n")
            for number, scenario in SCENARIOS.items():
                show(f"{number}. {scenario.TITLE}")
            show("0. Выход")
            try:
                choice = input("Выберите тест: ").strip()
            except (KeyboardInterrupt, EOFError):
                return 0
            if choice == "0":
                return 0
            if choice not in SCENARIOS:
                show("Выберите один из доступных тестов.")
                continue
            if cluster is None:
                cluster = resources.enter_context(fresh_cluster())
            run_test(choice, cluster)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--test", choices=SCENARIOS, help="Номер сценария тестплана")
    args = parser.parse_args()
    try:
        if args.test:
            with fresh_cluster() as cluster:
                return 0 if run_test(args.test, cluster) else 1
        return menu()
    except KeyboardInterrupt:
        return 1
    except Exception as exc:
        show(f"Ошибка тестового стенда: {exc}")
        if isinstance(exc, subprocess.CalledProcessError) and exc.stderr:
            show(exc.stderr.strip())
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
