"""Меню автоматических проверок TimeBook по тестплану."""

import argparse
import subprocess
import sys
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from services.tests import test_1_1
from services.tests.common import fresh_cluster, show


SCENARIOS = {"1.1": test_1_1}


def run_test(number):
    scenario = SCENARIOS[number]
    show(f"\nТЕСТ {number} — {scenario.TITLE}")
    try:
        with fresh_cluster() as cluster:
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


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--test", choices=SCENARIOS, help="Номер сценария тестплана")
    args = parser.parse_args()
    if args.test:
        return 0 if run_test(args.test) else 1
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
        if choice in SCENARIOS:
            run_test(choice)
        else:
            show("Выберите один из доступных тестов.")


if __name__ == "__main__":
    raise SystemExit(main())
