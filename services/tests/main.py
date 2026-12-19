"""Console demonstration of the numbered TimeBook test plan."""
import argparse
import importlib
import subprocess
import sys
from contextlib import ExitStack
from pathlib import Path

if __package__ in (None, ''):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from services.tests.common import fresh_cluster, show

NUMBERS = ('1.1','1.2','2.1','2.2','2.3','2.4','2.5','3.1','4.1','4.2','4.3','4.4','4.5','4.6','5.1')
SCENARIOS = {number: importlib.import_module('services.tests.test_' + number.replace('.', '_'))
             for number in NUMBERS}


def run_test(number, cluster):
    scenario = SCENARIOS[number]
    show(f'\nТЕСТ {number} — {scenario.TITLE}')
    try:
        scenario.run(cluster)
    except KeyboardInterrupt:
        show(f'\nИТОГ ТЕСТА {number}: ПРЕРВАН')
        return False
    except Exception as exc:
        show(f'\nИТОГ ТЕСТА {number}: НЕ ПРОЙДЕН')
        show(f'Причина: {exc}')
        if isinstance(exc, subprocess.CalledProcessError) and exc.stderr:
            show(exc.stderr.strip())
        return False
    show(f'\nИТОГ ТЕСТА {number}: ПРОЙДЕН')
    return True


class Session:
    def __init__(self, *, no_cache=False):
        self.stack = ExitStack()
        self.cluster = None
        self.no_cache = no_cache

    def close(self):
        self.stack.close()
        self.cluster = None

    def run(self, number):
        isolated = number == '5.1'
        if isolated:
            self.close()
        if self.cluster is None:
            self.cluster = self.stack.enter_context(fresh_cluster(no_cache=self.no_cache))
            self.no_cache = False
        result = run_test(number, self.cluster)
        if not result or isolated:
            self.close()
        return result

    def run_all(self):
        results = {number: self.run(number) for number in SCENARIOS}
        show('\nИТОГИ ТЕСТИРОВАНИЯ')
        for number, result in results.items():
            show(f'{number}. {SCENARIOS[number].TITLE} — {"ПРОЙДЕН" if result else "НЕ ПРОЙДЕН"}')
        return all(results.values())


def menu(session):
    while True:
        show('\n=== TimeBook | Тестирование ===\n')
        for number, scenario in SCENARIOS.items():
            show(f'{number}. {scenario.TITLE}')
        show('A. Все тесты\n0. Выход')
        try:
            choice = input('Выберите тест: ').strip().lower()
        except (KeyboardInterrupt, EOFError):
            return 0
        if choice == '0':
            return 0
        if choice == 'a':
            session.run_all()
        elif choice in SCENARIOS:
            session.run(choice)
        else:
            show('Выберите один из доступных тестов.')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    options = parser.add_mutually_exclusive_group()
    options.add_argument('--test', nargs='+', choices=SCENARIOS, help='Номера сценариев тестплана')
    options.add_argument('--all', action='store_true', help='Выполнить все сценарии')
    parser.add_argument('--no-cache', action='store_true', help='Заново собрать образы первого стенда без кеша Docker')
    args = parser.parse_args()
    session = Session(no_cache=args.no_cache)
    try:
        if args.all:
            return 0 if session.run_all() else 1
        if args.test:
            results = [session.run(number) for number in args.test]
            return 0 if all(results) else 1
        return menu(session)
    except KeyboardInterrupt:
        return 1
    except Exception as exc:
        show(f'Ошибка тестового стенда: {exc}')
        if isinstance(exc, subprocess.CalledProcessError) and exc.stderr:
            show(exc.stderr.strip())
        return 1
    finally:
        session.close()


if __name__ == '__main__':
    raise SystemExit(main())
