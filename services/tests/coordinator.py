"""Run the existing failover and rejoin scripts against the private project."""
import argparse
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / 'services/docker/scripts'))

import failover_manager
import rejoin_replica
from services.tests.common import Cluster, ScopedDocker


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('runtime', type=Path)
    parser.add_argument('--rejoin')
    args = parser.parse_args()
    cluster = Cluster(args.runtime)
    docker = ScopedDocker(cluster)
    if args.rejoin:
        # Inject the isolated paths and Docker adapter in this test process only.
        rejoin_replica.RUNTIME = args.runtime
        rejoin_replica.Docker = lambda: docker
        rejoin_replica.rejoin(args.rejoin)
    else:
        failover_manager.monitor(cluster.config_path, docker, interval=0.5, threshold=2)


if __name__ == '__main__':
    main()
