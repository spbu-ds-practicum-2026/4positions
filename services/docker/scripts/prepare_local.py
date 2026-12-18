"""Prepare the local cluster file once; never overwrite active failover state."""
from pathlib import Path
import shutil

ROOT = Path(__file__).resolve().parents[3]
runtime = ROOT / "runtime"
runtime.mkdir(exist_ok=True)
target = runtime / "config.json"
if not target.exists():
    if any(runtime.glob("fenced-*")) or any(runtime.glob("promoted-*")):
        raise SystemExit("Failover markers exist but config.json is missing. Recover the configuration first.")
    shutil.copyfile(ROOT / "services/docker/config.template.json", target)
print(f"Cluster config: {target}")
