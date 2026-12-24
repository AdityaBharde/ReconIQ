"""Build and render the verified synthetic demo with its Gold analytics."""
import os
from pathlib import Path
import subprocess
import sys

root = Path(__file__).resolve().parents[1]
env = dict(os.environ, PORTFOLIO_GOLD="true")
for script in ("run.py", "render.py"):
    subprocess.run([sys.executable, str(root / "portfolio" / script)], cwd=root, env=env, check=True)
print(root / "work" / "portfolio" / "site" / "index.html")
