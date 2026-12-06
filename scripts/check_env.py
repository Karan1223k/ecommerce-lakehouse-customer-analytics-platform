"""Check that the local tools this project needs are installed."""

import shutil
import subprocess
import sys

TOOLS = {
    "uv": ["uv", "--version"],
    "java": ["java", "-version"],
    "docker": ["docker", "--version"],
}


def main() -> int:
    ok = True
    print(f"python      {sys.version.split()[0]}")
    for name, cmd in TOOLS.items():
        if shutil.which(cmd[0]) is None:
            print(f"{name:<11} MISSING")
            ok = False
            continue
        out = subprocess.run(cmd, capture_output=True, text=True)
        line = (out.stdout or out.stderr).strip().splitlines()[0]
        print(f"{name:<11} {line}")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
