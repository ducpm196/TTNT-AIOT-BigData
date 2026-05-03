"""Smoke-test winutils on Windows (Spark ML save / Hadoop FS chmod simulation).

Run from project root with venv activated:
    python scripts/verify_winutils.py

Exit 0 if ``winutils`` starts and runs ``ls`` on the project directory.
Exit nonzero if the binary is missing, crashes (often missing VC++ runtime),
or fails — same class of failure as ``PipelineModel.save`` on Windows.
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

_ROOT = Path(__file__).resolve().parent.parent
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from src import config  # noqa: E402


def main() -> int:
    config.prepare_local_spark_environment(_ROOT)

    if os.name != "nt":
        print("verify_winutils: skipped (not Windows).")
        return 0

    winutils = _ROOT / ".hadoop_home" / "bin" / "winutils.exe"
    if not winutils.is_file():
        print(f"verify_winutils: missing {winutils}", file=sys.stderr)
        return 1

    # Same entry point Hadoop uses for local permission checks.
    r = subprocess.run(
        [str(winutils), "ls", str(_ROOT)],
        capture_output=True,
        text=True,
        timeout=30,
    )
    if r.returncode != 0:
        code = r.returncode
        print(f"verify_winutils: winutils failed (exit code {code})", file=sys.stderr)
        # Windows: negative subprocess codes often surface unsigned (e.g. 3221225781 == 0xC0000135).
        if code in (-1073741515, 3221225781) or (code & 0xFFFFFFFF) == 0xC0000135:
            print(
                "  Likely: winutils could not start (missing DLL). MSVC x64 alone may not fix this — "
                "try copying full Hadoop bin/ (winutils + dlls), run Dependencies on winutils.exe, "
                "or use WSL2/Linux for Spark (see README section 5).",
                file=sys.stderr,
            )
        if r.stdout:
            print(r.stdout, file=sys.stderr)
        if r.stderr:
            print(r.stderr, file=sys.stderr)
        return 1

    print(f"verify_winutils: OK ({winutils})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
