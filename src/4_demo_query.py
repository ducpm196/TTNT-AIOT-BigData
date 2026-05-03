"""Interactive demo: query Cassandra ``recommendations`` and print an ASCII table."""

from __future__ import annotations

import logging
import shutil
import sys
from pathlib import Path
from typing import Sequence

_ROOT = Path(__file__).resolve().parent.parent
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from src import config

logging.basicConfig(level=logging.WARNING)
logger = logging.getLogger(__name__)


def terminal_width(fallback: int = 80) -> int:
    """Best-effort terminal width for table rendering.

    Args:
        fallback: Width if detection fails.

    Returns:
        int: Character columns available.
    """
    try:
        w = shutil.get_terminal_size().columns
        return max(40, min(w, 200))
    except OSError:
        return fallback


def render_ascii_table(headers: Sequence[str], rows: Sequence[Sequence[str]]) -> str:
    """Render a simple ASCII table with borders.

    Args:
        headers: Column titles.
        rows: Body rows (each row same length as headers).

    Returns:
        str: Multi-line table string.
    """
    cols = len(headers)
    data = [list(headers)] + [list(r) for r in rows]
    widths = [max(len(str(row[i])) for row in data) for i in range(cols)]

    def fmt_row(cells: Sequence[str]) -> str:
        inner = " | ".join(str(cells[i]).ljust(widths[i]) for i in range(cols))
        return f"| {inner} |"

    sep = "|" + "|".join("-" * (w + 2) for w in widths) + "|"
    out_lines = [sep, fmt_row(headers), sep]
    for r in rows:
        out_lines.append(fmt_row([str(x) for x in r]))
    out_lines.append(sep)
    return "\n".join(out_lines)


def fetch_recommendations(user_id: str) -> tuple[list[str], bool]:
    """Load recommended_items for one user from Cassandra.

    Args:
        user_id: Primary key in ``recommendations``.

    Returns:
        tuple[list[str], bool]: (items list, found flag).

    Raises:
        RuntimeError: On driver/network failures.
    """
    try:
        cluster = config.cassandra_cluster_factory()
        session = cluster.connect(config.CASSANDRA_KEYSPACE)
    except Exception as exc:
        logger.exception("Cassandra connect failed")
        raise RuntimeError("Could not connect to Cassandra") from exc

    try:
        row = session.execute(
            f"SELECT recommended_items FROM {config.CASSANDRA_TABLE_RECOMMENDATIONS} "
            "WHERE user_id = %s",
            (user_id,),
        ).one()
        if row is None or row.recommended_items is None:
            return [], False
        items = list(row.recommended_items)
        return items, True
    finally:
        cluster.shutdown()


def prompt_user_id() -> str:
    """Read non-empty user id from stdin.

    When stdin is not a TTY (e.g. ``echo id | python ...``), the first non-empty line is used.

    Returns:
        str: Trimmed user id.

    Raises:
        SystemExit: If non-interactive stdin yields no user id.
    """
    if not sys.stdin.isatty():
        line = sys.stdin.readline()
        raw = (line or "").strip()
        if raw:
            return raw
        print("Error: piped/non-interactive mode requires a user id on stdin.", file=sys.stderr)
        raise SystemExit(2)

    while True:
        raw = input("Enter User ID: ").strip()
        if raw:
            return raw
        print("Please enter a non-empty user id.")


def main() -> None:
    """Prompt for user id and print Top 5 (or fewer) recommendations."""
    user_id = prompt_user_id()
    try:
        items, found = fetch_recommendations(user_id)
    except RuntimeError as exc:
        print(f"Error: {exc}")
        sys.exit(1)

    width = terminal_width()
    print()
    if not found:
        print(f"No recommendations stored for user_id={user_id!r}.")
        print("Run streaming (and producer) first, or pick another user id.")
        return

    display = items[:5]
    headers = ["#", "parent_asin (recommended)"]
    body = [[str(i + 1), asin] for i, asin in enumerate(display)]
    table = render_ascii_table(headers, body)
    title = f" Top recommendations for user_id={user_id} "
    pad = max(0, (width - len(title)) // 2)
    print(" " * pad + title)
    print(table)
    print()


if __name__ == "__main__":
    main()
