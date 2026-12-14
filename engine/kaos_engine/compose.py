"""Compose an app's parameters with the PLATFORM engine: what the compose-and-validate step runs.

    python -I -m kaos_engine.compose <override tokens> --run R --app A --project P --steps JSON --context-dir DIR

The engine's `kubecore` is put first on the path and imported from the engine directory (asserted), so
the result never depends on what else the image or the working directory holds: kaos-lib, which the
compose image installs to resolve the run's data, still ships a top-level `kubecore` alias. The
arguments are the compose step's own (kubecore/compose.py), passed through unchanged.

Exit codes: kubecore.compose's (0 composed, 1 a compose error), 2 bad invocation, 4 engine broken.
"""

from __future__ import annotations

import sys

from kaos_engine import engine_version
from kaos_engine.render import EXIT_ENGINE_BROKEN, EngineError, find_engine_dir, import_engine


def main(argv: list[str] | None = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    # `python -I` ignores PYTHONUNBUFFERED, so a piped stdout is block-buffered and would reach the log after the
    # `<task> FAILED:` line (stderr, flushed): the last line of the log, which the console shows, would be wrong.
    sys.stdout.reconfigure(line_buffering=True)
    try:
        engine = find_engine_dir(None)
        sys.path[:] = [str(engine)] + [p for p in sys.path if p not in ("", str(engine))]
        modules = import_engine(engine)
    except EngineError as exc:
        print(f"kaos-engine: {exc}", file=sys.stderr)
        return exc.code
    if "kubecore.compose" not in modules:
        print(f"kaos-engine: the engine at {engine} has no kubecore/compose.py", file=sys.stderr)
        return EXIT_ENGINE_BROKEN
    print(f"kaos-engine: version={engine_version()} engine={engine}", file=sys.stderr)
    modules["kubecore.compose"].main(argv)
    return 0


if __name__ == "__main__":
    sys.exit(main())
