"""Export the FastAPI OpenAPI schema to schema/openapi.json (the API contract).

This committed file is the SOURCE OF TRUTH for the API contract: the separate
frontend repo (bridgeleads-web) generates its TypeScript types from it via
`openapi-typescript`, and CI on both sides fails if either drifts.

Deterministic output (sorted keys + trailing newline) so re-running on unchanged
code produces a byte-identical file — that's what the CI staleness gate diffs.

  python scripts/export_openapi.py            # write schema/openapi.json
  python scripts/export_openapi.py --check     # exit 1 if a committed file is stale
  python scripts/export_openapi.py --public ../bridgeleads-web/lib/public-openapi.json

The PUBLIC API's spec (src/api/v1/openapi.py) is not committed here: this repo is public and
the API may not be on yet. The private frontend holds it; schema/public-openapi.sha256 is its
fingerprint, and each repo's CI fails when its side no longer matches.

WARNING: app.openapi() output is dependency-version-sensitive (FastAPI/Pydantic/
Starlette), so ALWAYS regenerate inside an env with the PINNED deps — otherwise CI
(which installs the requirements.txt pins) flags your commit STALE. From a clean
checkout:

  python -m venv .venv-schema
  .venv-schema/Scripts/pip install -r requirements.txt   # bin/pip on POSIX
  .venv-schema/Scripts/python scripts/export_openapi.py
"""
import argparse
import hashlib
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from main import app
from src.api.v1.openapi import public_openapi

_OUT = Path(__file__).resolve().parents[1] / "schema" / "openapi.json"
_PUBLIC_SHA = _OUT.with_name("public-openapi.sha256")


def _render(spec: dict) -> str:
    return json.dumps(spec, sort_keys=True, indent=2, ensure_ascii=False) + "\n"


def _stale(path: Path, rendered: str) -> bool:
    # read_text turns a Windows checkout's CRLF into LF, so it can't false-STALE.
    return not path.exists() or path.read_text(encoding="utf-8") != rendered


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--check", action="store_true",
                    help="exit 1 if a file in schema/ differs from the current app schema")
    ap.add_argument("--public", type=Path, metavar="OUT",
                    help="also write the public API's spec to OUT")
    args = ap.parse_args()

    rendered = _render(app.openapi())
    public = _render(public_openapi())
    public_sha = hashlib.sha256(public.encode()).hexdigest() + "\n"
    if args.check:
        stale = [p for p, text in ((_OUT, rendered), (_PUBLIC_SHA, public_sha)) if _stale(p, text)]
        for path in stale:
            print(f"STALE: schema/{path.name} is out of date. Run: python scripts/export_openapi.py")
        if stale:
            sys.exit(1)
        print("OK: schema/ is up to date.")
        return

    _OUT.parent.mkdir(parents=True, exist_ok=True)
    _OUT.write_text(rendered, encoding="utf-8", newline="\n")
    _PUBLIC_SHA.write_text(public_sha, encoding="utf-8", newline="\n")
    if args.public:
        args.public.write_text(public, encoding="utf-8", newline="\n")
    print(f"wrote {_OUT} ({len(rendered)} bytes, {len(app.openapi().get('paths', {}))} paths)")


if __name__ == "__main__":
    main()
