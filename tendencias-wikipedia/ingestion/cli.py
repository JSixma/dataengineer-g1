"""Linea de comandos de la ingesta.

Ejemplos (desde la raiz del repo, con el entorno de uv):

    uv run --env-file .env python -m ingestion.cli ingest --start 2026-11-22 --end 2026-11-28
    uv run --env-file .env python -m ingestion.cli ingest --start 2026-12-01 --end 2026-12-01 --source api
"""

from __future__ import annotations

import argparse
import json
import logging

from ingestion.pipeline import run_ingestion


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Ingesta de Wikipedia Pageviews a PostgreSQL")
    sub = parser.add_subparsers(dest="command", required=True)

    ingest = sub.add_parser("ingest", help="Carga un rango de dias en la capa raw")
    ingest.add_argument("--start", required=True, help="Fecha inicial YYYY-MM-DD")
    ingest.add_argument("--end", required=True, help="Fecha final YYYY-MM-DD (incluida)")
    ingest.add_argument("--project", default="es.wikipedia", help="Proyecto de Wikimedia")
    ingest.add_argument(
        "--source",
        choices=["auto", "api", "respaldo"],
        default="auto",
        help="auto usa el respaldo local si existe",
    )
    ingest.add_argument(
        "--force",
        action="store_true",
        help="Vuelve a cargar aunque el dia ya exista (queda duplicado en raw)",
    )
    return parser


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s - %(message)s",
    )
    args = build_parser().parse_args()

    if args.command == "ingest":
        summary = run_ingestion(
            args.start,
            args.end,
            project=args.project,
            source=args.source,
            force=args.force,
        )
        print(json.dumps(summary.as_dict(), indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
