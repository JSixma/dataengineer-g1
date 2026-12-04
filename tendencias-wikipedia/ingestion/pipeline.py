"""Orquestacion de la ingesta: recorre un rango de dias y carga Bronze.

Se puede usar desde la linea de comandos (sin Airflow) o desde el DAG.
La logica es la misma: por cada dia, si ya existe se salta; si no,
lee el respaldo local o llama a la API y guarda el JSON tal cual llego.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import date, datetime, timezone

from ingestion import postgres
from ingestion.config import Settings, backup_path, date_range, parse_date
from ingestion.wikimedia import (
    NoDataError,
    read_backup,
    fetch_top,
    validate_payload,
)

logger = logging.getLogger(__name__)


@dataclass
class IngestionSummary:
    requested: int = 0
    inserted: int = 0
    skipped: int = 0
    no_data: int = 0
    failed: int = 0
    sources: dict[str, int] = field(default_factory=dict)

    def as_dict(self) -> dict[str, object]:
        return {
            "requested": self.requested,
            "inserted": self.inserted,
            "skipped": self.skipped,
            "no_data": self.no_data,
            "failed": self.failed,
            "sources": dict(self.sources),
        }


def _batch_id() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def _choose_source(project: str, day: date, mode: str, settings: Settings) -> str:
    """auto = usa el respaldo si existe; si no, llama a la API."""
    if mode in ("api", "respaldo"):
        return mode
    return "respaldo" if backup_path(project, day, settings.backup_dir).exists() else "api"


def run_ingestion(
    start: str | date,
    end: str | date,
    *,
    project: str = "es.wikipedia",
    source: str = "auto",
    force: bool = False,
    settings: Settings | None = None,
) -> IngestionSummary:
    settings = settings or Settings.from_env()
    batch = _batch_id()
    summary = IngestionSummary()

    conn = postgres.connect(settings)
    try:
        for day in date_range(start, end):
            summary.requested += 1

            if not force and postgres.already_loaded(conn, project, day):
                logger.info("%s %s ya estaba cargado; se salta", project, day)
                summary.skipped += 1
                continue

            chosen = _choose_source(project, day, source, settings)
            try:
                if chosen == "respaldo":
                    payload = read_backup(
                        project, day, backup_dir=settings.backup_dir, settings=settings
                    )
                else:
                    payload = fetch_top(project, day, settings=settings)
                    validate_payload(payload, project, day, settings)
            except NoDataError:
                logger.warning("%s %s no tiene datos (404)", project, day)
                summary.no_data += 1
                continue
            except FileNotFoundError:
                logger.error("%s %s: no hay respaldo y la API no se consulto", project, day)
                summary.failed += 1
                continue

            postgres.insert_pageviews(
                conn,
                project=project,
                day=day,
                payload=payload,
                source=chosen,
                batch_id=batch,
            )
            conn.commit()
            summary.inserted += 1
            summary.sources[chosen] = summary.sources.get(chosen, 0) + 1
            logger.info("%s %s cargado desde %s", project, day, chosen)

        logger.info("Ingesta terminada: %s", summary.as_dict())
        return summary
    finally:
        conn.close()
