"""Configuracion central del proyecto.

Todo se lee de variables de entorno para no guardar credenciales en el codigo.
Copia .env.example a .env y ejecuta con `uv run --env-file .env ...`.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path

API_URL = (
    "https://wikimedia.org/api/rest_v1/metrics/pageviews/top/"
    "{project}/all-access/{year}/{month:02d}/{day:02d}"
)
SOURCE_DATE = date(2015, 7, 1)  # primer dia con datos en Wikimedia Pageviews
DEFAULT_PROJECT = "es.wikipedia"
DEFAULT_BACKUP_DIR = Path("data/respaldo")


@dataclass(frozen=True)
class Settings:
    user_agent: str
    db_host: str
    db_port: int
    db_name: str
    db_user: str
    db_password: str
    timeout_s: int
    min_articles_per_day: int
    backup_dir: Path

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            user_agent=os.getenv(
                "WIKIMEDIA_USER_AGENT",
                "tendencias-wikipedia/1.0 (treibal666@gmail.com)",
            ),
            db_host=os.getenv("POSTGRES_HOST", "localhost"),
            db_port=int(os.getenv("POSTGRES_PORT", "5432")),
            db_name=os.getenv("POSTGRES_DB", "wikipedia"),
            db_user=os.getenv("POSTGRES_USER", "airflow"),
            db_password=os.getenv("POSTGRES_PASSWORD", "airflow"),
            timeout_s=int(os.getenv("WIKITRENDS_TIMEOUT_S", "30")),
            min_articles_per_day=int(
                os.getenv("WIKITRENDS_MIN_ARTICLES_PER_DAY", "900")
            ),
            backup_dir=Path(os.getenv("WIKITRENDS_BACKUP_DIR", DEFAULT_BACKUP_DIR)),
        )


def parse_date(value: str | date) -> date:
    return value if isinstance(value, date) else date.fromisoformat(value)


def date_range(start: str | date, end: str | date):
    """Genera cada dia del rango, ambos incluidos."""
    current, last = parse_date(start), parse_date(end)
    if current > last:
        raise ValueError(f"start_date ({current}) no puede ser mayor que end_date ({last})")
    while current <= last:
        yield current
        current += timedelta(days=1)


def backup_path(project: str, day: date, backup_dir: Path | None = None) -> Path:
    root = backup_dir or DEFAULT_BACKUP_DIR
    return root / project.replace(".", "_") / f"{day.isoformat()}.json"
