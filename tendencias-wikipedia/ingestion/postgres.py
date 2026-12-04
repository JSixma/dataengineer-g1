"""Persistencia en PostgreSQL: capa Bronze (tabla raw.pageviews_top).

La tabla guarda una fila por proyecto + dia con el JSON completo de la API.
Es append-only: un trigger en la base impide UPDATE y DELETE.
"""

from __future__ import annotations

import logging
from datetime import date

import psycopg2
from psycopg2.extras import Json

from ingestion.config import Settings

logger = logging.getLogger(__name__)


def connect(settings: Settings):
    """Abre una conexion nueva. El llamador es responsable de cerrarla."""
    return psycopg2.connect(
        host=settings.db_host,
        port=settings.db_port,
        dbname=settings.db_name,
        user=settings.db_user,
        password=settings.db_password,
    )


def already_loaded(conn, project: str, day: date) -> bool:
    """True si ese proyecto + dia ya esta en Bronze (evita duplicados)."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT 1
            FROM raw.pageviews_top
            WHERE project = %s AND request_date = %s
            LIMIT 1
            """,
            (project, day),
        )
        return cur.fetchone() is not None


def insert_pageviews(
    conn,
    *,
    project: str,
    day: date,
    payload: dict,
    source: str,
    batch_id: str,
) -> None:
    """Inserta una respuesta cruda. No transforma ni valida columnas."""
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO raw.pageviews_top
                (project, request_date, payload, source, batch_id)
            VALUES (%s, %s, %s, %s, %s)
            """,
            (project, day, Json(payload), source, batch_id),
        )


def count_rows(conn) -> int:
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM raw.pageviews_top")
        return int(cur.fetchone()[0])
