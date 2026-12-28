"""EnergoSbyt lab 2: read-only API over ClickHouse Distributed tables."""

from datetime import date
import re

from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from database import get_client

app = FastAPI(title="EnergoSbyt API")
MAX_UINT64 = 2**64 - 1
DATE_RE = re.compile(r"\d{4}-\d{2}-\d{2}\Z")


def error(message: str, status: int = 400):
    raise HTTPException(status_code=status, detail=message)


@app.exception_handler(HTTPException)
async def handle_http_error(request: Request, exc: HTTPException):
    return JSONResponse(status_code=exc.status_code, content={"message": str(exc.detail)})


@app.exception_handler(RequestValidationError)
async def handle_validation_error(request: Request, exc: RequestValidationError):
    return JSONResponse(status_code=400, content={"message": "invalid request"})


def positive_id(value: int) -> int:
    if not 1 <= value <= MAX_UINT64:
        error("Not found", 404)
    return value


def parse_date(value: str | None, field: str) -> date:
    if not isinstance(value, str) or not DATE_RE.fullmatch(value):
        error(f'invalid "{field}" parameter')
    try:
        return date.fromisoformat(value)
    except ValueError:
        error(f'invalid "{field}" parameter')


def nonnegative_parameter(value: str, field: str) -> int:
    if not value.isascii() or not value.isdecimal():
        error(f'invalid "{field}" parameter')
    number = int(value)
    if number > MAX_UINT64:
        error(f'invalid "{field}" parameter')
    return number


def realty_exists(client, realty_id: int) -> bool:
    return bool(client.query(
        "SELECT 1 FROM energosbyt.dim_realty_dist "
        "WHERE id = {id:UInt64} LIMIT 1",
        parameters={"id": realty_id},
    ).result_rows)


@app.get("/ping")
def ping():
    return Response(status_code=200)


@app.get("/realty/{realty_id}/readings")
def get_readings(realty_id: int, date_from: str | None = None, date_to: str | None = None):
    positive_id(realty_id)
    start = parse_date(date_from, "date_from")
    end = parse_date(date_to, "date_to")
    if start > end:
        error('invalid "date_from" parameter')

    client = get_client()
    try:
        if not realty_exists(client, realty_id):
            error("Not found", 404)
        rows = list(client.query(
            "SELECT reading_date, user_id, tariff_id, gauge_id, day_kw, night_kw "
            "FROM energosbyt.fact_meter_readings_dist FINAL "
            "WHERE realty_id = {id:UInt64} "
            "AND reading_date >= {start:Date} AND reading_date <= {end:Date} "
            "ORDER BY reading_date, gauge_id",
            parameters={"id": realty_id, "start": start, "end": end},
        ).named_results())
        for row in rows:
            row["reading_date"] = row["reading_date"].strftime("%Y-%m-%d")
        return {"readings": rows, "count": len(rows)}
    finally:
        client.close()


@app.get("/realty/{realty_id}/payments")
def get_payments(realty_id: int, limit: str = "10", offset: str = "0"):
    positive_id(realty_id)
    limit_n = nonnegative_parameter(limit, "limit")
    offset_n = nonnegative_parameter(offset, "offset")

    client = get_client()
    try:
        if not realty_exists(client, realty_id):
            error("Not found", 404)
        count = client.query(
            "SELECT count() FROM energosbyt.fact_payments_dist "
            "WHERE realty_id = {id:UInt64}",
            parameters={"id": realty_id},
        ).result_rows[0][0]
        rows = list(client.query(
            "SELECT price, invoice_deadline, created_at "
            "FROM energosbyt.fact_payments_dist "
            "WHERE realty_id = {id:UInt64} "
            "ORDER BY created_at DESC, invoice_deadline DESC "
            "LIMIT {lim:UInt64} OFFSET {off:UInt64}",
            parameters={"id": realty_id, "lim": limit_n, "off": offset_n},
        ).named_results())
        for row in rows:
            row["invoice_deadline"] = row["invoice_deadline"].strftime("%Y-%m-%d")
            row["created_at"] = row["created_at"].strftime("%Y-%m-%d %H:%M:%S")
        return {"payments": rows, "count": count}
    finally:
        client.close()
