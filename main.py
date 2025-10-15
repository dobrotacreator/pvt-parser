import argparse
import asyncio
import json
import logging
import multiprocessing
import os
import re
import sqlite3
import sys
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass
from functools import partial
from typing import Any, Iterable, Iterator, Sequence, TypedDict
from urllib.parse import urljoin

import aiohttp
import aiosqlite
from bs4 import BeautifulSoup
from bs4.element import Tag


type RawDetailValue = str | list[str]
type DetailMap = dict[str, RawDetailValue]
type CompanyListItem = dict[str, str]


class ProcessedCompany(TypedDict):
    name: str
    profile_url: str
    summary: str
    unp: str | None
    city: str | None
    legal_address: str | None
    phones_json: str | None
    emails_json: str | None
    website: str | None
    founded_year: int | None
    activities_json: str | None
    raw_details_json: str


@dataclass(slots=True)
class StructuredDetails:
    unp: str | None = None
    city: str | None = None
    legal_address: str | None = None
    phones: list[str] | None = None
    emails: list[str] | None = None
    website: str | None = None
    founded_year: int | None = None
    activities: list[str] | None = None


BASE_URL = "https://www.park.by/residents/"
BASE_DOMAIN = "https://www.park.by"
BASE_PARAMS: dict[str, str] = {
    "q": "",
    "UNP": "",
    "save": "\u041d\u0430\u0439\u0442\u0438",  # "Найти"
    "search": "Y",
    "STAFF": "",
    "EXPER": "",
    "CITY[0]": "612",
}
HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/123.0.0.0 Safari/537.36"
    )
}
REQUEST_TIMEOUT = aiohttp.ClientTimeout(total=30)

LABEL_FIELD_MAP: dict[str, str] = {
    "унп": "unp",
    "город": "city",
    "юридический адрес": "legal_address",
    "контактный телефон": "phones",
    "контактные телефоны": "phones",
    "телефон": "phones",
    "телефоны": "phones",
    "мобильный телефон": "phones",
    "адрес электронной почты": "emails",
    "электронная почта": "emails",
    "email": "emails",
    "e-mail": "emails",
    "веб-сайт": "website",
    "web-сайт": "website",
    "web-site": "website",
    "сайт": "website",
    "website": "website",
    "год основания": "founded_year",
    "направления деятельности": "activities",
}

DEFAULT_DB_PATH = "residents.db"
DEFAULT_LOG_LEVEL = "INFO"
DEFAULT_DETAIL_WORKERS = 20
DEFAULT_DETAIL_BATCH_SIZE = 32
DEFAULT_CHUNK_SIZE = 160
DEFAULT_PROCESSES = max(1, (os.cpu_count() or 2) - 1)

LOGGER = logging.getLogger("pvt_parser")


def configure_logging(level: str) -> None:
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )


async def fetch_html(
    session: aiohttp.ClientSession,
    url: str,
    params: dict[str, str] | None = None,
) -> str:
    async with session.get(url, params=params) as response:
        response.raise_for_status()
        return await response.text()


async def fetch_list_page(session: aiohttp.ClientSession, page: int) -> str:
    params = BASE_PARAMS.copy()
    if page > 1:
        params["PAGEN_1"] = str(page)
    return await fetch_html(session, BASE_URL, params=params)


def parse_company_list(html: str) -> tuple[list[CompanyListItem], bool]:
    soup = BeautifulSoup(html, "html.parser")
    container = soup.find("div", class_="news-list")
    if not container:
        return [], False

    items: list[CompanyListItem] = []
    for news_item in container.find_all("div", class_="news-item"):
        anchor = news_item.find("a")
        name_tag = anchor.find("b") if anchor else None
        if not anchor or not name_tag:
            continue
        name = name_tag.get_text(strip=True)
        href = anchor.get("href")
        if not href:
            continue
        summary_tag = news_item.find("div", class_="block-text")
        summary = summary_tag.get_text(" ", strip=True) if summary_tag else ""
        items.append(
            {
                "name": name,
                "profile_url": urljoin(BASE_DOMAIN, href),
                "summary": summary,
            }
        )

    has_next = container.find("a", id="ajax_next_page") is not None
    return items, has_next


def extract_detail_block(soup: BeautifulSoup) -> DetailMap:
    block = soup.find("div", class_="block-unde")
    if not block:
        return {}

    details: DetailMap = {}
    for child in block.find_all("div", recursive=False):
        if not isinstance(child, Tag):
            continue
        strings = list(child.stripped_strings)
        if not strings:
            continue

        raw_label = strings.pop(0)
        label, remainder = _split_label(raw_label)
        if remainder:
            strings.insert(0, remainder)

        values = [_clean_string(value) for value in strings if _clean_string(value)]
        value: RawDetailValue
        if not values:
            value = ""
        elif len(values) == 1:
            value = values[0]
        else:
            value = values

        details[label] = value

    return details


def parse_structured_details(raw: DetailMap) -> StructuredDetails:
    structured = StructuredDetails()

    for label, value in raw.items():
        key = LABEL_FIELD_MAP.get(_normalize_label(label))
        if not key:
            continue

        match key:
            case "unp":
                structured.unp = _parse_unp(value)
            case "city":
                structured.city = _parse_single(value)
            case "legal_address":
                structured.legal_address = _parse_single(value)
            case "phones":
                structured.phones = _merge_lists(structured.phones, _parse_multi(value))
            case "emails":
                structured.emails = _merge_lists(structured.emails, _parse_multi(value))
            case "website":
                structured.website = structured.website or _parse_single(value)
            case "founded_year":
                structured.founded_year = structured.founded_year or _parse_year(value)
            case "activities":
                structured.activities = _merge_lists(
                    structured.activities, _parse_multi(value)
                )

    if structured.phones:
        structured.phones = _deduplicate(structured.phones)
    if structured.emails:
        structured.emails = _deduplicate(structured.emails)
    if structured.activities:
        structured.activities = _deduplicate(structured.activities)

    return structured


def _split_label(raw_label: str) -> tuple[str, str | None]:
    cleaned = _clean_string(raw_label)
    if ":" in cleaned:
        label, _, remainder = cleaned.partition(":")
        return label.strip(), remainder.strip()
    return cleaned, None


def _clean_string(value: str) -> str:
    return value.replace("\xa0", " ").strip()


def _normalize_label(label: str) -> str:
    return label.lower().strip()


def _parse_single(value: RawDetailValue) -> str | None:
    if isinstance(value, list):
        for item in value:
            cleaned = _clean_string(item)
            if cleaned:
                return cleaned
        return None
    cleaned = _clean_string(value)
    return cleaned or None


def _parse_multi(value: RawDetailValue) -> list[str]:
    candidates = value if isinstance(value, list) else [value]
    results: list[str] = []
    for candidate in candidates:
        cleaned = _clean_string(candidate)
        if not cleaned:
            continue
        parts = re.split(r"[;,]\s*|\n+", cleaned)
        for part in parts:
            stripped = part.strip()
            if stripped:
                results.append(stripped)
    return results


def _parse_unp(value: RawDetailValue) -> str | None:
    single = _parse_single(value)
    if not single:
        return None
    digits = re.sub(r"\D", "", single)
    return digits or single


def _parse_year(value: RawDetailValue) -> int | None:
    single = _parse_single(value)
    if not single:
        return None
    match_four = re.search(r"\d{4}", single)
    if match_four:
        return int(match_four.group(0))
    return None


def _merge_lists(current: list[str] | None, new_values: list[str]) -> list[str]:
    if not current:
        return list(new_values)
    current.extend(new_values)
    return current


def _deduplicate(items: list[str]) -> list[str]:
    seen: set[str] = set()
    unique: list[str] = []
    for item in items:
        if item not in seen:
            seen.add(item)
            unique.append(item)
    return unique


def _chunked(sequence: Sequence[Any], size: int) -> Iterator[Sequence[Any]]:
    if size <= 0:
        raise ValueError("Размер блока должен быть положительным.")
    for start in range(0, len(sequence), size):
        yield sequence[start : start + size]


async def ensure_schema(conn: aiosqlite.Connection) -> None:
    await conn.execute(
        """
        CREATE TABLE IF NOT EXISTS companies (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT NOT NULL,
            profile_url TEXT NOT NULL UNIQUE,
            summary TEXT,
            unp TEXT,
            city TEXT,
            legal_address TEXT,
            phones_json TEXT,
            emails_json TEXT,
            website TEXT,
            founded_year INTEGER,
            activities_json TEXT,
            raw_details_json TEXT NOT NULL DEFAULT '{}'
        )
        """
    )
    await conn.commit()

    columns = await _fetch_column_names(conn)

    if "details_json" in columns and "raw_details_json" not in columns:
        try:
            await conn.execute(
                "ALTER TABLE companies RENAME COLUMN details_json TO raw_details_json"
            )
            await conn.commit()
        except sqlite3.OperationalError as error:
            LOGGER.warning("Не удалось переименовать столбец details_json: %s", error)
        columns = await _fetch_column_names(conn)

    required_columns: dict[str, str] = {
        "unp": "TEXT",
        "city": "TEXT",
        "legal_address": "TEXT",
        "phones_json": "TEXT",
        "emails_json": "TEXT",
        "website": "TEXT",
        "founded_year": "INTEGER",
        "activities_json": "TEXT",
        "raw_details_json": "TEXT DEFAULT '{}'",
    }

    for column, definition in required_columns.items():
        if column not in columns:
            await conn.execute(
                f"ALTER TABLE companies ADD COLUMN {column} {definition}"
            )
            await conn.commit()


async def _fetch_column_names(conn: aiosqlite.Connection) -> set[str]:
    cursor = await conn.execute("PRAGMA table_info(companies)")
    rows = await cursor.fetchall()
    await cursor.close()
    return {row[1] for row in rows}


async def collect_company_list(detail_workers: int) -> list[CompanyListItem]:
    connector = aiohttp.TCPConnector(limit=detail_workers)
    async with aiohttp.ClientSession(
        headers=HEADERS, timeout=REQUEST_TIMEOUT, connector=connector
    ) as session:
        companies: list[CompanyListItem] = []
        page = 1
        while True:
            LOGGER.info("Загружаем страницу списка %d", page)
            html = await fetch_list_page(session, page)
            page_companies, has_next = parse_company_list(html)
            if not page_companies:
                LOGGER.info("Страница %d не содержит компаний.", page)
            companies.extend(page_companies)
            LOGGER.info(
                "Страница %d: найдено компаний %d (всего %d)",
                page,
                len(page_companies),
                len(companies),
            )
            if not has_next:
                LOGGER.info("Дополнительных страниц списка нет.")
                break
            page += 1
        return companies


def worker_entrypoint(
    chunk_index: int,
    companies: Sequence[CompanyListItem],
    detail_batch_size: int,
    detail_workers: int,
    log_level: str,
) -> tuple[int, list[ProcessedCompany]]:
    configure_logging(log_level)
    worker_logger = logging.getLogger(f"pvt_parser.worker[{chunk_index}]")
    worker_logger.info(
        "Процесс %d начинает обработку %d компаний (batch_size=%d, workers=%d)",
        os.getpid(),
        len(companies),
        detail_batch_size,
        detail_workers,
    )
    try:
        records = asyncio.run(
            _process_companies_chunk(
                companies=list(companies),
                detail_batch_size=detail_batch_size,
                detail_workers=detail_workers,
                chunk_index=chunk_index,
            )
        )
    except Exception:  # pylint: disable=broad-except
        worker_logger.exception("Ошибка при обработке блока.")
        return chunk_index, []

    worker_logger.info("Блок обработан: %d компаний.", len(records))
    return chunk_index, records


async def _process_companies_chunk(
    companies: list[CompanyListItem],
    detail_batch_size: int,
    detail_workers: int,
    chunk_index: int,
) -> list[ProcessedCompany]:
    logger = logging.getLogger(f"pvt_parser.worker[{chunk_index}]")
    results: list[ProcessedCompany] = []
    connector = aiohttp.TCPConnector(limit=detail_workers)
    async with aiohttp.ClientSession(
        headers=HEADERS, timeout=REQUEST_TIMEOUT, connector=connector
    ) as session:
        for batch_number, batch in enumerate(
            _chunked(companies, detail_batch_size), start=1
        ):
            logger.info(
                "Блок %d: загружается партия %d (компаний: %d)",
                chunk_index,
                batch_number,
                len(batch),
            )
            fetch_results = await _fetch_batch_html(
                session, list(batch), logger, chunk_index, batch_number
            )
            for company, html in fetch_results:
                if html is None:
                    continue
                soup = BeautifulSoup(html, "html.parser")
                raw_details = extract_detail_block(soup)
                structured = parse_structured_details(raw_details)
                record = build_processed_company(company, structured, raw_details)
                results.append(record)
    return results


async def _fetch_batch_html(
    session: aiohttp.ClientSession,
    batch: list[CompanyListItem],
    logger: logging.Logger,
    chunk_index: int,
    batch_number: int,
) -> list[tuple[CompanyListItem, str | None]]:
    tasks = [
        asyncio.create_task(fetch_html(session, company["profile_url"]))
        for company in batch
    ]
    responses = await asyncio.gather(*tasks, return_exceptions=True)
    results: list[tuple[CompanyListItem, str | None]] = []

    for company, response in zip(batch, responses, strict=True):
        if isinstance(response, Exception):
            logger.error(
                "Блок %d партия %d: ошибка загрузки %s: %s",
                chunk_index,
                batch_number,
                company["profile_url"],
                response,
            )
            results.append((company, None))
        else:
            results.append((company, response))
    return results


def build_processed_company(
    company: CompanyListItem,
    structured: StructuredDetails,
    raw_details: DetailMap,
) -> ProcessedCompany:
    phones_json = (
        json.dumps(structured.phones, ensure_ascii=False) if structured.phones else None
    )
    emails_json = (
        json.dumps(structured.emails, ensure_ascii=False) if structured.emails else None
    )
    activities_json = (
        json.dumps(structured.activities, ensure_ascii=False)
        if structured.activities
        else None
    )
    raw_json = json.dumps(raw_details, ensure_ascii=False)

    return ProcessedCompany(
        name=company["name"],
        profile_url=company["profile_url"],
        summary=company["summary"],
        unp=structured.unp,
        city=structured.city,
        legal_address=structured.legal_address,
        phones_json=phones_json,
        emails_json=emails_json,
        website=structured.website,
        founded_year=structured.founded_year,
        activities_json=activities_json,
        raw_details_json=raw_json,
    )


async def save_company_records(
    conn: aiosqlite.Connection,
    records: Iterable[ProcessedCompany],
) -> None:
    data = [
        (
            record["name"],
            record["profile_url"],
            record["summary"],
            record["unp"],
            record["city"],
            record["legal_address"],
            record["phones_json"],
            record["emails_json"],
            record["website"],
            record["founded_year"],
            record["activities_json"],
            record["raw_details_json"],
        )
        for record in records
    ]
    if not data:
        return

    cursor = await conn.executemany(
        """
        INSERT INTO companies (
            name,
            profile_url,
            summary,
            unp,
            city,
            legal_address,
            phones_json,
            emails_json,
            website,
            founded_year,
            activities_json,
            raw_details_json
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(profile_url) DO UPDATE SET
            name=excluded.name,
            summary=excluded.summary,
            unp=excluded.unp,
            city=excluded.city,
            legal_address=excluded.legal_address,
            phones_json=excluded.phones_json,
            emails_json=excluded.emails_json,
            website=excluded.website,
            founded_year=excluded.founded_year,
            activities_json=excluded.activities_json,
            raw_details_json=excluded.raw_details_json
        """,
        data,
    )
    await cursor.close()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Сбор данных о резидентах ПВТ.")
    parser.add_argument(
        "--db-path", default=DEFAULT_DB_PATH, help="Путь к файлу SQLite."
    )
    parser.add_argument(
        "--processes",
        type=int,
        default=DEFAULT_PROCESSES,
        help="Количество процессов для обработки карточек компаний.",
    )
    parser.add_argument(
        "--chunk-size",
        type=int,
        default=DEFAULT_CHUNK_SIZE,
        help="Количество компаний, передаваемых в один процесс.",
    )
    parser.add_argument(
        "--detail-batch-size",
        type=int,
        default=DEFAULT_DETAIL_BATCH_SIZE,
        help="Количество карточек, загружаемых асинхронно перед разбором в процессе.",
    )
    parser.add_argument(
        "--detail-workers",
        type=int,
        default=DEFAULT_DETAIL_WORKERS,
        help="Ограничение одновременных HTTP-запросов внутри процесса.",
    )
    parser.add_argument(
        "--log-level",
        default=DEFAULT_LOG_LEVEL,
        help="Уровень логирования (например, INFO, DEBUG).",
    )
    return parser.parse_args()


async def run(args: argparse.Namespace) -> None:
    LOGGER.info(
        "Запуск парсера. База данных: %s. Процессы: %d. Размер блока: %d. Партия карточек: %d. HTTP-потоков: %d",
        args.db_path,
        args.processes,
        args.chunk_size,
        args.detail_batch_size,
        args.detail_workers,
    )

    companies = await collect_company_list(detail_workers=args.detail_workers)
    if not companies:
        LOGGER.warning("Не удалось получить список компаний.")
        return

    LOGGER.info("Всего компаний в списке: %d", len(companies))

    async with aiosqlite.connect(args.db_path) as conn:
        await ensure_schema(conn)

        loop = asyncio.get_running_loop()
        total_saved = 0

        with ProcessPoolExecutor(max_workers=args.processes) as executor:
            futures = []
            for chunk_index, chunk in enumerate(
                _chunked(companies, args.chunk_size), start=1
            ):
                future = loop.run_in_executor(
                    executor,
                    partial(
                        worker_entrypoint,
                        chunk_index,
                        list(chunk),
                        args.detail_batch_size,
                        args.detail_workers,
                        args.log_level,
                    ),
                )
                futures.append(future)

            for finished in asyncio.as_completed(futures):
                chunk_index, records = await finished
                if not records:
                    LOGGER.warning("Блок %d не вернул результатов.", chunk_index)
                    continue

                await save_company_records(conn, records)
                await conn.commit()
                total_saved += len(records)
                LOGGER.info(
                    "Блок %d сохранён. Суммарно сохранено компаний: %d / %d",
                    chunk_index,
                    total_saved,
                    len(companies),
                )

    LOGGER.info("Готово. Всего обработано и сохранено компаний: %d", total_saved)


def main() -> None:
    args = parse_args()
    configure_logging(args.log_level)

    try:
        multiprocessing.set_start_method("spawn", force=True)
    except RuntimeError:
        pass

    try:
        asyncio.run(run(args))
    except KeyboardInterrupt:
        LOGGER.warning("Операция прервана пользователем.")
    except Exception:  # pylint: disable=broad-except
        LOGGER.exception("Не удалось завершить выполнение.")
        sys.exit(1)


if __name__ == "__main__":
    main()
