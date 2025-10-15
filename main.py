import asyncio
import json
import logging
import re
import sys
from dataclasses import dataclass
from typing import TypedDict
from urllib.parse import urljoin

import aiohttp
import aiosqlite
import sqlite3
from bs4 import BeautifulSoup
from bs4.element import Tag


type RawDetailValue = str | list[str]
type DetailMap = dict[str, RawDetailValue]
type CompanyListItem = dict[str, str]


class CompanyDetail(TypedDict):
    name: str
    profile_url: str
    summary: str
    raw_details: DetailMap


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
MAX_WORKERS = 20
MAX_QUEUE_SIZE = 200
COMMIT_BATCH = 50
DB_PATH = "residents.db"

LOGGER = logging.getLogger("pvt_parser")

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


async def fetch_company_detail(
    session: aiohttp.ClientSession,
    company: CompanyListItem,
) -> CompanyDetail:
    html = await fetch_html(session, company["profile_url"])
    soup = BeautifulSoup(html, "html.parser")
    raw_details = extract_detail_block(soup)
    return {
        "name": company["name"],
        "profile_url": company["profile_url"],
        "summary": company["summary"],
        "raw_details": raw_details,
    }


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


def _split_label(raw_label: str) -> tuple[str, str | None]:
    cleaned = _clean_string(raw_label)
    if ":" in cleaned:
        label, _, remainder = cleaned.partition(":")
        return label.strip(), remainder.strip()
    return cleaned, None


def _clean_string(value: str) -> str:
    return value.replace("\xa0", " ").strip()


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
                activities = _parse_multi(value)
                structured.activities = _merge_lists(structured.activities, activities)

    if structured.phones:
        structured.phones = _deduplicate(structured.phones)
    if structured.emails:
        structured.emails = _deduplicate(structured.emails)
    if structured.activities:
        structured.activities = _deduplicate(structured.activities)

    return structured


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
    match = re.search(r"\d{4}", single)
    if match:
        return int(match.group(0))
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


async def save_company(
    conn: aiosqlite.Connection,
    *,
    name: str,
    profile_url: str,
    summary: str,
    structured: StructuredDetails,
    raw_details: DetailMap,
) -> None:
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

    await conn.execute(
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
        (
            name,
            profile_url,
            summary,
            structured.unp,
            structured.city,
            structured.legal_address,
            phones_json,
            emails_json,
            structured.website,
            structured.founded_year,
            activities_json,
            raw_json,
        ),
    )


async def scrape_and_store(conn: aiosqlite.Connection) -> int:
    queue: asyncio.Queue[CompanyListItem | None] = asyncio.Queue(maxsize=MAX_QUEUE_SIZE)
    stats_lock = asyncio.Lock()
    total_saved = 0
    saved_since_commit = 0

    connector = aiohttp.TCPConnector(limit=MAX_WORKERS)
    async with aiohttp.ClientSession(
        headers=HEADERS, timeout=REQUEST_TIMEOUT, connector=connector
    ) as session:

        async def worker(worker_id: int) -> None:
            nonlocal total_saved, saved_since_commit
            while True:
                company = await queue.get()
                try:
                    if company is None:
                        LOGGER.debug("Работник %d завершает работу.", worker_id)
                        break

                    try:
                        detail = await fetch_company_detail(session, company)
                    except Exception as error:
                        LOGGER.error(
                            "Работник %d: ошибка загрузки компании %s: %s",
                            worker_id,
                            company["profile_url"],
                            error,
                        )
                        continue

                    structured = parse_structured_details(detail["raw_details"])
                    await save_company(
                        conn,
                        name=detail["name"],
                        profile_url=detail["profile_url"],
                        summary=detail["summary"],
                        structured=structured,
                        raw_details=detail["raw_details"],
                    )

                    async with stats_lock:
                        total_saved += 1
                        saved_since_commit += 1
                        if saved_since_commit >= COMMIT_BATCH:
                            await conn.commit()
                            LOGGER.info(
                                "Промежуточно сохранено компаний: %d", total_saved
                            )
                            saved_since_commit = 0

                finally:
                    queue.task_done()

        workers = [
            asyncio.create_task(worker(worker_id))
            for worker_id in range(1, MAX_WORKERS + 1)
        ]

        page = 1
        while True:
            LOGGER.info("Загружаем страницу %d", page)
            try:
                html = await fetch_list_page(session, page)
            except Exception as error:
                LOGGER.error("Не удалось загрузить страницу %d: %s", page, error)
                break

            companies, has_next = parse_company_list(html)
            if not companies:
                LOGGER.info("Страница %d не содержит компаний.", page)
                if not has_next:
                    break
            else:
                for company in companies:
                    await queue.put(company)
                LOGGER.info(
                    "Страница %d: добавлено компаний %d. Очередь: %d",
                    page,
                    len(companies),
                    queue.qsize(),
                )

            if not has_next:
                LOGGER.info("Следующих страниц нет. Завершение постановки задач.")
                break

            page += 1

        for _ in workers:
            await queue.put(None)

        await queue.join()
        await asyncio.gather(*workers, return_exceptions=True)

    if saved_since_commit:
        await conn.commit()

    LOGGER.info("Обработка завершена. Всего сохранено компаний: %d", total_saved)
    return total_saved


async def run() -> None:
    LOGGER.info("Запуск парсера. База данных: %s", DB_PATH)
    async with aiosqlite.connect(DB_PATH) as conn:
        await ensure_schema(conn)
        total = await scrape_and_store(conn)
        await conn.commit()
    LOGGER.info("Готово. Всего сохранено компаний: %d", total)


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    try:
        asyncio.run(run())
    except KeyboardInterrupt:
        LOGGER.warning("Операция прервана пользователем.")
    except Exception:
        LOGGER.exception("Не удалось завершить выполнение.")
        sys.exit(1)


if __name__ == "__main__":
    main()
