"""Synchronize incoming Avito Job applications into one Google Sheets tab."""
import argparse
import fcntl
import json
import logging
import os
import re
import sys
import time
import unicodedata
from datetime import date, datetime, timedelta
from hashlib import sha256
from pathlib import Path
from zoneinfo import ZoneInfo

import requests
from google.auth.transport.requests import AuthorizedSession
from google.oauth2.service_account import Credentials


TITLE, NAME, PHONE, APPLY_ID = "Название объявления", "Имя контакта", "Телефон", "Айди"
CITY, AGE, ACCOUNT, APPLIED_AT = "Город", "Возраст", "Аккаунт Авито", "Дата отклика"
HEADERS = [TITLE, NAME, PHONE, APPLY_ID, CITY, AGE, ACCOUNT, APPLIED_AT]
DEFAULT_HEADERS = [NAME, PHONE, CITY, AGE, TITLE, APPLY_ID, ACCOUNT, APPLIED_AT]
CORE_HEADERS = {NAME, PHONE, CITY, AGE, APPLY_ID}
DEFAULT_TAB = "Отклики"
MOSCOW = ZoneInfo("Europe/Moscow")
AVITO = "https://api.avito.ru"


class SyncError(Exception):
    pass


class HttpError(SyncError):
    def __init__(self, operation, status):
        self.status = status
        super().__init__(f"{operation}: HTTP {status}")


def request(session, operation, method, url, *, retry_read=False, **kwargs):
    # Writes to Sheets are retried by restarting from a fresh read of the tab.
    attempts = 4 if retry_read else 1
    for attempt in range(attempts):
        try:
            response = session.request(method, url, timeout=(10, 40), **kwargs)
        except requests.RequestException:
            if attempt == attempts - 1:
                raise SyncError(f"{operation}: ошибка соединения") from None
        else:
            if response.ok:
                try:
                    return response.json()
                except ValueError:
                    raise SyncError(f"{operation}: ответ не в формате JSON") from None
            if response.status_code not in (429, 500, 502, 503, 504) or attempt == attempts - 1:
                raise HttpError(operation, response.status_code)
            delay = response.headers.get("Retry-After", "")
            if delay.isdecimal():
                time.sleep(min(int(delay), 120))
                continue
        time.sleep(2 ** attempt)


def items(payload, field):
    if not isinstance(payload, dict) or not isinstance(payload.get(field), list):
        raise SyncError(f"В ответе API отсутствует массив {field}")
    return payload[field]


def groups(values, size):
    for start in range(0, len(values), size):
        yield values[start:start + size]


class Avito:
    def __init__(self, client_id, client_secret):
        self.session = requests.Session()
        self.token_data = {
            "grant_type": "client_credentials",
            "client_id": client_id,
            "client_secret": client_secret,
        }
        self.titles = {}
        self.listed_titles = None
        self.last_request = 0
        self.missing_details = 0

    def authenticate(self):
        token = request(self.session, "Авито /token", "POST", AVITO + "/token",
                        data=self.token_data, retry_read=True)["access_token"]
        self.session.headers["Authorization"] = f"Bearer {token}"

    def call(self, method, path, **kwargs):
        time.sleep(max(0, self.last_request + 0.15 - time.monotonic()))
        self.last_request = time.monotonic()
        try:
            return request(self.session, f"Авито {path}", method, AVITO + path,
                           retry_read=True, **kwargs)
        except HttpError as error:
            if error.status != 401:
                raise
            self.authenticate()
            return request(self.session, f"Авито {path}", method, AVITO + path,
                           retry_read=True, **kwargs)

    def details(self, ids):
        return items(self.call("POST", "/job/v1/applications/get_by_ids", json={"ids": ids}), "applies")

    def responses(self, start):
        cursor = ""
        seen_cursors = set()
        while True:
            params = {"updatedAtFrom": start.isoformat()}
            if cursor:
                params["cursor"] = cursor
            page = items(self.call("GET", "/job/v1/applications/get_ids", params=params), "applies")
            if not page:
                return
            created_times = {str(entry["id"]): entry.get("created_at") for entry in page}
            for batch in groups(list(created_times), 100):
                details = self.details(batch)
                missing = set(batch) - {str(entry["id"]) for entry in details}
                self.missing_details += len(missing)
                for detail in details:
                    if not detail.get("created_at"):
                        detail["created_at"] = created_times.get(str(detail["id"]))
                    yield detail
            cursor = str(page[-1]["id"])
            if cursor in seen_cursors:
                raise SyncError("Авито вернул повторяющийся курсор")
            seen_cursors.add(cursor)

    def title(self, vacancy_id):
        if not str(vacancy_id).isdecimal():
            return ""
        if vacancy_id not in self.titles:
            try:
                payload = self.call("GET", f"/job/v2/vacancies/{vacancy_id}",
                                    params={"fields": "title"})
                self.titles[vacancy_id] = clean(payload.get("title"))
            except HttpError as error:
                if error.status not in (403, 404, 410):
                    raise
                self.titles[vacancy_id] = self.listed_title(vacancy_id)
        return self.titles[vacancy_id]

    def listed_title(self, vacancy_id):
        if self.listed_titles is None:
            self.listed_titles = {}
            page_number = 1
            while True:
                try:
                    payload = self.call("GET", "/core/v1/items", params={
                        "category": 111, "status": "active,removed,old,blocked,rejected",
                        "page": page_number, "per_page": 50,
                    })
                except HttpError as error:
                    if error.status not in (403, 404):
                        raise
                    break
                page = items(payload, "resources")
                self.listed_titles.update((str(item["id"]), clean(item.get("title"))) for item in page)
                if len(page) < 50:
                    break
                page_number += 1
        return self.listed_titles.get(str(vacancy_id), "")


def clean(value):
    return " ".join(str(value).split()) if value is not None else ""


def phone_key(value):
    digits = re.sub(r"[^0-9]", "", clean(value))
    if len(digits) == 10:
        return "7" + digits
    if len(digits) == 11 and digits.startswith("8"):
        return "7" + digits[1:]
    return digits if 7 <= len(digits) <= 15 else ""


def contact_key(name, phone):
    name = unicodedata.normalize("NFKC", clean(name)).casefold().replace("ё", "е")
    phone = phone_key(phone)
    return (name, phone) if name and phone else None


def years(value, today):
    for fmt in ("%Y-%m-%d", "%d.%m.%Y"):
        try:
            birthday = datetime.strptime(clean(value), fmt).date()
        except ValueError:
            continue
        age = today.year - birthday.year - ((today.month, today.day) < (birthday.month, birthday.day))
        if 0 < age <= 120:
            return age
    return ""


def stated_age(value):
    match = re.fullmatch(r"(\d{1,3})(?:\s*(?:год|года|лет))?", clean(value).lower())
    return int(match[1]) if match and 0 < int(match[1]) <= 120 else ""


def moscow_timestamp(value):
    try:
        timestamp = datetime.fromisoformat(clean(value))
    except ValueError:
        return ""
    if timestamp.tzinfo is None:
        return ""
    return timestamp.astimezone(MOSCOW).strftime("%Y-%m-%d %H:%M")


def application_row(application, title, today, account_name):
    applicant = (application.get("applicant") or {}).get("data") or {}
    enriched = application.get("enriched_properties") or {}
    full_name = applicant.get("full_name") or {}
    answers = (application.get("prevalidation") or {}).get("summary") or []
    by_variable = {item.get("variable"): item.get("value") for item in answers if item}
    by_label = {clean(item.get("label")).casefold(): item.get("value") for item in answers if item}

    structured_name = " ".join(clean(full_name.get(field))
                               for field in ("last_name", "first_name", "patronymic")).strip()
    name = (clean((enriched.get("full_name") or {}).get("value")) or structured_name
            or clean(by_variable.get("job_fio") or by_label.get("фио"))
            or clean(applicant.get("name")))

    phones = (application.get("contacts") or {}).get("phones") or []
    values = [(enriched.get("phone") or {}).get("value")]
    values.extend(item.get("value") for item in phones if item)
    values.append(by_variable.get("job_phone") or by_label.get("телефон"))
    phone = next(filter(None, map(phone_key, values)), "")
    city = clean(by_variable.get("job_city") or by_label.get("город"))
    age = (stated_age((enriched.get("age") or {}).get("value"))
           or stated_age(by_label.get("возраст"))
           or years(applicant.get("birthday") or by_variable.get("job_birthdate")
                    or by_label.get("дата рождения"), today))
    return [title, name, "+" + phone if phone else "", str(application["id"]), city, age,
            account_name, moscow_timestamp(application.get("created_at"))]


def merge_blanks(old, new):
    return [left if left != "" else right for left, right in zip(old, new)]


def reconcile(existing, incoming):
    """Keep the saved application when a second application matches its contact."""
    rows = [row.copy() for row in existing]
    by_id = {str(row[3]): i for i, row in enumerate(rows) if row[3]}
    by_contact = {}
    for i, row in enumerate(rows):
        key = contact_key(row[1], row[2])
        if key:
            by_contact.setdefault(key, i)

    for candidate in incoming:
        apply_id = candidate[3]
        own = by_id.get(apply_id)
        row = merge_blanks(rows[own], candidate) if own is not None else candidate
        key = contact_key(row[1], row[2])
        match = by_contact.get(key)
        if match is not None and match != own:
            # Keep the original vacancy, application ID, source account, and timestamp.
            merged = merge_blanks(rows[match], ["", row[1], row[2], "", row[4], row[5], "", ""])
            rows[match] = merged
            if own is not None:
                rows[own] = [""] * len(HEADERS)
                del by_id[apply_id]
            continue
        if own is None:
            own = len(rows)
            by_id[apply_id] = own
            rows.append(row)
        else:
            rows[own] = row
        if key:
            by_contact[key] = own
    return rows[:len(existing)] + [row for row in rows[len(existing):] if row[3]]


def cell_data(row):
    values = []
    for value in row:
        if value == "":
            values.append({})
            continue
        value_type = "numberValue" if isinstance(value, int) else "stringValue"
        values.append({"userEnteredValue": {value_type: value}})
    return {"values": values}


def normalized_headers(headers):
    aliases = {"ID отклика": APPLY_ID, "Название аккаунта": ACCOUNT}
    return [aliases.get(value, value) for value in map(clean, headers)]


def valid_headers(headers):
    unique = set(headers)
    return len(unique) == len(headers) and CORE_HEADERS <= unique <= set(HEADERS)


class Sheet:
    def __init__(self, spreadsheet_id, tab, credentials_file):
        scopes = ["https://www.googleapis.com/auth/spreadsheets"]
        creds = Credentials.from_service_account_file(credentials_file, scopes=scopes)
        self.session = AuthorizedSession(creds)
        self.base = f"https://sheets.googleapis.com/v4/spreadsheets/{spreadsheet_id}"
        self.tab = tab
        self.sheet_id = None
        self.grid_rows = None
        self.column_order = []

    def batch(self, updates):
        return request(self.session, "Google Таблицы batchUpdate", "POST",
                       self.base + ":batchUpdate", json={"requests": updates})

    def values(self, properties, *, header_only=False):
        escaped = properties["title"].replace("'", "''")
        columns = min(len(HEADERS), properties["gridProperties"]["columnCount"])
        last_column = chr(ord("A") + columns - 1)
        name = f"A1:{last_column}1" if header_only else f"A:{last_column}"
        address = requests.utils.quote(f"'{escaped}'!{name}", safe="")
        result = request(self.session, "Google Таблицы, чтение строк", "GET",
                         f"{self.base}/values/{address}", retry_read=True,
                         params={"valueRenderOption": "UNFORMATTED_VALUE"})
        return result.get("values", [])

    def read(self, create=True):
        metadata = request(self.session, "Google Таблицы, список листов", "GET", self.base,
                           params={"fields": "sheets(properties(sheetId,title,gridProperties(rowCount,columnCount)))"},
                           retry_read=True)
        sheets = [sheet["properties"] for sheet in metadata.get("sheets", [])
                  if "gridProperties" in sheet["properties"]]
        properties = next((sheet for sheet in sheets if sheet["title"] == self.tab), None)
        if properties is None and self.tab == DEFAULT_TAB:
            matches = []
            for sheet in sheets:
                values = self.values(sheet, header_only=True)
                if values and valid_headers(normalized_headers(values[0])):
                    matches.append(sheet)
            if len(matches) > 1:
                raise SyncError("Найдено несколько листов откликов. Укажите GOOGLE_SHEET_TAB.")
            if matches:
                properties = matches[0]
        if properties is None:
            if not create:
                return []
            result = self.batch([{"addSheet": {"properties": {
                "title": self.tab, "gridProperties": {"frozenRowCount": 1, "columnCount": len(HEADERS)},
            }}}])
            properties = result["replies"][0]["addSheet"]["properties"]
        self.sheet_id = properties["sheetId"]
        grid = properties["gridProperties"]
        self.grid_rows = grid["rowCount"]
        values = self.values(properties)
        header = normalized_headers(values[0]) if values else []
        rows = values[1:]
        if header and not valid_headers(header):
            raise SyncError("Заголовки листа Google Таблиц не совпадают с ожидаемыми")
        additional_headers = [name for name in DEFAULT_HEADERS if name not in header]
        if additional_headers:
            if any(any(value != "" for value in row[len(header):]) for row in rows):
                raise SyncError("В столбцах без заголовков уже есть данные")
            updates = []
            extra_columns = len(HEADERS) - grid["columnCount"]
            if extra_columns > 0:
                updates.append({"appendDimension": {
                    "sheetId": self.sheet_id, "dimension": "COLUMNS", "length": extra_columns,
                }})
            updates.append(self.write_rows(0, [additional_headers], column=len(header)))
            if create:
                self.batch(updates)
        self.column_order = [HEADERS.index(name) for name in header + additional_headers]
        result = []
        for values in rows:
            row = [""] * len(HEADERS)
            for index, value in zip(self.column_order, values):
                row[index] = value
            result.append(row)
        return result

    def write_rows(self, index, rows, *, column=0):
        return {"updateCells": {
            "start": {"sheetId": self.sheet_id, "rowIndex": index, "columnIndex": column},
            "rows": [cell_data(row) for row in rows],
            "fields": "userEnteredValue",
        }}

    def write(self, old, new):
        changed = [(i, [row[index] for index in self.column_order]) for i, row in enumerate(new)
                   if i >= len(old) or old[i] != row]
        if not changed:
            return
        # Resize and write in the same API call. Rows stay in place when a duplicate is cleared.
        updates = []
        required = len(new) + 1
        if required > self.grid_rows:
            updates.append({"appendDimension": {
                "sheetId": self.sheet_id, "dimension": "ROWS", "length": required - self.grid_rows,
            }})
        start, first = changed[0]
        run = [first]
        for i, row in changed[1:]:
            if i != start + len(run):
                updates.append(self.write_rows(start + 1, run))
                start, run = i, []
            run.append(row)
        updates.append(self.write_rows(start + 1, run))
        # Keep duplicate resolution and the corresponding row updates atomic.
        self.batch(updates)


def required_setting(name):
    value = os.getenv(name)
    if not value:
        raise SyncError(f"Укажите {name} в настройках")
    return value


def configuration():
    accounts = [(required_setting("AVITO_CLIENT_ID"), required_setting("AVITO_CLIENT_SECRET"),
                 clean(os.getenv("AVITO_ACCOUNT_NAME")) or "Кабинет 1")]
    if os.getenv("AVITO_CLIENT_ID_2") or os.getenv("AVITO_CLIENT_SECRET_2"):
        accounts.append((required_setting("AVITO_CLIENT_ID_2"), required_setting("AVITO_CLIENT_SECRET_2"),
                         clean(os.getenv("AVITO_ACCOUNT_NAME_2")) or "Кабинет 2"))
        if accounts[0][0] == accounts[1][0]:
            raise SyncError("Для второго кабинета нужен отдельный AVITO_CLIENT_ID_2")
    credentials = os.getenv("GOOGLE_APPLICATION_CREDENTIALS")
    if not credentials and os.getenv("CREDENTIALS_DIRECTORY"):
        credentials = str(Path(os.environ["CREDENTIALS_DIRECTORY"]) / "google.json")
    if not credentials:
        raise SyncError("Укажите GOOGLE_APPLICATION_CREDENTIALS")
    return accounts, required_setting("GOOGLE_SPREADSHEET_ID"), credentials


def date_from(today, checkpoint):
    configured = os.getenv("AVITO_SYNC_FROM", "")
    try:
        # Keep the effective starting date stable even if the first attempt fails.
        state = json.loads(checkpoint.read_text()) if checkpoint.exists() else {}
        initial = date.fromisoformat(configured or state.get("initial") or today.isoformat())
        last_success = date.fromisoformat(state["success"]) if state.get("success") else None
    except (ValueError, KeyError, TypeError):
        raise SyncError("Проверьте AVITO_SYNC_FROM и файл состояния. Формат даты YYYY-MM-DD.") from None
    if initial > today:
        raise SyncError("Дата AVITO_SYNC_FROM находится в будущем")
    if state.get("initial") != initial.isoformat():
        last_success = None
    start = max(initial, last_success - timedelta(days=1)) if last_success else initial
    return initial, last_success, start


def save_state(checkpoint, initial, success):
    temp = checkpoint.with_suffix(".tmp")
    temp.write_text(json.dumps({"initial": initial.isoformat(),
                                "success": success.isoformat() if success else None}))
    temp.replace(checkpoint)


def write_applications(sheet, candidates):
    old = sheet.read()
    new = reconcile(old, candidates)
    sheet.write(old, new)
    added = len(new) - len(old)
    updated = sum(left != right for left, right in zip(old, new))
    return added, updated


def sync_one(number, apply_id):
    accounts, spreadsheet_id, credentials = configuration()
    if number > len(accounts):
        raise SyncError(f"Кабинет {number} не настроен")
    client_id, client_secret, account_name = accounts[number - 1]
    avito = Avito(client_id, client_secret)
    avito.authenticate()
    application = next((entry for entry in avito.details([apply_id])
                        if str(entry["id"]) == apply_id), None)
    if application is None:
        raise SyncError(f"Авито не вернул отклик с этим ID для кабинета {number}")
    title = avito.title(application.get("vacancy_id"))
    today = datetime.now(MOSCOW).date()
    row = application_row(application, title, today, account_name)
    sheet = Sheet(spreadsheet_id, os.getenv("GOOGLE_SHEET_TAB") or DEFAULT_TAB, credentials)
    added, updated = write_applications(sheet, [row])
    logging.info("Кабинет %d: проверен один отклик. Добавлено строк: %d. Обновлено или очищено: %d.",
                 number, added, updated)


def sync_account(account, number, sheet, state_dir, today, check_only):
    client_id, client_secret, account_name = account
    avito = Avito(client_id, client_secret)
    if check_only:
        avito.authenticate()
        items(avito.call("GET", "/job/v1/applications/get_ids",
                         params={"updatedAtFrom": today.isoformat()}), "applies")
        logging.info("Кабинет %d: чтение откликов доступно.", number)
        return

    account_id = sha256(client_id.encode()).hexdigest()
    checkpoint = state_dir / f"checkpoint-{account_id}.json"
    legacy = state_dir / "checkpoint.json"
    if number == 1 and not checkpoint.exists() and legacy.exists():
        legacy.replace(checkpoint)
    initial, last_success, start = date_from(today, checkpoint)
    if not checkpoint.exists():
        save_state(checkpoint, initial, last_success)
    avito.authenticate()
    candidates = []
    for application in avito.responses(start):
        title = avito.title(application.get("vacancy_id"))
        candidates.append(application_row(application, title, today, account_name))
    added, updated = write_applications(sheet, candidates)
    if avito.missing_details:
        logging.warning("Кабинет %d: Авито не вернул детали для %d откликов. Дата синхронизации сохранена без изменений.",
                        number, avito.missing_details)
    else:
        save_state(checkpoint, initial, today)
    logging.info("Кабинет %d: обработано откликов: %d. Добавлено строк: %d. Обновлено или очищено: %d.",
                 number, len(candidates), added, updated)


def sync(state_dir, check_only):
    accounts, spreadsheet_id, credentials = configuration()
    today = datetime.now(MOSCOW).date()
    sheet = Sheet(spreadsheet_id, os.getenv("GOOGLE_SHEET_TAB") or DEFAULT_TAB, credentials)
    if check_only:
        sheet.read(create=False)
        logging.info("Google Таблицы: чтение доступно.")
    failures = 0
    for number, account in enumerate(accounts, 1):
        try:
            sync_account(account, number, sheet, state_dir, today, check_only)
        except SyncError as error:
            logging.error("Кабинет %d: %s", number, error)
            failures += 1
        except Exception as error:
            # Third-party errors can embed request or credential details.
            logging.error("Кабинет %d: ошибка %s", number, type(error).__name__)
            failures += 1
    if failures:
        raise SyncError(f"Кабинетов с ошибками: {failures} из {len(accounts)}.")


def main():
    parser = argparse.ArgumentParser()
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--check", action="store_true")
    mode.add_argument("--application-id")
    parser.add_argument("--account", type=int, choices=(1, 2))
    options = parser.parse_args()
    if options.application_id is not None:
        if not options.application_id.strip() or options.account is None:
            parser.error("Укажите ID отклика и номер кабинета в --account")
    elif options.account is not None:
        parser.error("--account используется только с --application-id")

    state_dir = Path(os.getenv("STATE_DIRECTORY", "./state"))
    lock_path = state_dir / "sync.lock"
    if options.application_id is None:
        state_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    elif not lock_path.is_file():
        raise SyncError("Перед разовой проверкой один раз запустите службу avito-sheets.service")
    with lock_path.open("a" if options.application_id is None else "r") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            if options.application_id is not None:
                raise SyncError("Сейчас идёт синхронизация. Повторите команду после её завершения.") from None
            logging.info("Синхронизация уже запущена.")
            return
        if options.application_id is None:
            sync(state_dir, options.check)
        else:
            sync_one(options.account, options.application_id.strip())


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    try:
        main()
    except SyncError as error:
        logging.error("%s", error)
        sys.exit(1)
    except Exception as error:
        # Third-party errors can embed request or credential details.
        logging.error("Синхронизация остановлена. Тип ошибки: %s", type(error).__name__)
        sys.exit(1)
