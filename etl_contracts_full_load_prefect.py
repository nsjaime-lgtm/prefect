import datetime
import json
import os
from typing import Any, Dict, List, Optional, Tuple

from prefect import flow, task


from dotenv import load_dotenv
load_dotenv()


# ---------------------------------------------------------------------------
# Configuração do Flow
# ---------------------------------------------------------------------------

FLOW_NAME = "etl_contracts_full_load"

SQL_SCHEMA: str = "proac"
SQL_TABLE: str = "fct_contracts"
FULL_TABLE_NAME: str = f"[{SQL_SCHEMA}].[{SQL_TABLE}]"
TEMP_TABLE_NAME: str = "#fct_contracts_v2_load"

CONTRACTS_PAID_STATUSES = {"CONTRACTED", "PAYMENT_DONE"}

PC_DELIVERED_STATUSES = {
    "ACCOUNTABILITYSENT",
    "APPROVED",
    "DISAPPROVED",
    "COMPLEMENTPENDING",
    "COMPLEMENTSENT",
    "COMPLEMENT_NOT_SENT",
}

COLUMNS: List[str] = [
    "contract_id", "source", "source_name", "notice_id", "submission_id",
    "submission_number", "submission_name", "proponent_name", "proponent_person_type",
    "proponent_city", "proponent_document", "parsed_submission_project_value",
    "parsed_project_value_origin", "ranking_status", "ranking_submission_project_value",
    "final_status", "status", "status_before_payment_done",
    "payment_done", "payment_date",
    "pc_delivered", "pc_status", "pc_sent_date", "pc_limit_date",
    "pc_tolerance_date", "execution_end_date",
    "updated_at",
]

COLUMN_CAST_TYPES: List[str] = [
    "NVARCHAR(50)", "NVARCHAR(50)", "NVARCHAR(50)", "NVARCHAR(50)", "NVARCHAR(50)",
    "NVARCHAR(100)", "NVARCHAR(MAX)", "NVARCHAR(MAX)", "NVARCHAR(50)",
    "NVARCHAR(MAX)", "NVARCHAR(50)", "FLOAT",
    "NVARCHAR(MAX)", "NVARCHAR(100)", "FLOAT",
    "NVARCHAR(100)", "NVARCHAR(100)", "NVARCHAR(100)",
    "BIT", "NVARCHAR(100)",
    "BIT", "NVARCHAR(100)", "NVARCHAR(100)", "NVARCHAR(100)",
    "NVARCHAR(100)", "NVARCHAR(100)",
    "NVARCHAR(100)",
]

DDL_CREATE_TABLE = f"""
IF NOT EXISTS (
    SELECT 1 FROM sys.tables t JOIN sys.schemas s ON s.schema_id = t.schema_id
    WHERE s.name = '{SQL_SCHEMA}' AND t.name = '{SQL_TABLE}'
)
BEGIN
    CREATE TABLE {FULL_TABLE_NAME} (
        contract_id                      NVARCHAR(50)   NOT NULL
            CONSTRAINT PK_{SQL_TABLE} PRIMARY KEY CLUSTERED,
        source                           NVARCHAR(50)   NULL,
        source_name                      NVARCHAR(50)   NULL,
        notice_id                        NVARCHAR(50)   NULL,
        submission_id                    NVARCHAR(50)   NULL,
        submission_number                NVARCHAR(100)  NULL,
        submission_name                  NVARCHAR(MAX)  NULL,
        proponent_name                   NVARCHAR(MAX)  NULL,
        proponent_person_type            NVARCHAR(50)   NULL,
        proponent_city                   NVARCHAR(MAX)  NULL,
        proponent_document               NVARCHAR(50)   NULL,
        parsed_submission_project_value  FLOAT          NULL,
        parsed_project_value_origin      NVARCHAR(MAX)  NULL,
        ranking_submission_project_value FLOAT          NULL,
        ranking_status                   NVARCHAR(100)  NULL,
        final_status                     NVARCHAR(100)  NULL,
        [status]                         NVARCHAR(100)  NULL,
        status_before_payment_done       NVARCHAR(100)  NULL,
        payment_done                     BIT            NULL,
        payment_date                     NVARCHAR(100)  NULL,
        pc_delivered                     BIT            NULL,
        pc_status                        NVARCHAR(100)  NULL,
        pc_sent_date                     NVARCHAR(100)  NULL,
        pc_limit_date                    NVARCHAR(100)  NULL,
        pc_tolerance_date                NVARCHAR(100)  NULL,
        execution_end_date               NVARCHAR(100)  NULL,
        updated_at                       DATETIME2(0)   NULL,
        load_ts                          DATETIME2(0)   NOT NULL
            CONSTRAINT DF_{SQL_TABLE}_load_ts DEFAULT SYSUTCDATETIME()
    );

    CREATE NONCLUSTERED INDEX IX_{SQL_TABLE}_submission_id ON {FULL_TABLE_NAME} (submission_id);
    CREATE NONCLUSTERED INDEX IX_{SQL_TABLE}_notice_id     ON {FULL_TABLE_NAME} (notice_id);
    CREATE NONCLUSTERED INDEX IX_{SQL_TABLE}_payment_done  ON {FULL_TABLE_NAME} (payment_done);
    CREATE NONCLUSTERED INDEX IX_{SQL_TABLE}_pc_delivered  ON {FULL_TABLE_NAME} (pc_delivered);
END;
"""

DDL_MIGRATE_COLUMNS = f"""
IF NOT EXISTS (SELECT 1 FROM sys.columns WHERE object_id = OBJECT_ID('{FULL_TABLE_NAME}') AND name = 'source_name')
    ALTER TABLE {FULL_TABLE_NAME} ADD source_name NVARCHAR(50) NULL;

IF NOT EXISTS (SELECT 1 FROM sys.columns WHERE object_id = OBJECT_ID('{FULL_TABLE_NAME}') AND name = 'payment_done')
    ALTER TABLE {FULL_TABLE_NAME} ADD payment_done BIT NULL;

IF NOT EXISTS (SELECT 1 FROM sys.columns WHERE object_id = OBJECT_ID('{FULL_TABLE_NAME}') AND name = 'payment_date')
    ALTER TABLE {FULL_TABLE_NAME} ADD payment_date NVARCHAR(100) NULL;

IF NOT EXISTS (SELECT 1 FROM sys.columns WHERE object_id = OBJECT_ID('{FULL_TABLE_NAME}') AND name = 'pc_delivered')
    ALTER TABLE {FULL_TABLE_NAME} ADD pc_delivered BIT NULL;

IF NOT EXISTS (SELECT 1 FROM sys.columns WHERE object_id = OBJECT_ID('{FULL_TABLE_NAME}') AND name = 'pc_status')
    ALTER TABLE {FULL_TABLE_NAME} ADD pc_status NVARCHAR(100) NULL;

IF NOT EXISTS (SELECT 1 FROM sys.columns WHERE object_id = OBJECT_ID('{FULL_TABLE_NAME}') AND name = 'pc_sent_date')
    ALTER TABLE {FULL_TABLE_NAME} ADD pc_sent_date NVARCHAR(100) NULL;

IF NOT EXISTS (SELECT 1 FROM sys.columns WHERE object_id = OBJECT_ID('{FULL_TABLE_NAME}') AND name = 'pc_limit_date')
    ALTER TABLE {FULL_TABLE_NAME} ADD pc_limit_date NVARCHAR(100) NULL;

IF NOT EXISTS (SELECT 1 FROM sys.columns WHERE object_id = OBJECT_ID('{FULL_TABLE_NAME}') AND name = 'pc_tolerance_date')
    ALTER TABLE {FULL_TABLE_NAME} ADD pc_tolerance_date NVARCHAR(100) NULL;

IF NOT EXISTS (SELECT 1 FROM sys.columns WHERE object_id = OBJECT_ID('{FULL_TABLE_NAME}') AND name = 'execution_end_date')
    ALTER TABLE {FULL_TABLE_NAME} ADD execution_end_date NVARCHAR(100) NULL;

IF EXISTS (
    SELECT 1
    FROM sys.columns c
    JOIN sys.tables t ON c.object_id = t.object_id
    JOIN sys.schemas s ON s.schema_id = t.schema_id
    WHERE s.name = '{SQL_SCHEMA}'
      AND t.name = '{SQL_TABLE}'
      AND c.name = 'updated_at'
      AND c.system_type_id = 167
)
BEGIN
    ALTER TABLE {FULL_TABLE_NAME} ALTER COLUMN updated_at DATETIME2(0) NULL;
END;
"""

DDL_CREATE_TEMP_TABLE = f"""
IF OBJECT_ID('tempdb..{TEMP_TABLE_NAME}') IS NOT NULL DROP TABLE {TEMP_TABLE_NAME};
CREATE TABLE {TEMP_TABLE_NAME} (
    contract_id                      NVARCHAR(50)   NOT NULL,
    source                           NVARCHAR(50)   NULL,
    source_name                      NVARCHAR(50)   NULL,
    notice_id                        NVARCHAR(50)   NULL,
    submission_id                    NVARCHAR(50)   NULL,
    submission_number                NVARCHAR(100)  NULL,
    submission_name                  NVARCHAR(MAX)  NULL,
    proponent_name                   NVARCHAR(MAX)  NULL,
    proponent_person_type            NVARCHAR(50)   NULL,
    proponent_city                   NVARCHAR(MAX)  NULL,
    proponent_document               NVARCHAR(50)   NULL,
    parsed_submission_project_value  FLOAT          NULL,
    parsed_project_value_origin      NVARCHAR(MAX)  NULL,
    ranking_status                   NVARCHAR(100)  NULL,
    ranking_submission_project_value FLOAT          NULL,
    final_status                     NVARCHAR(100)  NULL,
    [status]                         NVARCHAR(100)  NULL,
    status_before_payment_done       NVARCHAR(100)  NULL,
    payment_done                     BIT            NULL,
    payment_date                     NVARCHAR(100)  NULL,
    pc_delivered                     BIT            NULL,
    pc_status                        NVARCHAR(100)  NULL,
    pc_sent_date                     NVARCHAR(100)  NULL,
    pc_limit_date                    NVARCHAR(100)  NULL,
    pc_tolerance_date                NVARCHAR(100)  NULL,
    execution_end_date               NVARCHAR(100)  NULL,
    updated_at                       DATETIME2(0)   NULL
);
"""

_BRT = datetime.timezone(datetime.timedelta(hours=-3))


def to_brasilia_str(value) -> Optional[str]:
    if value is None or value == "":
        return None

    dt = None
    if isinstance(value, datetime.datetime):
        dt = value
    elif isinstance(value, (int, float)):
        ts = float(value)
        dt = datetime.datetime.fromtimestamp(
            ts / 1000.0 if ts > 1e12 else ts,
            tz=datetime.timezone.utc,
        )
    elif isinstance(value, str):
        stripped = value.strip()
        try:
            dt = datetime.datetime.fromisoformat(stripped.replace("Z", "+00:00"))
        except Exception:
            for fmt in ("%Y-%m-%dT%H:%M:%S.%f%z", "%Y-%m-%dT%H:%M:%S%z", "%Y-%m-%d"):
                try:
                    dt = datetime.datetime.strptime(stripped, fmt)
                    break
                except Exception:
                    continue

    if dt is None:
        return None

    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=datetime.timezone.utc)

    return dt.astimezone(_BRT).strftime("%Y-%m-%d %H:%M:%S")


def dig(d, path):
    c = d
    for p in path.split("."):
        if not isinstance(c, dict) or p not in c:
            return None
        c = c[p]
    return c


def pick(d, *paths):
    for p in paths:
        v = dig(d, p)
        if v not in (None, ""):
            return v
    return None


def normalize(value):
    if value is None:
        return None
    if isinstance(value, (datetime.datetime, datetime.date)):
        return value.isoformat()
    if isinstance(value, (dict, list, tuple, set)):
        try:
            return json.dumps(value, ensure_ascii=False, default=str)
        except Exception:
            return str(value)
    return value


def norm_float(v) -> Optional[float]:
    if v is None or isinstance(v, bool):
        return None
    if isinstance(v, (int, float)):
        return float(v)
    if isinstance(v, str):
        try:
            return float(v.strip().replace(",", "."))
        except Exception:
            return None
    return None


def parse_ts(value) -> float:
    if value is None or value == "":
        return float("-inf")
    if isinstance(value, dict) and "$date" in value:
        value = value["$date"]
    if isinstance(value, (int, float)):
        v = float(value)
        return v / 1000.0 if v > 1e12 else v
    if isinstance(value, datetime.datetime):
        return value.timestamp()
    if isinstance(value, str):
        try:
            dt = datetime.datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
            return dt.timestamp()
        except Exception:
            pass
    return float("-inf")


def get_runtime_config() -> Dict[str, Any]:
    # Substitui Airflow Variable por variáveis de ambiente
    return {
        "sql_server": os.environ["SQL_SERVER"],
        "sql_db": os.getenv("SQL_DB", "db_dw"),
        "sql_user": os.environ["SQL_USER"],
        "sql_pwd": os.environ["SQL_PWD"],
        "mongo_uri_proac": os.environ["MONGO_URI_PROAC"],
        "mongo_uri_lpg": os.environ["MONGO_URI_LPG"],
        "batch_size": int(os.getenv("CONTRACTS_BATCH_SIZE", "1000")),
    }


def to_str_oid(v) -> Optional[str]:
    from bson import ObjectId

    if v is None:
        return None
    if isinstance(v, dict) and "$oid" in v:
        return str(v["$oid"])
    if isinstance(v, ObjectId):
        return str(v)
    return str(v)


def build_accountability_map(mongo_uri: str, db_name: str, source_name: str) -> Dict[str, Dict]:
    from pymongo import MongoClient

    client = MongoClient(
        mongo_uri,
        serverSelectionTimeoutMS=60_000,
        connectTimeoutMS=30_000,
        socketTimeoutMS=300_000,
        retryWrites=True,
        tls=True,
        tlsAllowInvalidCertificates=False,
    )

    result: Dict[str, Dict] = {}
    try:
        db = client[db_name]
        projection = {
            "_id": 1,
            "submission": 1,
            "status": 1,
            "accountabilityDocumentsSentDate": 1,
            "accountabilityDocumentsStartDate": 1,
            "accountabilityDocumentsLimitDate": 1,
            "accountabilityDocumentsToleranceDate": 1,
            "updatedAt": 1,
        }

        for doc in db["accountabilityEditais"].find({}, projection):
            sub_raw = doc.get("submission")
            sub_id = to_str_oid(sub_raw.get("_id") if isinstance(sub_raw, dict) else sub_raw)
            if not sub_id:
                continue

            status = str(doc.get("status") or "")
            pc_delivered = 1 if status in PC_DELIVERED_STATUSES else 0

            result[sub_id] = {
                "pc_delivered": pc_delivered,
                "pc_status": normalize(doc.get("status")),
                "pc_sent_date": to_brasilia_str(doc.get("accountabilityDocumentsSentDate")),
                "pc_limit_date": to_brasilia_str(doc.get("accountabilityDocumentsLimitDate")),
                "pc_tolerance_date": to_brasilia_str(doc.get("accountabilityDocumentsToleranceDate")),
                "execution_end_date": to_brasilia_str(doc.get("accountabilityDocumentsStartDate")),
            }
    finally:
        client.close()

    print(f"[{source_name}] accountability_map: {len(result)} registros")
    return result


def row_from_doc(
    doc,
    source_name: str,
    collection: str,
    has_status_before_payment: bool,
    pc_data: Optional[Dict],
) -> Tuple:
    parsed = doc.get("parsedData", {}) or {}
    ranking = doc.get("rankingData", {}) or {}

    status_before_payment = doc.get("statusBeforePaymentDone") if has_status_before_payment else None

    if has_status_before_payment:
        payment_done = 1 if status_before_payment is not None else 0
    else:
        payment_done = 1 if (
            (doc.get("status") or "") in CONTRACTS_PAID_STATUSES
            or doc.get("paymentDate") is not None
        ) else 0

    pc = pc_data or {}

    float_idx = {COLUMNS.index("parsed_submission_project_value"), COLUMNS.index("ranking_submission_project_value")}
    bit_idx = {COLUMNS.index("payment_done"), COLUMNS.index("pc_delivered")}

    raw = (
        to_str_oid(doc.get("_id")),
        source_name,
        collection,
        to_str_oid(doc.get("notice")),
        to_str_oid(doc.get("submission")),
        parsed.get("submissionNumber"),
        parsed.get("submissionName"),
        parsed.get("proponentName"),
        parsed.get("proponentPersonType"),
        parsed.get("proponentCity"),
        parsed.get("proponentDocument"),
        norm_float(parsed.get("submissionProjectValue")),
        parsed.get("projectValueOrigin"),
        ranking.get("status"),
        norm_float(ranking.get("submissionProjectValue")),
        ranking.get("finalStatus"),
        doc.get("status"),
        status_before_payment,
        payment_done,
        to_brasilia_str(doc.get("paymentDate")),
        pc.get("pc_delivered", 0),
        pc.get("pc_status"),
        pc.get("pc_sent_date"),
        pc.get("pc_limit_date"),
        pc.get("pc_tolerance_date"),
        pc.get("execution_end_date"),
        pick(doc, "updatedAt.$date", "updatedAt"),
    )

    return tuple(
        raw[i] if i in float_idx or i in bit_idx else normalize(raw[i])
        for i in range(len(raw))
    )


def extract_from_mongo(
    mongo_uri: str,
    db_name: str,
    source_name: str,
    collection: str,
    has_status_before_payment: bool,
    accountability_map: Dict[str, Dict],
    batch_size: int,
) -> List[Tuple]:
    from pymongo import MongoClient

    print(f"[INFO] [{source_name}/{collection}] Full-load...")

    client = MongoClient(
        mongo_uri,
        serverSelectionTimeoutMS=60_000,
        connectTimeoutMS=30_000,
        socketTimeoutMS=600_000,
        retryWrites=True,
        tls=True,
        tlsAllowInvalidCertificates=False,
    )

    mongo_col = client[db_name][collection]
    projection = {
        "_id": 1,
        "notice": 1,
        "submission": 1,
        "parsedData": 1,
        "rankingData": 1,
        "status": 1,
        "statusBeforePaymentDone": 1,
        "paymentDate": 1,
        "updatedAt": 1,
    }

    best: Dict[str, Tuple] = {}
    total = 0

    with client.start_session() as session:
        cursor = mongo_col.find({}, projection, no_cursor_timeout=True, session=session).batch_size(batch_size)
        try:
            for doc in cursor:
                sub_id = to_str_oid(doc.get("submission"))
                pc_data = accountability_map.get(sub_id or "")
                row = row_from_doc(doc, source_name, collection, has_status_before_payment, pc_data)
                cid = row[0]
                if not cid:
                    continue

                total += 1
                if total % 10_000 == 0:
                    print(f"[{source_name}/{collection}] Lidos: {total}...")

                ts = parse_ts(row[COLUMNS.index("updated_at")])
                if cid not in best or ts > best[cid][1]:
                    best[cid] = (row, ts)
        finally:
            cursor.close()
            client.close()

    print(f"[{source_name}/{collection}] Total: {total} | Únicos: {len(best)}")
    return [v[0] for v in best.values()]


def pick_sql_driver(pyodbc_module) -> str:
    available = [d for d in pyodbc_module.drivers() if "SQL Server" in d]
    for name in ["ODBC Driver 18 for SQL Server", "ODBC Driver 17 for SQL Server", "SQL Server"]:
        if name in available:
            return "{%s}" % name
    raise RuntimeError(f"Nenhum driver SQL Server encontrado: {available}")


def connect_sql(pyodbc_module, cfg: Dict[str, Any]):
    return pyodbc_module.connect(
        f"DRIVER={pick_sql_driver(pyodbc_module)};"
        f"SERVER={cfg['sql_server']};DATABASE={cfg['sql_db']};UID={cfg['sql_user']};PWD={cfg['sql_pwd']};"
        f"Encrypt=yes;TrustServerCertificate=no;"
    )


def upsert_rows(conn, rows: List[Tuple], batch_size: int) -> None:
    import pyodbc

    if not rows:
        print("[INFO] Nenhuma linha para carregar.")
        return

    conn.autocommit = False
    cur = conn.cursor()
    try:
        cur.execute(DDL_CREATE_TABLE)
        cur.execute(DDL_MIGRATE_COLUMNS)
        cur.execute(DDL_CREATE_TEMP_TABLE)

        insert_sql = (
            f"INSERT INTO {TEMP_TABLE_NAME} ({','.join(f'[{c}]' for c in COLUMNS)}) "
            f"VALUES ({','.join('?' for _ in COLUMNS)})"
        )

        input_sizes = [
            float if t == "FLOAT" else (int if t == "BIT" else (pyodbc.SQL_WVARCHAR, 0, 0))
            for t in COLUMN_CAST_TYPES
        ]
        cur.setinputsizes(input_sizes)
        cur.fast_executemany = True

        for off in range(0, len(rows), batch_size):
            pct = min(off + batch_size, len(rows))
            print(f"Staging: {pct}/{len(rows)}...")
            cur.executemany(insert_sql, rows[off: off + batch_size])

        update_cols = [c for c in COLUMNS if c != "contract_id"]
        set_clause = ", ".join(f"T.[{c}] = S.[{c}]" for c in update_cols)
        cur.execute(
            f"UPDATE T SET {set_clause} "
            f"FROM {FULL_TABLE_NAME} T INNER JOIN {TEMP_TABLE_NAME} S ON T.[contract_id] = S.[contract_id];"
        )

        insert_cols = ",".join(f"[{c}]" for c in COLUMNS)
        insert_vals = ",".join(f"S.[{c}]" for c in COLUMNS)
        cur.execute(
            f"INSERT INTO {FULL_TABLE_NAME} ({insert_cols}) "
            f"SELECT {insert_vals} FROM {TEMP_TABLE_NAME} S "
            f"WHERE NOT EXISTS (SELECT 1 FROM {FULL_TABLE_NAME} T WHERE T.[contract_id] = S.[contract_id]);"
        )

        conn.commit()
        print(f"[OK] UPSERT concluído — {len(rows)} linhas.")
    except Exception as exc:
        conn.rollback()
        print(f"[ERRO] {exc}")
        raise
    finally:
        cur.close()


@task(name="check_sql_driver", retries=1)
def check_sql_driver_task() -> str:
    import pyodbc

    driver = pick_sql_driver(pyodbc)
    print(f"Driver SQL detectado: {driver}")
    return driver


@task(name="process_collection", retries=1)
def process_collection_task(
    source_name: str,
    db_name: str,
    collection: str,
    has_status_before_payment: bool,
) -> None:
    import pyodbc

    cfg = get_runtime_config()
    mongo_uri = cfg["mongo_uri_proac"] if source_name.lower() == "proac" else cfg["mongo_uri_lpg"]

    print(f"[START] {source_name}/{collection}")
    accountability_map = build_accountability_map(mongo_uri, db_name, source_name)

    rows = extract_from_mongo(
        mongo_uri=mongo_uri,
        db_name=db_name,
        source_name=source_name,
        collection=collection,
        has_status_before_payment=has_status_before_payment,
        accountability_map=accountability_map,
        batch_size=cfg["batch_size"],
    )

    print(f"[ETL] [{source_name}/{collection}] Extraídos: {len(rows)}")

    conn = connect_sql(pyodbc, cfg)
    try:
        upsert_rows(conn, rows, cfg["batch_size"])
    finally:
        conn.close()

    print(f"[END] {source_name}/{collection}")


@flow(name=FLOW_NAME, log_prints=True)
def etl_contracts_full_load() -> None:
    check_sql_driver_task()

    process_collection_task(
        source_name="proac",
        db_name="proac",
        collection="contractDigital",
        has_status_before_payment=True,
    )

    process_collection_task(
        source_name="proac",
        db_name="proac",
        collection="contracts",
        has_status_before_payment=False,
    )

    process_collection_task(
        source_name="LPG",
        db_name="fase",
        collection="contractDigital",
        has_status_before_payment=True,
    )

    process_collection_task(
        source_name="LPG",
        db_name="fase",
        collection="contracts",
        has_status_before_payment=False,
    )


if __name__ == "__main__":
    etl_contracts_full_load()
