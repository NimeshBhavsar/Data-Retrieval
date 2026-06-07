#!/usr/bin/env python3
"""
Excel → PostgreSQL Ingestion Pipeline for AIR_DB

Commands:
    python ingestion_pipeline.py ingest [--dir data/] [--truncate]
    python ingestion_pipeline.py status
    python ingestion_pipeline.py show-schema
    python ingestion_pipeline.py update-schema --table TABLE --action ACTION [options]

update-schema actions:
    rename-col   --old-name COL --new-name NEW
    add-fk       --from-col COL --to-table TABLE --to-col COL
    drop-fk      --constraint NAME
    change-type  --column COL --new-type PGTYPE
"""

import argparse
import json
from datetime import datetime
from pathlib import Path
from typing import Any

import openpyxl
import psycopg2
from psycopg2.extras import execute_values

# ── Connection config ──────────────────────────────────────────────────────────

DB_CONFIG = {
    "host": "localhost",
    "port": 5433,
    "dbname": "AIR_DB",
    "user": "postgres",
    "password": "1234",
}

SCHEMA_FILE = "schema_registry.json"


def get_connection():
    return psycopg2.connect(**DB_CONFIG)


# ── Type inference ─────────────────────────────────────────────────────────────

def _to_numeric(v: Any) -> int | float | None:
    if isinstance(v, bool):
        return None
    if isinstance(v, (int, float)):
        return v
    if isinstance(v, str):
        try:
            return int(v)
        except ValueError:
            pass
        try:
            return float(v)
        except ValueError:
            pass
    return None


def infer_pg_type(values: list[Any], col_name: str) -> str:
    non_null = [v for v in values if v is not None]
    if not non_null:
        return "TEXT"

    # bool must come before int (bool is subclass of int in Python)
    if all(isinstance(v, bool) for v in non_null):
        return "BOOLEAN"

    if all(isinstance(v, datetime) for v in non_null):
        return "TIMESTAMP"

    # ID/code columns stay as strings regardless
    if col_name.endswith("_id") or col_name.endswith("_code"):
        return "VARCHAR(50)"

    # Try to coerce everything to numeric (handles mixed str+int/float from Excel)
    nums = [_to_numeric(v) for v in non_null]
    if all(n is not None for n in nums):
        if all(isinstance(n, int) for n in nums):
            return "INTEGER" if max(abs(n) for n in nums) < 2_147_483_647 else "BIGINT"
        return "DOUBLE PRECISION"

    # Pure string fallback
    if all(isinstance(v, str) for v in non_null):
        return "VARCHAR(100)" if max(len(v) for v in non_null) <= 80 else "TEXT"

    return "TEXT"


# ── Excel extraction ───────────────────────────────────────────────────────────

class ExcelExtractor:
    def __init__(self, filepath: str, sheet_index: int = 0):
        self.filepath = str(filepath)
        self.table_name = Path(filepath).stem.lower().replace(" ", "_").replace("-", "_")
        wb = openpyxl.load_workbook(filepath, read_only=True, data_only=True)
        self.sheet_name = wb.sheetnames[sheet_index]
        self._ws = wb.worksheets[sheet_index]
        self._wb = wb

    def headers(self) -> list[str]:
        row = next(self._ws.iter_rows(min_row=1, max_row=1, values_only=True))
        return [str(h).strip() for h in row if h is not None]

    def _read_all_columns(self) -> dict[str, list]:
        """Read every data row into per-column lists (used for type inference + PK check)."""
        hdrs = self.headers()
        data: dict[str, list] = {h: [] for h in hdrs}
        for row in self._ws.iter_rows(min_row=2, values_only=True):
            for col, val in zip(hdrs, row):
                data[col].append(val)
        return data

    def infer_columns(self) -> list[dict]:
        hdrs = self.headers()
        data = self._read_all_columns()
        return [{"name": h, "pg_type": infer_pg_type(data[h], h)} for h in hdrs]

    def find_pk(self, columns: list[dict]) -> str | None:
        """Return the first _id column whose values are fully unique, else None."""
        data = self._read_all_columns()
        for col in columns:
            if col["name"].endswith("_id"):
                vals = [v for v in data[col["name"]] if v is not None]
                if vals and len(set(vals)) == len(vals):
                    return col["name"]
        return None

    def iter_rows(self):
        n = len(self.headers())
        for row in self._ws.iter_rows(min_row=2, values_only=True):
            padded = list(row[:n]) + [None] * max(0, n - len(row))
            if not all(v is None for v in padded):
                yield tuple(padded)

    def row_count(self) -> int:
        return (self._ws.max_row or 1) - 1

    def close(self):
        self._wb.close()


# ── Schema registry ────────────────────────────────────────────────────────────

_REGISTRY_DDL = """
CREATE TABLE IF NOT EXISTS _schema_tables (
    table_name   VARCHAR(100) PRIMARY KEY,
    source_file  TEXT,
    sheet_name   TEXT,
    row_count    INTEGER,
    description  TEXT,
    created_at   TIMESTAMP DEFAULT NOW(),
    updated_at   TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS _schema_columns (
    table_name       VARCHAR(100),
    column_name      VARCHAR(100),
    pg_type          VARCHAR(60),
    is_primary_key   BOOLEAN DEFAULT FALSE,
    is_nullable      BOOLEAN DEFAULT TRUE,
    ordinal_position INTEGER,
    description      TEXT,
    PRIMARY KEY (table_name, column_name)
);

CREATE TABLE IF NOT EXISTS _schema_foreign_keys (
    constraint_name  VARCHAR(200) PRIMARY KEY,
    from_table       VARCHAR(100),
    from_column      VARCHAR(100),
    to_table         VARCHAR(100),
    to_column        VARCHAR(100),
    created_at       TIMESTAMP DEFAULT NOW()
);
"""


class SchemaRegistry:
    def __init__(self, conn):
        self.conn = conn

    def initialize(self):
        with self.conn.cursor() as cur:
            cur.execute(_REGISTRY_DDL)
        self.conn.commit()

    # ── writes ──

    def upsert_table(self, table_name, source_file, sheet_name, row_count, columns, pk):
        with self.conn.cursor() as cur:
            cur.execute("""
                INSERT INTO _schema_tables (table_name, source_file, sheet_name, row_count, updated_at)
                VALUES (%s,%s,%s,%s,NOW())
                ON CONFLICT (table_name) DO UPDATE
                    SET source_file=EXCLUDED.source_file, sheet_name=EXCLUDED.sheet_name,
                        row_count=EXCLUDED.row_count, updated_at=NOW()
            """, (table_name, source_file, sheet_name, row_count))

            for i, col in enumerate(columns):
                cur.execute("""
                    INSERT INTO _schema_columns
                        (table_name, column_name, pg_type, is_primary_key, is_nullable, ordinal_position)
                    VALUES (%s,%s,%s,%s,%s,%s)
                    ON CONFLICT (table_name, column_name) DO UPDATE
                        SET pg_type=EXCLUDED.pg_type, is_primary_key=EXCLUDED.is_primary_key,
                            is_nullable=EXCLUDED.is_nullable, ordinal_position=EXCLUDED.ordinal_position
                """, (table_name, col["name"], col["pg_type"],
                      col["name"] == pk, col["name"] != pk, i + 1))
        self.conn.commit()

    def upsert_fk(self, from_table, from_col, to_table, to_col) -> str:
        name = f"fk_{from_table}_{from_col}_{to_table}"
        with self.conn.cursor() as cur:
            cur.execute("""
                INSERT INTO _schema_foreign_keys
                    (constraint_name, from_table, from_column, to_table, to_column)
                VALUES (%s,%s,%s,%s,%s)
                ON CONFLICT (constraint_name) DO NOTHING
            """, (name, from_table, from_col, to_table, to_col))
        self.conn.commit()
        return name

    def delete_fk(self, constraint_name):
        with self.conn.cursor() as cur:
            cur.execute("DELETE FROM _schema_foreign_keys WHERE constraint_name=%s", (constraint_name,))
        self.conn.commit()

    def rename_col(self, table_name, old_col, new_col):
        with self.conn.cursor() as cur:
            cur.execute("""
                UPDATE _schema_columns SET column_name=%s
                WHERE table_name=%s AND column_name=%s
            """, (new_col, table_name, old_col))
            cur.execute("""
                UPDATE _schema_foreign_keys SET from_column=%s
                WHERE from_table=%s AND from_column=%s
            """, (new_col, table_name, old_col))
            cur.execute("""
                UPDATE _schema_foreign_keys SET to_column=%s
                WHERE to_table=%s AND to_column=%s
            """, (new_col, table_name, old_col))
        self.conn.commit()

    def update_col_type(self, table_name, col_name, new_type):
        with self.conn.cursor() as cur:
            cur.execute("""
                UPDATE _schema_columns SET pg_type=%s
                WHERE table_name=%s AND column_name=%s
            """, (new_type, table_name, col_name))
        self.conn.commit()

    # ── reads ──

    def tables(self) -> list[dict]:
        with self.conn.cursor() as cur:
            cur.execute("SELECT table_name, source_file, sheet_name, row_count FROM _schema_tables ORDER BY table_name")
            return [{"table": r[0], "source": r[1], "sheet": r[2], "rows": r[3]} for r in cur.fetchall()]

    def columns(self, table_name) -> list[dict]:
        with self.conn.cursor() as cur:
            cur.execute("""
                SELECT column_name, pg_type, is_primary_key, is_nullable, ordinal_position
                FROM _schema_columns WHERE table_name=%s ORDER BY ordinal_position
            """, (table_name,))
            return [{"name": r[0], "type": r[1], "pk": r[2], "nullable": r[3], "pos": r[4]} for r in cur.fetchall()]

    def foreign_keys(self) -> list[dict]:
        with self.conn.cursor() as cur:
            cur.execute("SELECT constraint_name, from_table, from_column, to_table, to_column FROM _schema_foreign_keys")
            return [{"name": r[0], "from_table": r[1], "from_col": r[2], "to_table": r[3], "to_col": r[4]} for r in cur.fetchall()]

    # ── LLM schema output ──

    def llm_schema(self) -> str:
        """DDL-style string suitable for LLM / NLQ context."""
        tbls = self.tables()
        fks = self.foreign_keys()
        fk_index: dict[str, list] = {}
        for fk in fks:
            fk_index.setdefault(fk["from_table"], []).append(fk)

        lines = [f"-- AIR_DB schema  (exported {datetime.now().strftime('%Y-%m-%d %H:%M')})\n"]
        for t in tbls:
            tn = t["table"]
            cols = self.columns(tn)
            lines.append(f"-- {tn}  (source: {Path(t['source']).name}, rows ≈ {t['rows']})")
            lines.append(f"CREATE TABLE {tn} (")
            col_lines = []
            for c in cols:
                pk_tag = " PRIMARY KEY" if c["pk"] else ""
                col_lines.append(f"    {c['name']:<42} {c['type']}{pk_tag}")
            lines.append(",\n".join(col_lines))
            lines.append(");\n")

        if fks:
            lines.append("-- Foreign keys")
            for fk in fks:
                lines.append(
                    f"ALTER TABLE {fk['from_table']} ADD CONSTRAINT {fk['name']} "
                    f"FOREIGN KEY ({fk['from_col']}) REFERENCES {fk['to_table']}({fk['to_col']});"
                )

        return "\n".join(lines)

    def export_json(self, path: str = SCHEMA_FILE):
        payload = {
            "database": "AIR_DB",
            "exported_at": datetime.now().isoformat(),
            "tables": {
                t["table"]: {
                    "source_file": t["source"],
                    "row_count": t["rows"],
                    "columns": self.columns(t["table"]),
                }
                for t in self.tables()
            },
            "foreign_keys": self.foreign_keys(),
        }
        with open(path, "w") as f:
            json.dump(payload, f, indent=2)
        print(f"  Schema exported → {path}")


# ── Table builder (DDL + ALTER operations) ─────────────────────────────────────

class TableBuilder:
    def __init__(self, conn):
        self.conn = conn

    def detect_fks(self, table_name: str, columns: list[dict], all_pks: dict[str, str | None]) -> list[tuple]:
        """Return list of (from_col, to_table, to_col) for columns that match another table's PK."""
        pk_here = all_pks.get(table_name)
        results = []
        for col in columns:
            if col["name"] == pk_here:
                continue
            for other_table, other_pk in all_pks.items():
                if other_table != table_name and other_pk and other_pk == col["name"]:
                    results.append((col["name"], other_table, other_pk))
                    break
        return results

    def drop_table(self, table_name: str):
        with self.conn.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS {table_name} CASCADE;")
        self.conn.commit()

    def create_table(self, table_name: str, columns: list[dict], pk: str | None, force: bool = False):
        if force:
            self.drop_table(table_name)
        col_defs = []
        for col in columns:
            tag = " PRIMARY KEY" if (pk and col["name"] == pk) else ""
            col_defs.append(f"    {col['name']}  {col['pg_type']}{tag}")
        keyword = "CREATE TABLE" if force else "CREATE TABLE IF NOT EXISTS"
        ddl = f"{keyword} {table_name} (\n" + ",\n".join(col_defs) + "\n);"
        with self.conn.cursor() as cur:
            cur.execute(ddl)
        self.conn.commit()
        pk_note = f"PK: {pk}" if pk else "no single-column PK"
        action = "re-created" if force else "created"
        print(f"  [{table_name}] {action}. ({pk_note})")

    def add_fk(self, from_table, from_col, to_table, to_col) -> str:
        name = f"fk_{from_table}_{from_col}_{to_table}"
        with self.conn.cursor() as cur:
            cur.execute("""
                SELECT 1 FROM information_schema.table_constraints
                WHERE constraint_name=%s AND table_name=%s
            """, (name, from_table))
            if cur.fetchone():
                print(f"  FK '{name}' already exists, skipping.")
                return name
            cur.execute(f"""
                ALTER TABLE {from_table}
                ADD CONSTRAINT {name}
                FOREIGN KEY ({from_col}) REFERENCES {to_table}({to_col})
                ON DELETE SET NULL ON UPDATE CASCADE;
            """)
        self.conn.commit()
        print(f"  FK: {from_table}.{from_col} → {to_table}.{to_col}")
        return name

    def drop_fk(self, table_name, constraint_name):
        with self.conn.cursor() as cur:
            cur.execute(f"ALTER TABLE {table_name} DROP CONSTRAINT IF EXISTS {constraint_name};")
        self.conn.commit()
        print(f"  Dropped FK '{constraint_name}' on '{table_name}'.")

    def rename_col(self, table_name, old_col, new_col):
        with self.conn.cursor() as cur:
            cur.execute(f'ALTER TABLE {table_name} RENAME COLUMN "{old_col}" TO "{new_col}";')
        self.conn.commit()
        print(f"  Renamed '{table_name}'.{old_col} → {new_col}.")

    def change_type(self, table_name, col_name, new_type):
        with self.conn.cursor() as cur:
            cur.execute(f"""
                ALTER TABLE {table_name}
                ALTER COLUMN "{col_name}" TYPE {new_type}
                USING "{col_name}"::{new_type};
            """)
        self.conn.commit()
        print(f"  Changed '{table_name}'.{col_name} type → {new_type}.")


# ── Data ingester ──────────────────────────────────────────────────────────────

class DataIngester:
    BATCH = 500

    def __init__(self, conn):
        self.conn = conn

    def ingest(self, extractor: ExcelExtractor, table_name: str, columns: list[dict]) -> int:
        col_names = ", ".join(c["name"] for c in columns)
        sql = f"INSERT INTO {table_name} ({col_names}) VALUES %s ON CONFLICT DO NOTHING"

        total, batch = 0, []
        for row in extractor.iter_rows():
            batch.append(row)
            if len(batch) >= self.BATCH:
                with self.conn.cursor() as cur:
                    execute_values(cur, sql, batch)
                self.conn.commit()
                total += len(batch)
                batch = []

        if batch:
            with self.conn.cursor() as cur:
                execute_values(cur, sql, batch)
            self.conn.commit()
            total += len(batch)

        print(f"  [{table_name}] {total} rows loaded.")
        return total


# ── CLI commands ───────────────────────────────────────────────────────────────

def cmd_ingest(args):
    data_dir = Path(args.dir)
    excel_files = sorted(data_dir.glob("*.xlsx")) + sorted(data_dir.glob("*.xls"))
    if not excel_files:
        print(f"No Excel files found in '{data_dir}'")
        return

    conn = get_connection()
    registry = SchemaRegistry(conn)
    registry.initialize()
    builder = TableBuilder(conn)
    ingester = DataIngester(conn)

    extractors, all_columns, all_pks = {}, {}, {}

    # ── Phase 1: extract headers & infer types ────────────────────────────────
    print("\n── Phase 1: Extract headers & infer schema ──────────────────────────")
    for f in excel_files:
        ext = ExcelExtractor(str(f))
        tn = ext.table_name
        cols = ext.infer_columns()
        pk = ext.find_pk(cols)   # uniqueness-verified; None for fact tables
        extractors[tn] = ext
        all_columns[tn] = cols
        all_pks[tn] = pk
        pk_label = pk if pk else "none (composite/fact table)"
        print(f"\n  {f.name} → '{tn}'  (PK: {pk_label})")
        for c in cols:
            tag = " ◀ PK" if c["name"] == pk else ""
            print(f"    {c['name']:<42} {c['pg_type']}{tag}")

    # ── Phase 2: create tables ────────────────────────────────────────────────
    # With --truncate we DROP+recreate so the schema is always fresh.
    # Without it we use CREATE TABLE IF NOT EXISTS (first-run safe).
    print("\n── Phase 2: Create tables ───────────────────────────────────────────")
    for tn, cols in all_columns.items():
        builder.create_table(tn, cols, all_pks[tn], force=args.truncate)

    # ── Phase 3: load data ────────────────────────────────────────────────────
    print("\n── Phase 3: Ingest data ─────────────────────────────────────────────")
    row_counts = {}
    for tn, ext in extractors.items():
        count = ingester.ingest(ext, tn, all_columns[tn])
        row_counts[tn] = count
        ext.close()

    # ── Phase 4: register schema & auto-detect FKs ───────────────────────────
    print("\n── Phase 4: Register schema & detect foreign keys ───────────────────")
    for tn, cols in all_columns.items():
        registry.upsert_table(tn, extractors[tn].filepath, extractors[tn].sheet_name,
                               row_counts[tn], cols, all_pks[tn])
        fks = builder.detect_fks(tn, cols, all_pks)
        for from_col, to_table, to_col in fks:
            builder.add_fk(tn, from_col, to_table, to_col)
            registry.upsert_fk(tn, from_col, to_table, to_col)

    # ── Phase 5: export schema ────────────────────────────────────────────────
    print("\n── Phase 5: Export schema ───────────────────────────────────────────")
    registry.export_json(SCHEMA_FILE)

    print("\n── Schema ready for NLQ ─────────────────────────────────────────────")
    print(registry.llm_schema())
    conn.close()


def cmd_status(args):
    conn = get_connection()
    reg = SchemaRegistry(conn)
    tbls = reg.tables()
    if not tbls:
        print("Registry is empty. Run:  python ingestion_pipeline.py ingest")
        conn.close()
        return

    print(f"\n{'Table':<25} {'Rows':>8}  Source")
    print("─" * 65)
    for t in tbls:
        print(f"{t['table']:<25} {str(t['rows'] or 0):>8}  {Path(t['source']).name}")

    fks = reg.foreign_keys()
    if fks:
        print("\nForeign Keys")
        print("─" * 65)
        for fk in fks:
            print(f"  {fk['from_table']}.{fk['from_col']}  →  {fk['to_table']}.{fk['to_col']}")
    conn.close()


def cmd_show_schema(args):
    conn = get_connection()
    print(SchemaRegistry(conn).llm_schema())
    conn.close()


def cmd_update_schema(args):
    conn = get_connection()
    reg = SchemaRegistry(conn)
    bld = TableBuilder(conn)

    action = args.action
    table = args.table

    if action == "rename-col":
        if not args.old_name or not args.new_name:
            raise SystemExit("--old-name and --new-name required for rename-col")
        bld.rename_col(table, args.old_name, args.new_name)
        reg.rename_col(table, args.old_name, args.new_name)

    elif action == "add-fk":
        if not (args.from_col and args.to_table and args.to_col):
            raise SystemExit("--from-col, --to-table, --to-col required for add-fk")
        bld.add_fk(table, args.from_col, args.to_table, args.to_col)
        reg.upsert_fk(table, args.from_col, args.to_table, args.to_col)

    elif action == "drop-fk":
        if not args.constraint:
            raise SystemExit("--constraint required for drop-fk")
        bld.drop_fk(table, args.constraint)
        reg.delete_fk(args.constraint)

    elif action == "change-type":
        if not (args.column and args.new_type):
            raise SystemExit("--column and --new-type required for change-type")
        bld.change_type(table, args.column, args.new_type)
        reg.update_col_type(table, args.column, args.new_type)

    reg.export_json(SCHEMA_FILE)
    print("\nUpdated schema:")
    print(reg.llm_schema())
    conn.close()


# ── Argument parser ────────────────────────────────────────────────────────────

def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="Excel → PostgreSQL ingestion pipeline (AIR_DB)",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    sub = p.add_subparsers(dest="command", required=True)

    pi = sub.add_parser("ingest", help="Load Excel files into PostgreSQL")
    pi.add_argument("--dir", default="data/", help="Folder containing .xlsx files (default: data/)")
    pi.add_argument("--truncate", action="store_true", help="Truncate tables before loading")

    sub.add_parser("status", help="List registered tables and FK relationships")
    sub.add_parser("show-schema", help="Print LLM-ready DDL schema")

    pu = sub.add_parser("update-schema", help="Alter schema and sync registry")
    pu.add_argument("--table", required=True)
    pu.add_argument("--action", required=True,
                    choices=["rename-col", "add-fk", "drop-fk", "change-type"])
    pu.add_argument("--old-name")
    pu.add_argument("--new-name")
    pu.add_argument("--from-col")
    pu.add_argument("--to-table")
    pu.add_argument("--to-col")
    pu.add_argument("--constraint")
    pu.add_argument("--column")
    pu.add_argument("--new-type")

    return p


if __name__ == "__main__":
    dispatch = {
        "ingest": cmd_ingest,
        "status": cmd_status,
        "show-schema": cmd_show_schema,
        "update-schema": cmd_update_schema,
    }
    args = build_parser().parse_args()
    dispatch[args.command](args)
