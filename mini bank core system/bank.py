import sqlite3
from datetime import datetime, timedelta
from collections import deque, defaultdict
import pandas as pd

---------- Setup DB ----------

DB_PATH = "mini_banking_core.db"

conn = sqlite3.connect(DB_PATH, detect_types=sqlite3.PARSE_DECLTYPES | sqlite3.PARSE_COLNAMES)
conn.row_factory = sqlite3.Row
conn.execute("PRAGMA foreign_keys = ON;")

Clean tables if already exist

conn.executescript("""
DROP TABLE IF EXISTS transfer;
DROP TABLE IF EXISTS entry;
DROP TABLE IF EXISTS account;
""")

---------- Schema ----------

schema_sql = """
CREATE TABLE account (
id INTEGER PRIMARY KEY AUTOINCREMENT,
number TEXT UNIQUE NOT NULL,
holder_name TEXT NOT NULL,
opened_on TEXT NOT NULL,
status TEXT NOT NULL CHECK (status IN ('ACTIVE','CLOSED')),
balance_cache REAL NOT NULL DEFAULT 0.0
);

CREATE TABLE entry (
id INTEGER PRIMARY KEY AUTOINCREMENT,
account_id INTEGER NOT NULL,
amount REAL NOT NULL CHECK (amount >= 0),
kind TEXT NOT NULL CHECK (kind IN ('DEBIT','CREDIT')),
ts TEXT NOT NULL,
ref TEXT NOT NULL,
FOREIGN KEY (account_id) REFERENCES account(id)
);

CREATE TABLE transfer (
id INTEGER PRIMARY KEY AUTOINCREMENT,
from_acct INTEGER NOT NULL,
to_acct INTEGER NOT NULL,
amount REAL NOT NULL CHECK (amount > 0),
ts TEXT NOT NULL,
status TEXT NOT NULL CHECK (status IN ('POSTED','REVERSED','FAILED')),
ref TEXT NOT NULL UNIQUE,
FOREIGN KEY (from_acct) REFERENCES account(id),
FOREIGN KEY (to_acct) REFERENCES account(id),
CHECK (from_acct <> to_acct)
);
"""
conn.executescript(schema_sql)

---------- Deque cache for last N entries ----------

class EntryCache:
def init(self, maxlen=5):
self.maxlen = maxlen
self._d = defaultdict(lambda: deque(maxlen=maxlen))
def push(self, account_id, entry_row):
self._d[account_id].append(entry_row)
def last(self, account_id):
return list(self._d[account_id])

entry_cache = EntryCache(maxlen=5)

---------- Ledger Service ----------

class LedgerService:
def init(self, conn, cache: EntryCache):
self.conn = conn
self.cache = cache

def _get_account_by_number(self, number):    
    cur = self.conn.execute("SELECT * FROM account WHERE number = ?", (number,))    
    row = cur.fetchone()    
    if not row:    
        raise ValueError(f"Account {number} not found")    
    if row["status"] != "ACTIVE":    
        raise ValueError(f"Account {number} is not ACTIVE")    
    return row    

def _post_entry(self, account_id: int, amount: float, kind: str, ts: str, ref: str):    
    cur = self.conn.execute(    
        "INSERT INTO entry (account_id, amount, kind, ts, ref) VALUES (?,?,?,?,?)",    
        (account_id, amount, kind, ts, ref),    
    )    
    entry_id = cur.lastrowid    

    # Update cached balance atomically    
    sign = +1 if kind == "CREDIT" else -1    
    self.conn.execute(    
        "UPDATE account SET balance_cache = balance_cache + (? * ?) WHERE id = ?",    
        (sign, amount, account_id),    
    )    

    # Push to in-memory cache    
    cur = self.conn.execute("SELECT * FROM entry WHERE id = ?", (entry_id,))    
    self.cache.push(account_id, cur.fetchone())    
    return entry_id    

def open_account(self, number: str, holder_name: str, first_deposit: float = 0.0, ref: str | None = None):    
    ts = datetime.now().isoformat(timespec="seconds")    
    with self.conn:    
        cur = self.conn.execute(    
            "INSERT INTO account (number, holder_name, opened_on, status, balance_cache) VALUES (?,?,?,?,?)",    
            (number, holder_name, ts, "ACTIVE", 0.0),    
        )    
        account_id = cur.lastrowid    

        if first_deposit and first_deposit > 0:    
            ref_val = ref or f"OPEN-{number}"    
            self._post_entry(account_id, first_deposit, "CREDIT", ts, ref_val)    
    return account_id    

def transfer(self, from_number: str, to_number: str, amount: float, ref: str):    
    ts = datetime.now().isoformat(timespec="seconds")    

    # idempotency check    
    cur = self.conn.execute("SELECT * FROM transfer WHERE ref = ?", (ref,))    
    existing = cur.fetchone()    
    if existing:    
        return existing, False    

    from_ac = self._get_account_by_number(from_number)    
    to_ac = self._get_account_by_number(to_number)    

    if from_ac["id"] == to_ac["id"]:    
        raise ValueError("from and to account must be different")    
    if amount <= 0:    
        raise ValueError("amount must be > 0")    
    if from_ac["balance_cache"] < amount:    
        raise ValueError(f"Insufficient funds in {from_number}")    

    with self.conn:    
        cur = self.conn.execute(    
            "INSERT INTO transfer (from_acct, to_acct, amount, ts, status, ref) VALUES (?,?,?,?,?,?)",    
            (from_ac["id"], to_ac["id"], amount, ts, "POSTED", ref),    
        )    
        transfer_id = cur.lastrowid    

        self._post_entry(from_ac["id"], amount, "DEBIT", ts, ref)    
        self._post_entry(to_ac["id"], amount, "CREDIT", ts, ref)    

        cur = self.conn.execute("SELECT * FROM transfer WHERE id = ?", (transfer_id,))    
        return cur.fetchone(), True

---------- Statement Service ----------

class StatementService:
def init(self, conn):
self.conn = conn

def account_statement(self, account_number: str, start_ts: str, end_ts: str) -> pd.DataFrame:    
    cur = self.conn.execute("SELECT * FROM account WHERE number = ?", (account_number,))    
    account = cur.fetchone()    
    if not account:    
        raise ValueError(f"Account {account_number} not found")    

    cur = self.conn.execute(    
        """    
        SELECT    
          COALESCE(SUM(CASE WHEN kind='CREDIT' THEN amount ELSE 0 END),0)    
        - COALESCE(SUM(CASE WHEN kind='DEBIT'  THEN amount ELSE 0 END),0) AS opening_balance    
        FROM entry    
        WHERE account_id = ? AND ts < ?    
        """,    
        (account["id"], start_ts),    
    )    
    opening_balance = cur.fetchone()["opening_balance"] or 0.0    

    df = pd.read_sql_query(    
        """    
        SELECT ts, ref, kind, amount    
        FROM entry    
        WHERE account_id = ? AND ts >= ? AND ts < ?    
        ORDER BY ts, id    
        """,    
        self.conn,    
        params=(account["id"], start_ts, end_ts),    
    )    

    bal = opening_balance    
    run_balances = []    
    for _, r in df.iterrows():    
        if r["kind"] == "CREDIT":    
            bal += r["amount"]    
        else:    
            bal -= r["amount"]    
        run_balances.append(bal)    
    df["balance_after"] = run_balances    
    return df    

def daily_closing_report(self, day: datetime) -> pd.DataFrame:    
    start = datetime(day.year, day.month, day.day)    
    end = start + timedelta(days=1)    
    start_ts = start.isoformat(timespec="seconds")    
    end_ts = end.isoformat(timespec="seconds")    

    df = pd.read_sql_query(    
        """    
        WITH sums AS (    
          SELECT    
            account_id,    
            SUM(CASE WHEN kind='CREDIT' THEN amount ELSE 0 END) AS total_credits,    
            SUM(CASE WHEN kind='DEBIT'  THEN amount ELSE 0 END) AS total_debits    
          FROM entry    
          WHERE ts >= ? AND ts < ?    
          GROUP BY account_id    
        )    
        SELECT    
          a.number AS account_number,    
          a.holder_name,    
          COALESCE(s.total_credits,0) AS total_credits,    
          COALESCE(s.total_debits,0) AS total_debits,    
          (COALESCE(s.total_credits,0) - COALESCE(s.total_debits,0)) AS net_change,    
          a.balance_cache AS closing_balance    
        FROM account a    
        LEFT JOIN sums s ON s.account_id = a.id    
        ORDER BY a.number;    
        """,    
        self.conn,    
        params=(start_ts, end_ts),    
    )    
    return df

---------- Demo Run ----------

ledger = LedgerService(conn, entry_cache)
statements = StatementService(conn)

today = datetime.now()
start_of_day = datetime(today.year, today.month, today.day).isoformat(timespec="seconds")
end_of_day = (datetime(today.year, today.month, today.day) + timedelta(days=1)).isoformat(timespec="seconds")

1) Open accounts

ledger.open_account("SAV1001", "Gokul", first_deposit=1000.0)
ledger.open_account("SAV1002", "kumar", first_deposit=500.0)

2) Transfers

ledger.transfer("SAV1001", "SAV1002", 200.0, ref="T001")
ledger.transfer("SAV1001", "SAV1002", 200.0, ref="T001")  # duplicate (ignored)
ledger.transfer("SAV1002", "SAV1001", 50.0, ref="T002")

3) Reports

accounts_df = pd.read_sql_query("SELECT * FROM account", conn)
entries_df = pd.read_sql_query(
"SELECT e.id, a.number AS account_number, e.kind, e.amount, e.ts, e.ref "
"FROM entry e JOIN account a ON a.id = e.account_id ORDER BY e.ts, e.id", conn
)
transfers_df = pd.read_sql_query(
"SELECT t.id, af.number AS from_acct, at.number AS to_acct, t.amount, t.ts, t.status, t.ref "
"FROM transfer t JOIN account af ON af.id = t.from_acct JOIN account at ON at.id = t.to_acct", conn
)
stmt1 = statements.account_statement("SAV1001", start_of_day, end_of_day)
stmt2 = statements.account_statement("SAV1002", start_of_day, end_of_day)
closing = statements.daily_closing_report(today)

Print results

print("\n--- Accounts Snapshot ---")
print(accounts_df)

print("\n--- Ledger Entries ---")
print(entries_df)

print("\n--- Transfers ---")
print(transfers_df)

print("\n--- Statement SAV1001 ---")
print(stmt1)

print("\n--- Statement SAV1002 ---")
print(stmt2)

print("\n--- Daily Closing Report ---")
print(closing)