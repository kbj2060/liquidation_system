from fastapi import FastAPI
import sqlite3

app = FastAPI()

DB_PATH = "/home/ubuntu/liquidation_system/data/liquidations.db"

def query(sql, params=()):
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row   # dict처럼 컬럼명 접근 가능
    cur = conn.execute(sql, params)
    rows = [dict(row) for row in cur.fetchall()]
    conn.close()
    return rows

@app.get("/liquidations")
def get_liquidations():
    return query("SELECT * FROM liquidation_events ORDER BY id DESC LIMIT 100")


