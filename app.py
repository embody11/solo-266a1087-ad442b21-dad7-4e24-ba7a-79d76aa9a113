"""地铁首程客流差分隐私查询服务.

- 按日期上传 CSV(乘客ID, 进站, 出站), 每位乘客仅一行
- 选择进/出站集合查询匹配人数, 结果加 Laplace(0, 2) 噪声(安全随机源)
- 每次新查询扣 0.5 隐私预算, 每日(每个数据日期)总额 2
- 相同日期 + 相同站点集合(与顺序、重复无关)复用原结果, 不再扣费
- 首个成功查询锁定当天源数据, 之后拒绝替换
- 扣费 / 保存结果 / 锁定源数据在同一事务中, 要么全部成功要么全部不生效

闸机流水导入(补传 / 更正):

- 导入 CSV(流水ID, 乘客ID, 北京时间, 进/出站, 站名), 单批流水ID 重复即拒绝
- 同流水ID 内容相同则不变, 不同则替换(更正); 未配对流水保留, 补传后重新配对
- 按自然日(北京时间)+ 乘客分组, 组内按时间排序, 同刻按流水ID 字典序;
  进站覆盖未配对进站, 出站与未配对进站成程后清空, 每日每乘客只取首个完成行程
- 更正时间或乘客会重算原、新归属(日期/乘客), 不再成立的首程被删除
- 首次涉及的日期若已有普通 CSV 数据则拒绝整批; 被接管的日期禁止普通 CSV 覆盖
- 任一受影响日已锁定且首程将改变: 指出日期并拒绝整批, 流水与各日数据均不变;
  首程未变则可接收
- 整批在单个事务中生效: 导入与查询并发时, 查询只见整批生效前或后的数据;
  失败或重启不留半批, 已发布查询结果与预算消耗不受影响
"""

import csv
import io
import json
import math
import os
import secrets
import sqlite3
from datetime import datetime, timedelta, timezone

from flask import Flask, g, jsonify, render_template, request

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DB_PATH = os.environ.get("APP_DB", os.path.join(BASE_DIR, "app.db"))

DAILY_BUDGET = 2.0   # 每日隐私预算总额
QUERY_COST = 0.5     # 每次新查询的预算开销
NOISE_SCALE = 2.0    # Laplace(0, 2)

app = Flask(__name__)
_rng = secrets.SystemRandom()  # 安全随机源

SCHEMA = """
CREATE TABLE IF NOT EXISTS passengers (
    date         TEXT NOT NULL,
    passenger_id TEXT NOT NULL,
    in_station   TEXT NOT NULL,
    out_station  TEXT NOT NULL,
    PRIMARY KEY (date, passenger_id)
);

CREATE TABLE IF NOT EXISTS day_state (
    date         TEXT PRIMARY KEY,
    locked       INTEGER NOT NULL DEFAULT 0,
    budget_spent REAL    NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS queries (
    date         TEXT NOT NULL,
    in_key       TEXT NOT NULL,
    out_key      TEXT NOT NULL,
    in_stations  TEXT NOT NULL,
    out_stations TEXT NOT NULL,
    noisy_count  REAL NOT NULL,
    created_at   TEXT NOT NULL,
    PRIMARY KEY (date, in_key, out_key)
);

-- 闸机流水: 补传/更正的原始记录, 未配对的也保留, 供后续重新配对
CREATE TABLE IF NOT EXISTS gate_records (
    record_id    TEXT PRIMARY KEY,
    passenger_id TEXT NOT NULL,
    ts           TEXT NOT NULL,   -- 北京时间, 规范化为 'YYYY-MM-DD HH:MM:SS'
    direction    TEXT NOT NULL CHECK (direction IN ('in', 'out')),
    station      TEXT NOT NULL,
    day          TEXT NOT NULL    -- 自然日(北京时间) 'YYYY-MM-DD'
);

CREATE INDEX IF NOT EXISTS idx_gate_records_pid_day
    ON gate_records (passenger_id, day, ts, record_id);

-- 已由闸机流水接管的日期: 禁止普通 CSV 覆盖
CREATE TABLE IF NOT EXISTS managed_dates (
    date TEXT PRIMARY KEY
);
"""


def init_db():
    os.makedirs(os.path.dirname(DB_PATH) or ".", exist_ok=True)
    conn = sqlite3.connect(DB_PATH, timeout=30, isolation_level=None)
    try:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.executescript(SCHEMA)
    finally:
        conn.close()


init_db()


def get_db():
    """每个请求一个连接; autocommit 模式, 事务用显式 BEGIN IMMEDIATE."""
    if "db" not in g:
        conn = sqlite3.connect(DB_PATH, timeout=30, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout=30000")
        g.db = conn
    return g.db


@app.teardown_appcontext
def close_db(_exc):
    conn = g.pop("db", None)
    if conn is not None:
        conn.close()


# ---------------------------------------------------------------- 工具函数

def laplace_noise(scale=NOISE_SCALE):
    """用安全随机源生成 Laplace(0, scale) 噪声(逆变换采样)."""
    u = _rng.random() - 0.5  # [-0.5, 0.5)
    if u == 0.0:
        return 0.0
    return -scale * math.copysign(1.0, u) * math.log1p(-2.0 * abs(u))


def normalize_date(raw):
    """校验并规范化日期为 YYYY-MM-DD; 非法返回 None."""
    if not raw:
        return None
    raw = raw.strip()
    for fmt in ("%Y-%m-%d", "%Y/%m/%d"):
        try:
            return datetime.strptime(raw, fmt).strftime("%Y-%m-%d")
        except ValueError:
            continue
    return None


def canon_key(stations):
    """站点集合的规范化表示: 去空白、去重、排序, 与顺序和重复选择无关."""
    return json.dumps(sorted({s.strip() for s in stations if s and s.strip()}),
                      ensure_ascii=False)


def parse_station_list(value):
    """接受 JSON 数组或分隔符(逗号/顿号/分号/空白/换行)分隔的字符串."""
    if value is None:
        return []
    if isinstance(value, (list, tuple)):
        items = [str(v) for v in value]
    else:
        text = str(value)
        for sep in ("，", "、", "；", ";", "\n", "\t", " "):
            text = text.replace(sep, ",")
        items = text.split(",")
    seen, out = set(), []
    for item in items:
        s = item.strip()
        if s and s not in seen:
            seen.add(s)
            out.append(s)
    return out


HEADER_ALIASES = {
    "passenger": {"乘客id", "passenger_id", "passengerid", "passenger", "id", "乘客编号"},
    "in": {"进站", "in_station", "instation", "entry", "entry_station", "入站", "进站站点"},
    "out": {"出站", "out_station", "outstation", "exit", "exit_station", "出站站点"},
}


def parse_csv_text(text):
    """解析 CSV 文本, 返回 [(passenger_id, in_station, out_station), ...].

    支持带表头(中/英文列名)或无表头(按 乘客ID,进站,出站 顺序)两种格式.
    乘客ID 重复或字段为空时抛出 ValueError.
    """
    reader = csv.reader(io.StringIO(text))
    rows = [r for r in reader if any(cell.strip() for cell in r)]
    if not rows:
        raise ValueError("CSV 内容为空")

    first = [c.strip().lower() for c in rows[0]]
    col_idx = {}
    for field, aliases in HEADER_ALIASES.items():
        for i, name in enumerate(first):
            if name in aliases:
                col_idx[field] = i
                break

    has_header = len(col_idx) == 3
    if not has_header:
        if col_idx:
            raise ValueError("CSV 表头无法完整识别, 请使用: 乘客ID, 进站, 出站")
        if len(first) < 3:
            raise ValueError("CSV 至少需要 3 列: 乘客ID, 进站, 出站")
        col_idx = {"passenger": 0, "in": 1, "out": 2}

    data_rows = rows[1:] if has_header else rows
    result, seen = [], set()
    for offset, r in enumerate(data_rows):
        lineno = offset + (2 if has_header else 1)
        if max(col_idx.values()) >= len(r):
            raise ValueError(f"第 {lineno} 行列数不足")
        pid = r[col_idx["passenger"]].strip()
        in_s = r[col_idx["in"]].strip()
        out_s = r[col_idx["out"]].strip()
        if not pid or not in_s or not out_s:
            raise ValueError(f"第 {lineno} 行存在空字段")
        if pid in seen:
            raise ValueError(f"乘客ID 重复: {pid}(每位乘客仅允许一行)")
        seen.add(pid)
        result.append((pid, in_s, out_s))
    if not result:
        raise ValueError("CSV 无有效数据行")
    return result


def get_payload():
    if request.is_json:
        body = request.get_json(silent=True)
        if isinstance(body, dict):
            return body
    return request.form


# ---------------------------------------------------------------- 闸机流水

BEIJING = timezone(timedelta(hours=8))  # 北京时间 UTC+8

_TIME_FORMATS = (
    "%Y-%m-%d %H:%M:%S%z", "%Y-%m-%dT%H:%M:%S%z",
    "%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S",
    "%Y-%m-%d %H:%M", "%Y-%m-%dT%H:%M",
    "%Y/%m/%d %H:%M:%S", "%Y/%m/%d %H:%M",
    "%Y-%m-%d", "%Y/%m/%d",
)


def parse_beijing_time(raw):
    """解析北京时间, 返回 (规范化时间 'YYYY-MM-DD HH:MM:SS', 自然日 'YYYY-MM-DD').

    不带时区一律按北京时间(UTC+8)理解; 带时区的先换算成北京时间再取自然日.
    无法解析返回 None.
    """
    s = (raw or "").strip()
    if not s:
        return None
    dt = None
    iso = s[:-1] + "+00:00" if s.endswith(("Z", "z")) else s
    try:
        dt = datetime.fromisoformat(iso)
    except ValueError:
        for fmt in _TIME_FORMATS:
            try:
                dt = datetime.strptime(s, fmt)
                break
            except ValueError:
                continue
    if dt is None:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=BEIJING)
    dt = dt.astimezone(BEIJING).replace(microsecond=0)
    return dt.strftime("%Y-%m-%d %H:%M:%S"), dt.strftime("%Y-%m-%d")


DIRECTION_MAP = {
    "in": "in", "entry": "in", "enter": "in",
    "进": "in", "进站": "in", "入": "in", "入站": "in", "进闸": "in",
    "out": "out", "exit": "out", "leave": "out",
    "出": "out", "出站": "out", "出闸": "out",
}

RECORD_HEADER_ALIASES = {
    "record": {"流水id", "流水号", "record_id", "recordid", "record",
               "交易id", "transaction_id", "txn_id", "id"},
    "passenger": {"乘客id", "passenger_id", "passengerid", "passenger", "乘客编号"},
    "time": {"北京时间", "时间", "time", "datetime", "timestamp",
             "交易时间", "发生时间", "日期时间"},
    "direction": {"进/出站", "进出站", "进/出", "方向", "类型",
                  "direction", "inout", "in/out"},
    "station": {"站名", "station", "station_name", "站点", "车站", "站点名称"},
}

RECORD_COLUMNS = "流水ID, 乘客ID, 北京时间, 进/出站, 站名"


def parse_records_csv(text):
    """解析闸机流水 CSV, 返回 [dict(record_id, passenger_id, ts, day, direction, station)].

    支持带表头(中/英文列名)或无表头(按 流水ID,乘客ID,北京时间,进/出站,站名 顺序).
    单批内流水ID 重复、字段为空、时间或方向无法识别时抛出 ValueError.
    """
    reader = csv.reader(io.StringIO(text.lstrip("﻿")))
    rows = [r for r in reader if any(cell.strip() for cell in r)]
    if not rows:
        raise ValueError("CSV 内容为空")

    first = [c.strip().lower() for c in rows[0]]
    col_idx = {}
    for field, aliases in RECORD_HEADER_ALIASES.items():
        for i, name in enumerate(first):
            if name in aliases:
                col_idx[field] = i
                break

    has_header = len(col_idx) == 5
    if not has_header:
        if col_idx:
            raise ValueError(f"CSV 表头无法完整识别, 请使用: {RECORD_COLUMNS}")
        if len(first) < 5:
            raise ValueError(f"CSV 至少需要 5 列: {RECORD_COLUMNS}")
        col_idx = {"record": 0, "passenger": 1, "time": 2, "direction": 3, "station": 4}

    data_rows = rows[1:] if has_header else rows
    result, seen = [], set()
    for offset, r in enumerate(data_rows):
        lineno = offset + (2 if has_header else 1)
        if max(col_idx.values()) >= len(r):
            raise ValueError(f"第 {lineno} 行列数不足")
        rid = r[col_idx["record"]].strip()
        pid = r[col_idx["passenger"]].strip()
        raw_time = r[col_idx["time"]].strip()
        raw_dir = r[col_idx["direction"]].strip()
        station = r[col_idx["station"]].strip()
        if not rid or not pid or not raw_time or not raw_dir or not station:
            raise ValueError(f"第 {lineno} 行存在空字段")
        if rid in seen:
            raise ValueError(f"流水ID 重复: {rid}(单批内不允许重复)")
        seen.add(rid)
        parsed = parse_beijing_time(raw_time)
        if parsed is None:
            raise ValueError(f"第 {lineno} 行北京时间无法解析: {raw_time}")
        ts, day = parsed
        direction = DIRECTION_MAP.get(raw_dir.lower())
        if direction is None:
            raise ValueError(
                f"第 {lineno} 行进/出站取值无法识别: {raw_dir}(应为 进/出 或 进站/出站)")
        result.append({"record_id": rid, "passenger_id": pid, "ts": ts, "day": day,
                       "direction": direction, "station": station})
    if not result:
        raise ValueError("CSV 无有效数据行")
    return result


def compute_first_trip(conn, passenger_id, day):
    """重算某乘客某自然日的首个完成行程, 返回 (进站, 出站) 或 None.

    组内按 (时间, 流水ID 字典序) 排序; 进站覆盖未配对进站,
    出站与未配对进站成程后清空; 只取首个完成行程.
    """
    rows = conn.execute(
        "SELECT direction, station FROM gate_records"
        " WHERE passenger_id = ? AND day = ? ORDER BY ts, record_id",
        (passenger_id, day)).fetchall()
    pending_in = None
    for r in rows:
        if r["direction"] == "in":
            pending_in = r["station"]  # 覆盖未配对进站
        elif pending_in is not None:
            return pending_in, r["station"]  # 成程后清空; 每日只取首个完成行程
    return None



# ---------------------------------------------------------------- 页面

@app.get("/")
def index():
    return render_template("index.html",
                           daily_budget=DAILY_BUDGET, query_cost=QUERY_COST)


# ---------------------------------------------------------------- 上传

@app.post("/upload")
def upload():
    payload = get_payload()
    date = normalize_date(payload.get("date", ""))
    if not date:
        return jsonify(ok=False, error="日期缺失或格式不正确(应为 YYYY-MM-DD)"), 400

    text = None
    file = request.files.get("file")
    if file is not None and file.filename:
        try:
            text = file.read().decode("utf-8-sig")
        except UnicodeDecodeError:
            return jsonify(ok=False, error="CSV 文件编码必须是 UTF-8"), 400
    elif payload.get("csv"):
        text = payload.get("csv")
    if text is None:
        return jsonify(ok=False, error="请上传 CSV 文件或提供 csv 文本"), 400

    try:
        rows = parse_csv_text(text)
    except ValueError as exc:
        return jsonify(ok=False, error=str(exc)), 400

    conn = get_db()
    conn.execute("BEGIN IMMEDIATE")
    try:
        managed = conn.execute(
            "SELECT 1 FROM managed_dates WHERE date = ?", (date,)).fetchone()
        if managed:
            conn.execute("ROLLBACK")
            return jsonify(ok=False,
                         error=f"{date} 已由闸机流水接管, 禁止普通 CSV 覆盖"), 409
        state = conn.execute(
            "SELECT locked FROM day_state WHERE date = ?", (date,)).fetchone()
        if state and state["locked"]:
            conn.execute("ROLLBACK")
            return jsonify(ok=False,
                         error=f"{date} 的源数据已被首个成功查询锁定, 拒绝替换"), 409
        # 未锁定: 整日替换
        conn.execute("DELETE FROM passengers WHERE date = ?", (date,))
        conn.executemany(
            "INSERT INTO passengers (date, passenger_id, in_station, out_station)"
            " VALUES (?, ?, ?, ?)",
            [(date, pid, in_s, out_s) for pid, in_s, out_s in rows])
        conn.execute("COMMIT")
    except Exception:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        raise

    return jsonify(ok=True, date=date, rows=len(rows),
                   message=f"已替换 {date} 的源数据, 共 {len(rows)} 行")


# ---------------------------------------------------------------- 流水导入

@app.get("/import")
def import_page():
    return render_template("import.html")


@app.post("/import")
def import_records():
    """导入闸机流水(补传/更正), 整批在单个事务中生效或整体回滚."""
    payload = get_payload()
    text = None
    file = request.files.get("file")
    if file is not None and file.filename:
        try:
            text = file.read().decode("utf-8-sig")
        except UnicodeDecodeError:
            return jsonify(ok=False, error="CSV 文件编码必须是 UTF-8"), 400
    elif payload.get("csv"):
        text = payload.get("csv")
    if text is None:
        return jsonify(ok=False, error="请上传 CSV 文件或提供 csv 文本"), 400

    try:
        records = parse_records_csv(text)
    except ValueError as exc:
        return jsonify(ok=False, error=str(exc)), 400

    conn = get_db()
    conn.execute("BEGIN IMMEDIATE")
    try:
        inserted = replaced = unchanged = 0
        affected = set()  # (passenger_id, day) 需要重算首程的归属
        for rec in records:
            old = conn.execute(
                "SELECT passenger_id, ts, direction, station, day FROM gate_records"
                " WHERE record_id = ?", (rec["record_id"],)).fetchone()
            if old is None:
                conn.execute(
                    "INSERT INTO gate_records"
                    " (record_id, passenger_id, ts, direction, station, day)"
                    " VALUES (?, ?, ?, ?, ?, ?)",
                    (rec["record_id"], rec["passenger_id"], rec["ts"],
                     rec["direction"], rec["station"], rec["day"]))
                inserted += 1
                affected.add((rec["passenger_id"], rec["day"]))
            elif (old["passenger_id"] == rec["passenger_id"]
                  and old["ts"] == rec["ts"]
                  and old["direction"] == rec["direction"]
                  and old["station"] == rec["station"]):
                unchanged += 1  # 同ID同内容: 不变
            else:
                conn.execute(
                    "UPDATE gate_records SET passenger_id = ?, ts = ?,"
                    " direction = ?, station = ?, day = ? WHERE record_id = ?",
                    (rec["passenger_id"], rec["ts"], rec["direction"],
                     rec["station"], rec["day"], rec["record_id"]))
                replaced += 1  # 同ID不同内容: 替换(更正)
                affected.add((old["passenger_id"], old["day"]))   # 原归属
                affected.add((rec["passenger_id"], rec["day"]))   # 新归属

        affected_dates = sorted({day for _, day in affected})

        # 首次涉及的日期若已有普通 CSV 数据, 拒绝整批
        for day in affected_dates:
            if conn.execute(
                    "SELECT 1 FROM managed_dates WHERE date = ?", (day,)).fetchone():
                continue
            n = conn.execute(
                "SELECT COUNT(*) AS c FROM passengers WHERE date = ?",
                (day,)).fetchone()["c"]
            if n > 0:
                conn.execute("ROLLBACK")
                return jsonify(ok=False,
                             error=f"{day} 已有普通 CSV 首程数据, 拒绝整批导入;"
                                   " 原流水与所有日期数据均未改变"), 409

        # 重算受影响 (乘客, 日期) 的首程, 收集首程变化
        plans = []      # (date, passenger_id, new_trip|None)
        changes = {}    # date -> {"added", "updated", "removed"}
        for pid, day in sorted(affected):
            new_trip = compute_first_trip(conn, pid, day)
            old_row = conn.execute(
                "SELECT in_station, out_station FROM passengers"
                " WHERE date = ? AND passenger_id = ?", (day, pid)).fetchone()
            if new_trip is None and old_row is None:
                continue
            if (new_trip is not None and old_row is not None
                    and old_row["in_station"] == new_trip[0]
                    and old_row["out_station"] == new_trip[1]):
                continue
            plans.append((day, pid, new_trip))
            c = changes.setdefault(day, {"added": 0, "updated": 0, "removed": 0})
            if old_row is None:
                c["added"] += 1
            elif new_trip is None:
                c["removed"] += 1
            else:
                c["updated"] += 1

        # 任一受影响日已锁定且首程将改变: 指出日期, 拒绝整批
        locked_changed = []
        for day in sorted(changes):
            state = conn.execute(
                "SELECT locked FROM day_state WHERE date = ?", (day,)).fetchone()
            if state and state["locked"]:
                locked_changed.append(day)
        if locked_changed:
            conn.execute("ROLLBACK")
            return jsonify(ok=False,
                         error="以下日期已锁定且首程数据将改变, 拒绝整批: "
                               + "、".join(locked_changed)
                               + "; 原流水与所有日期数据均未改变",
                         locked_dates=locked_changed), 409

        # 应用首程变化: 生成/更新三列首程数据, 删除不再成立的首程
        for day, pid, new_trip in plans:
            if new_trip is None:
                conn.execute(
                    "DELETE FROM passengers WHERE date = ? AND passenger_id = ?",
                    (day, pid))
            else:
                conn.execute(
                    "INSERT INTO passengers (date, passenger_id, in_station, out_station)"
                    " VALUES (?, ?, ?, ?)"
                    " ON CONFLICT(date, passenger_id) DO UPDATE SET"
                    " in_station = excluded.in_station,"
                    " out_station = excluded.out_station",
                    (day, pid, new_trip[0], new_trip[1]))

        # 涉及日期由闸机流水接管, 之后禁止普通 CSV 覆盖
        for day in affected_dates:
            conn.execute(
                "INSERT OR IGNORE INTO managed_dates (date) VALUES (?)", (day,))

        conn.execute("COMMIT")
    except Exception:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        raise

    summary = (f"接收 {len(records)} 条流水: 新增 {inserted}, "
               f"替换 {replaced}, 不变 {unchanged}")
    if changes:
        detail = "; ".join(
            f"{d} 首程新增 {c['added']}/更新 {c['updated']}/删除 {c['removed']}"
            for d, c in sorted(changes.items()))
        message = f"{summary}; 首程变化: {detail}"
    else:
        message = f"{summary}; 首程数据无变化"
    return jsonify(ok=True, total=len(records),
                   inserted=inserted, replaced=replaced, unchanged=unchanged,
                   affected_dates=affected_dates,
                   changes={d: changes.get(d, {"added": 0, "updated": 0, "removed": 0})
                            for d in affected_dates},
                   message=message)


# ---------------------------------------------------------------- 查询

@app.post("/query")
def query():
    payload = get_payload()
    date = normalize_date(payload.get("date", ""))
    if not date:
        return jsonify(ok=False, error="日期缺失或格式不正确(应为 YYYY-MM-DD)"), 400

    in_stations = parse_station_list(payload.get("in_stations"))
    out_stations = parse_station_list(payload.get("out_stations"))
    if not in_stations or not out_stations:
        return jsonify(ok=False, error="进站集合与出站集合均不能为空"), 400

    in_key, out_key = canon_key(in_stations), canon_key(out_stations)
    conn = get_db()

    # 快速路径: 已存在的结果直接复用, 不扣费(只读, 无需写事务)
    cached = conn.execute(
        "SELECT noisy_count, in_stations, out_stations FROM queries"
        " WHERE date = ? AND in_key = ? AND out_key = ?",
        (date, in_key, out_key)).fetchone()
    if cached:
        return jsonify(ok=True, date=date,
                       in_stations=json.loads(cached["in_stations"]),
                       out_stations=json.loads(cached["out_stations"]),
                       noisy_count=cached["noisy_count"], cached=True)

    # 新查询: 扣费 + 保存结果 + 锁定源数据必须在同一事务中
    conn.execute("BEGIN IMMEDIATE")
    try:
        # 事务内复查, 保证并发下相同查询只生成一份结果
        cached = conn.execute(
            "SELECT noisy_count, in_stations, out_stations FROM queries"
            " WHERE date = ? AND in_key = ? AND out_key = ?",
            (date, in_key, out_key)).fetchone()
        if cached:
            conn.execute("COMMIT")
            return jsonify(ok=True, date=date,
                           in_stations=json.loads(cached["in_stations"]),
                           out_stations=json.loads(cached["out_stations"]),
                           noisy_count=cached["noisy_count"], cached=True)

        state = conn.execute(
            "SELECT budget_spent FROM day_state WHERE date = ?", (date,)).fetchone()
        spent = state["budget_spent"] if state else 0.0
        if spent + QUERY_COST > DAILY_BUDGET + 1e-9:
            conn.execute("ROLLBACK")
            return jsonify(ok=False,
                           error=f"{date} 当日隐私预算不足"
                                 f"(已用 {spent:g}/{DAILY_BUDGET:g}, 本次需 {QUERY_COST:g}),"
                                 " 不返回新结果"), 403

        placeholders_in = ",".join("?" for _ in in_stations)
        placeholders_out = ",".join("?" for _ in out_stations)
        true_count = conn.execute(
            f"SELECT COUNT(*) AS c FROM passengers"
            f" WHERE date = ? AND in_station IN ({placeholders_in})"
            f" AND out_station IN ({placeholders_out})",
            [date, *in_stations, *out_stations]).fetchone()["c"]

        noisy_count = true_count + laplace_noise()
        now = datetime.now(timezone.utc).isoformat()
        conn.execute(
            "INSERT INTO queries (date, in_key, out_key, in_stations, out_stations,"
            " noisy_count, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
            (date, in_key, out_key, json.dumps(in_stations, ensure_ascii=False),
             json.dumps(out_stations, ensure_ascii=False), noisy_count, now))
        conn.execute(
            "INSERT INTO day_state (date, locked, budget_spent) VALUES (?, 1, ?)"
            " ON CONFLICT(date) DO UPDATE SET locked = 1,"
            " budget_spent = budget_spent + excluded.budget_spent",
            (date, QUERY_COST))
        conn.execute("COMMIT")
    except Exception:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        raise

    return jsonify(ok=True, date=date, in_stations=in_stations,
                   out_stations=out_stations, noisy_count=noisy_count,
                   cached=False,
                   budget_remaining=round(DAILY_BUDGET - spent - QUERY_COST, 10))


# ---------------------------------------------------------------- 状态接口

@app.get("/api/stations")
def api_stations():
    date = normalize_date(request.args.get("date", ""))
    if not date:
        return jsonify(ok=False, error="日期缺失或格式不正确"), 400
    conn = get_db()
    rows = conn.execute(
        "SELECT in_station AS s FROM passengers WHERE date = ?"
        " UNION SELECT out_station FROM passengers WHERE date = ? ORDER BY s",
        (date, date)).fetchall()
    return jsonify(ok=True, date=date, stations=[r["s"] for r in rows])


@app.get("/api/status")
def api_status():
    date = normalize_date(request.args.get("date", ""))
    if not date:
        return jsonify(ok=False, error="日期缺失或格式不正确"), 400
    conn = get_db()
    state = conn.execute(
        "SELECT locked, budget_spent FROM day_state WHERE date = ?", (date,)).fetchone()
    rows = conn.execute(
        "SELECT COUNT(*) AS c FROM passengers WHERE date = ?", (date,)).fetchone()["c"]
    managed = conn.execute(
        "SELECT 1 FROM managed_dates WHERE date = ?", (date,)).fetchone()
    gate_records = conn.execute(
        "SELECT COUNT(*) AS c FROM gate_records WHERE day = ?", (date,)).fetchone()["c"]
    spent = state["budget_spent"] if state else 0.0
    return jsonify(ok=True, date=date,
                   locked=bool(state and state["locked"]),
                   managed=bool(managed),
                   rows=rows,
                   gate_records=gate_records,
                   budget_spent=spent,
                   budget_remaining=round(DAILY_BUDGET - spent, 10),
                   daily_budget=DAILY_BUDGET, query_cost=QUERY_COST)


@app.get("/api/queries")
def api_queries():
    date = normalize_date(request.args.get("date", ""))
    if not date:
        return jsonify(ok=False, error="日期缺失或格式不正确"), 400
    conn = get_db()
    rows = conn.execute(
        "SELECT in_stations, out_stations, noisy_count, created_at"
        " FROM queries WHERE date = ? ORDER BY created_at, rowid", (date,)).fetchall()
    return jsonify(ok=True, date=date, queries=[
        {"in_stations": json.loads(r["in_stations"]),
         "out_stations": json.loads(r["out_stations"]),
         "noisy_count": r["noisy_count"],
         "created_at": r["created_at"]} for r in rows])


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 8000)), threaded=True)
