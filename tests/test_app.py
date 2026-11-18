import os
import sqlite3
import tempfile
import threading

import pytest

_tmpdir = tempfile.mkdtemp(prefix="metrodp-")
os.environ["APP_DB"] = os.path.join(_tmpdir, "test.db")

import app as app_module  # noqa: E402

CSV_V1 = "乘客ID,进站,出站\np1,A,X\np2,A,X\np3,B,X\np4,A,Y\np5,C,Z\n"
CSV_V2 = "乘客ID,进站,出站\np1,A,X\np2,B,Y\n"


@pytest.fixture(autouse=True)
def clean_db():
    conn = sqlite3.connect(os.environ["APP_DB"])
    conn.executescript("DELETE FROM queries; DELETE FROM day_state; DELETE FROM passengers;"
                       " DELETE FROM gate_records; DELETE FROM managed_dates;")
    conn.close()
    yield


@pytest.fixture
def client():
    return app_module.app.test_client()


def upload(client, date, csv_text):
    return client.post("/upload", data={"date": date, "csv": csv_text})


def import_records(client, csv_text):
    return client.post("/import", data={"csv": csv_text})


def query(client, date, ins, outs):
    return client.post("/query", json={"date": date, "in_stations": ins,
                                       "out_stations": outs})


def status(client, date):
    return client.get(f"/api/status?date={date}").get_json()


def first_trips(date):
    """直接读库, 返回 {passenger_id: (in_station, out_station)}."""
    conn = sqlite3.connect(os.environ["APP_DB"])
    rows = conn.execute(
        "SELECT passenger_id, in_station, out_station FROM passengers"
        " WHERE date = ?", (date,)).fetchall()
    conn.close()
    return {pid: (i, o) for pid, i, o in rows}


def gate_record_count():
    conn = sqlite3.connect(os.environ["APP_DB"])
    n = conn.execute("SELECT COUNT(*) FROM gate_records").fetchone()[0]
    conn.close()
    return n


# ------------------------------------------------------------- 上传与锁定

def test_upload_ok_and_replace_before_lock(client):
    r = upload(client, "2026-11-01", CSV_V1)
    assert r.status_code == 200 and r.get_json()["rows"] == 5
    # 锁定前可整日替换
    r = upload(client, "2026-11-01", CSV_V2)
    assert r.status_code == 200 and r.get_json()["rows"] == 2
    st = status(client, "2026-11-01")
    assert st["rows"] == 2 and not st["locked"]


def test_upload_rejected_after_lock(client):
    upload(client, "2026-11-02", CSV_V1)
    r = query(client, "2026-11-02", ["A"], ["X"])
    assert r.status_code == 200
    r = upload(client, "2026-11-02", CSV_V2)
    assert r.status_code == 409
    assert "锁定" in r.get_json()["error"]
    # 源数据未被改动
    assert status(client, "2026-11-02")["rows"] == 5


def test_duplicate_passenger_rejected(client):
    r = upload(client, "2026-11-03", "乘客ID,进站,出站\np1,A,X\np1,B,Y\n")
    assert r.status_code == 400
    assert "重复" in r.get_json()["error"]


def test_csv_without_header_and_english_header(client):
    r = upload(client, "2026-11-04", "p1,A,X\np2,B,Y\n")
    assert r.status_code == 200 and r.get_json()["rows"] == 2
    r = upload(client, "2026-11-05", "passenger_id,in_station,out_station\np1,A,X\n")
    assert r.status_code == 200 and r.get_json()["rows"] == 1


# ------------------------------------------------------------- 查询与缓存

def test_query_returns_noisy_only(client):
    upload(client, "2026-11-06", CSV_V1)
    r = query(client, "2026-11-06", ["A"], ["X"])
    body = r.get_json()
    assert r.status_code == 200 and body["ok"]
    assert isinstance(body["noisy_count"], float)
    assert "true_count" not in body and "count" not in body
    assert status(client, "2026-11-06")["budget_spent"] == 0.5
    assert status(client, "2026-11-06")["locked"]


def test_same_query_reused_regardless_of_order_and_duplicates(client):
    upload(client, "2026-11-07", CSV_V1)
    r1 = query(client, "2026-11-07", ["A", "B"], ["X", "Y"]).get_json()
    r2 = query(client, "2026-11-07", ["B", "A", "A"], ["Y", "X", "X"]).get_json()
    assert r1["noisy_count"] == r2["noisy_count"]
    assert r2["cached"] is True
    # 第二次未扣费
    assert status(client, "2026-11-07")["budget_spent"] == 0.5


def test_budget_limit_four_queries(client):
    upload(client, "2026-11-08", CSV_V1)
    ok, rejected = 0, 0
    for i in range(6):
        r = query(client, "2026-11-08", [f"S{i}"], ["X"])
        if r.status_code == 200:
            ok += 1
        else:
            rejected += 1
            assert r.status_code == 403
            assert "预算不足" in r.get_json()["error"]
    assert ok == 4 and rejected == 2  # 2 / 0.5 = 4
    assert status(client, "2026-11-08")["budget_spent"] == 2.0
    # 预算用完后, 已缓存的查询仍然返回原值
    r = query(client, "2026-11-08", ["S0"], ["X"])
    assert r.status_code == 200 and r.get_json()["cached"] is True


def test_budget_is_per_date(client):
    upload(client, "2026-11-09", CSV_V1)
    upload(client, "2026-11-10", CSV_V1)
    for _ in range(4):
        assert query(client, "2026-11-09", [f"S{_}"], ["X"]).status_code == 200
    # 另一个日期仍有完整预算
    assert query(client, "2026-11-10", ["S0"], ["X"]).status_code == 200


# ------------------------------------------------------------- 并发

def test_concurrent_distinct_queries_never_overspend(client):
    upload(client, "2026-11-11", CSV_V1)
    results = []

    def worker(i):
        c = app_module.app.test_client()
        results.append(query(c, "2026-11-11", [f"T{i}"], ["X"]).status_code)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(12)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert results.count(200) == 4
    assert results.count(403) == 8
    assert status(client, "2026-11-11")["budget_spent"] == 2.0


def test_concurrent_identical_query_single_result(client):
    upload(client, "2026-11-12", CSV_V1)
    bodies = []

    def worker():
        c = app_module.app.test_client()
        bodies.append(query(c, "2026-11-12", ["A", "B"], ["X"]).get_json())

    threads = [threading.Thread(target=worker) for _ in range(10)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert all(b["ok"] for b in bodies)
    assert len({b["noisy_count"] for b in bodies}) == 1  # 只有一份结果
    assert status(client, "2026-11-12")["budget_spent"] == 0.5  # 只扣一次
    conn = sqlite3.connect(os.environ["APP_DB"])
    n = conn.execute("SELECT COUNT(*) FROM queries WHERE date='2026-11-12'").fetchone()[0]
    conn.close()
    assert n == 1


# ------------------------------------------------------------- 持久化

def test_restart_keeps_results_and_budget(client):
    upload(client, "2026-11-13", CSV_V1)
    r1 = query(client, "2026-11-13", ["A"], ["X"]).get_json()
    # 模拟重启: 重新初始化数据库连接(文件不变)
    app_module.init_db()
    client2 = app_module.app.test_client()
    r2 = query(client2, "2026-11-13", ["A"], ["X"]).get_json()
    assert r2["cached"] is True and r2["noisy_count"] == r1["noisy_count"]
    assert status(client2, "2026-11-13")["budget_spent"] == 0.5
    # 重启后上传仍被拒绝
    assert upload(client2, "2026-11-13", CSV_V2).status_code == 409


# ------------------------------------------------------------- 噪声分布

def test_laplace_noise_distribution():
    samples = [app_module.laplace_noise() for _ in range(20000)]
    mean = sum(samples) / len(samples)
    var = sum((s - mean) ** 2 for s in samples) / len(samples)
    assert abs(mean) < 0.1            # 均值 ≈ 0
    assert abs(var - 8.0) < 0.8       # Laplace(0,2) 方差 = 2 * 2^2 = 8


# ------------------------------------------------------------- 流水导入: 配对规则

REC_HEADER = "流水ID,乘客ID,北京时间,进/出站,站名\n"


def test_import_basic_pairing_rules(client):
    csv_text = REC_HEADER + "\n".join([
        "r01,p1,2026-11-01 08:00:00,进,A",   # p1: 完整一程 A->X
        "r02,p1,2026-11-01 08:30:00,出,X",
        "r03,p2,2026-11-01 08:00:00,进,B",   # p2: 进站覆盖未配对进站 -> C->Y
        "r04,p2,2026-11-01 08:05:00,进,C",
        "r05,p2,2026-11-01 08:40:00,出,Y",
        "r06,p3,2026-11-01 08:00:00,出,Z",   # p3: 无配对出站被忽略, 之后 D->E
        "r07,p3,2026-11-01 08:10:00,进,D",
        "r08,p3,2026-11-01 08:50:00,出,E",
        "r09,p4,2026-11-01 08:00:00,进,A",   # p4: 未配对进站, 保留但无首程
        "r10,p5,2026-11-01 08:00:00,进,F",   # p5: 两程只取首个 F->G
        "r11,p5,2026-11-01 08:30:00,出,G",
        "r12,p5,2026-11-01 09:00:00,进,H",
        "r13,p5,2026-11-01 09:30:00,出,I",
        # p6: 同刻按流水ID 字典序 -> k1(出) 先于 k2(进), 不成程
        "k2,p6,2026-11-01 08:00:00,进,J",
        "k1,p6,2026-11-01 08:00:00,出,K",
        # p7: 同刻按流水ID 字典序 -> m1(进) 先于 m2(出), 成程 L->M
        "m2,p7,2026-11-01 08:00:00,出,M",
        "m1,p7,2026-11-01 08:00:00,进,L",
    ]) + "\n"
    r = import_records(client, csv_text)
    body = r.get_json()
    assert r.status_code == 200 and body["ok"]
    assert body["inserted"] == 17 and body["replaced"] == 0 and body["unchanged"] == 0
    assert body["affected_dates"] == ["2026-11-01"]
    assert body["changes"]["2026-11-01"] == {"added": 5, "updated": 0, "removed": 0}

    trips = first_trips("2026-11-01")
    assert trips == {"p1": ("A", "X"), "p2": ("C", "Y"), "p3": ("D", "E"),
                     "p5": ("F", "G"), "p7": ("L", "M")}
    # 未配对流水保留在库中
    assert gate_record_count() == 17
    st = status(client, "2026-11-01")
    assert st["managed"] and st["gate_records"] == 17 and st["rows"] == 5


def test_import_idempotent_same_content_unchanged(client):
    csv_text = REC_HEADER + "r1,p1,2026-11-01 08:00:00,进,A\nr2,p1,2026-11-01 08:30:00,出,X\n"
    r1 = import_records(client, csv_text).get_json()
    assert r1["changes"]["2026-11-01"]["added"] == 1
    # 同ID同内容: 不变, 首程无变化
    r2 = import_records(client, csv_text).get_json()
    assert r2["inserted"] == 0 and r2["replaced"] == 0 and r2["unchanged"] == 2
    assert r2["affected_dates"] == [] and r2["changes"] == {}
    assert first_trips("2026-11-01") == {"p1": ("A", "X")}
    # 时间写法不同但规范化后相同, 也算内容相同
    r3 = import_records(client, REC_HEADER + "r1,p1,2026/11/01 08:00,进站,A\n").get_json()
    assert r3["unchanged"] == 1 and r3["changes"] == {}


def test_import_unpaired_retained_and_completed_by_later_batch(client):
    r1 = import_records(client, REC_HEADER + "r1,p1,2026-11-01 08:00:00,进,A\n")
    assert r1.status_code == 200
    assert first_trips("2026-11-01") == {}   # 未配对, 无首程
    assert gate_record_count() == 1          # 未配对流水保留
    # 补传出站后重新配对成程
    r2 = import_records(client, REC_HEADER + "r2,p1,2026-11-01 09:00:00,出,X\n")
    body = r2.get_json()
    assert body["changes"]["2026-11-01"] == {"added": 1, "updated": 0, "removed": 0}
    assert first_trips("2026-11-01") == {"p1": ("A", "X")}


def test_import_correction_recomputes_old_and_new_attribution(client):
    import_records(client, REC_HEADER +
                   "r1,p1,2026-11-01 08:00:00,进,A\n"
                   "r2,p1,2026-11-01 08:30:00,出,X\n")
    assert first_trips("2026-11-01") == {"p1": ("A", "X")}

    # 更正时间: r2 改到 11-02 -> 原日首程不再成立被删除, 两日重算
    r = import_records(client, REC_HEADER + "r2,p1,2026-11-02 08:30:00,出,X\n")
    body = r.get_json()
    assert body["replaced"] == 1
    assert set(body["affected_dates"]) == {"2026-11-01", "2026-11-02"}
    assert body["changes"]["2026-11-01"] == {"added": 0, "updated": 0, "removed": 1}
    assert first_trips("2026-11-01") == {}   # 不再成立的首程已删除
    assert first_trips("2026-11-02") == {}   # r2 是孤立出站, 不成程
    # 补传 11-02 的进站后, 新归属成程
    import_records(client, REC_HEADER + "r3,p1,2026-11-02 08:00:00,进,B\n")
    assert first_trips("2026-11-02") == {"p1": ("B", "X")}

    # 更正乘客: r3 改给 p2 -> p1 首程不再成立被删除; p2 仅有孤立进站, 暂不成程
    r = import_records(client, REC_HEADER + "r3,p2,2026-11-02 08:00:00,进,B\n")
    body = r.get_json()
    assert body["changes"]["2026-11-02"] == {"added": 0, "updated": 0, "removed": 1}
    trips = first_trips("2026-11-02")
    assert "p1" not in trips and "p2" not in trips
    # 为 p2 补传出站 -> 重新配对成程
    import_records(client, REC_HEADER + "r4,p2,2026-11-02 09:00:00,出,Y\n")
    assert first_trips("2026-11-02") == {"p2": ("B", "Y")}


def test_import_correction_of_station_updates_first_trip(client):
    import_records(client, REC_HEADER +
                   "r1,p1,2026-11-01 08:00:00,进,A\n"
                   "r2,p1,2026-11-01 08:30:00,出,X\n")
    r = import_records(client, REC_HEADER + "r2,p1,2026-11-01 08:30:00,出,Y\n")
    body = r.get_json()
    assert body["replaced"] == 1
    assert body["changes"]["2026-11-01"] == {"added": 0, "updated": 1, "removed": 0}
    assert first_trips("2026-11-01") == {"p1": ("A", "Y")}


def test_import_duplicate_id_within_batch_rejected(client):
    r = import_records(client, REC_HEADER +
                       "r1,p1,2026-11-01 08:00:00,进,A\n"
                       "r1,p2,2026-11-01 09:00:00,出,X\n")
    assert r.status_code == 400
    assert "重复" in r.get_json()["error"]
    assert gate_record_count() == 0   # 整批拒绝, 不留半批


def test_import_invalid_rows_rejected(client):
    bad = [
        "r1,p1,not-a-time,进,A\n",            # 时间无法解析
        "r1,p1,2026-11-01 08:00:00,侧,A\n",   # 方向无法识别
        "r1,p1,2026-11-01 08:00:00,进,\n",    # 空站名
        "r1,,2026-11-01 08:00:00,进,A\n",     # 空乘客
        ",p1,2026-11-01 08:00:00,进,A\n",     # 空流水ID
    ]
    for row in bad:
        r = import_records(client, REC_HEADER + row)
        assert r.status_code == 400, row
    assert gate_record_count() == 0


def test_import_time_formats_and_beijing_day(client):
    # 带时区换算北京时间; 自然日按北京时间划分
    csv_text = REC_HEADER + "\n".join([
        "r1,p1,2026/11/01 08:00,进,A",                    # 斜杠 + 无秒
        "r2,p1,2026-11-01T08:30:00+08:00,出,X",           # ISO 显式 +08:00
        "r3,p2,2026-11-01T16:30:00+00:00,进,B",           # UTC -> 北京 11-02 00:30
        "r4,p2,2026-11-02 01:00:00,出,Y",                 # 与 r3 同属 11-02
    ]) + "\n"
    r = import_records(client, csv_text)
    assert r.status_code == 200
    assert first_trips("2026-11-01") == {"p1": ("A", "X")}
    assert first_trips("2026-11-02") == {"p2": ("B", "Y")}


def test_import_without_header_and_english_header(client):
    r = import_records(client, "r1,p1,2026-11-01 08:00:00,in,A\n"
                               "r2,p1,2026-11-01 08:30:00,out,X\n")
    assert r.status_code == 200
    assert first_trips("2026-11-01") == {"p1": ("A", "X")}
    r = import_records(client, "record_id,passenger_id,time,direction,station\n"
                               "r3,p2,2026-11-01 09:00:00,entry,B\n"
                               "r4,p2,2026-11-01 09:30:00,exit,Y\n")
    assert r.status_code == 200
    assert first_trips("2026-11-01")["p2"] == ("B", "Y")


# ------------------------------------------------------------- 流水导入: 接管与锁定

def test_import_rejects_date_with_plain_csv_data(client):
    upload(client, "2026-11-01", CSV_V1)
    r = import_records(client, REC_HEADER + "r1,p9,2026-11-01 08:00:00,进,A\n")
    assert r.status_code == 409
    assert "普通 CSV" in r.get_json()["error"]
    assert gate_record_count() == 0                    # 整批未生效
    assert status(client, "2026-11-01")["rows"] == 5   # 原数据不变


def test_managed_date_forbids_plain_upload(client):
    import_records(client, REC_HEADER + "r1,p1,2026-11-01 08:00:00,进,A\n")
    r = upload(client, "2026-11-01", CSV_V1)
    assert r.status_code == 409
    assert "接管" in r.get_json()["error"]
    assert status(client, "2026-11-01")["managed"]


def test_import_locked_date_with_change_rejects_whole_batch(client):
    import_records(client, REC_HEADER +
                   "r1,p1,2026-11-01 08:00:00,进,A\n"
                   "r2,p1,2026-11-01 08:30:00,出,X\n")
    assert query(client, "2026-11-01", ["A"], ["X"]).status_code == 200  # 锁定 11-01

    # 批次同时包含: 会改变已锁定日首程的更正 + 另一个未锁定日的新流水
    r = import_records(client, REC_HEADER +
                       "r2,p1,2026-11-01 08:30:00,出,Y\n"   # 改首程 A->Y
                       "r9,p8,2026-11-05 08:00:00,进,B\n")  # 无关日期
    body = r.get_json()
    assert r.status_code == 409
    assert "2026-11-01" in body["error"] and "锁定" in body["error"]
    assert body["locked_dates"] == ["2026-11-01"]
    # 整批不生效: 原流水与所有日期数据均不变
    assert first_trips("2026-11-01") == {"p1": ("A", "X")}
    assert first_trips("2026-11-05") == {}
    assert gate_record_count() == 2          # r9 未入库
    assert not status(client, "2026-11-05")["managed"]


def test_import_locked_date_without_first_trip_change_accepted(client):
    import_records(client, REC_HEADER +
                   "r1,p1,2026-11-01 08:00:00,进,A\n"
                   "r2,p1,2026-11-01 08:30:00,出,X\n")
    query(client, "2026-11-01", ["A"], ["X"])  # 锁定
    before_budget = status(client, "2026-11-01")["budget_spent"]

    # 重传同内容 + 追加不影响首程的未配对流水
    r = import_records(client, REC_HEADER +
                       "r1,p1,2026-11-01 08:00:00,进,A\n"
                       "r2,p1,2026-11-01 08:30:00,出,X\n"
                       "r3,p1,2026-11-01 10:00:00,进,B\n")
    body = r.get_json()
    assert r.status_code == 200 and body["unchanged"] == 2 and body["inserted"] == 1
    # 首程未变(涉及日期返回全零变化), 可接收
    assert body["changes"] == {"2026-11-01": {"added": 0, "updated": 0, "removed": 0}}
    assert first_trips("2026-11-01") == {"p1": ("A", "X")}
    assert gate_record_count() == 3
    # 更正一条不影响首程的流水(未配对进站改站名)也可接收
    r = import_records(client, REC_HEADER + "r3,p1,2026-11-01 10:00:00,进,C\n")
    assert r.status_code == 200
    assert r.get_json()["changes"] == {"2026-11-01": {"added": 0, "updated": 0, "removed": 0}}
    # 预算与已发布结果不受影响
    assert status(client, "2026-11-01")["budget_spent"] == before_budget


def test_import_does_not_change_published_results_or_budget(client):
    import_records(client, REC_HEADER +
                   "r1,p1,2026-11-01 08:00:00,进,A\n"
                   "r2,p1,2026-11-01 08:30:00,出,X\n")
    q1 = query(client, "2026-11-01", ["A"], ["X"]).get_json()
    # 锁定日首程将改变的导入被拒后, 查询结果与预算不变
    import_records(client, REC_HEADER + "r2,p1,2026-11-01 08:30:00,出,Y\n")
    q2 = query(client, "2026-11-01", ["A"], ["X"]).get_json()
    assert q2["cached"] and q2["noisy_count"] == q1["noisy_count"]
    assert status(client, "2026-11-01")["budget_spent"] == 0.5


def test_import_persists_across_restart(client):
    import_records(client, REC_HEADER + "r1,p1,2026-11-01 08:00:00,进,A\n")
    app_module.init_db()  # 模拟重启
    client2 = app_module.app.test_client()
    assert status(client2, "2026-11-01")["gate_records"] == 1
    assert status(client2, "2026-11-01")["managed"]
    # 补传重新配对在重启后仍生效
    import_records(client2, REC_HEADER + "r2,p1,2026-11-01 09:00:00,出,X\n")
    assert first_trips("2026-11-01") == {"p1": ("A", "X")}
    # 接管状态在重启后仍禁止普通 CSV 覆盖
    assert upload(client2, "2026-11-01", CSV_V1).status_code == 409


def test_import_page_served(client):
    r = client.get("/import")
    assert r.status_code == 200
    assert "闸机流水".encode() in r.data


# ------------------------------------------------------------- 流水导入: 并发

def test_concurrent_import_and_query_consistent(client):
    """导入与查询并发: 查询只见整批生效前/后的数据, 锁定不被绕过."""
    csv_text = REC_HEADER + "\n".join(
        f"r{i},p{i},2026-11-01 08:0{i % 6}:00,进,S{i}\n"
        f"s{i},p{i},2026-11-01 09:0{i % 6}:00,出,T{i}"
        for i in range(6)) + "\n"
    outcomes = {}

    def do_import():
        c = app_module.app.test_client()
        outcomes["import"] = import_records(c, csv_text).status_code

    def do_query():
        c = app_module.app.test_client()
        r = query(c, "2026-11-01", ["S0"], ["T0"])
        outcomes["query"] = r.status_code
        outcomes["query_body"] = r.get_json()

    threads = [threading.Thread(target=do_import), threading.Thread(target=do_query)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert outcomes["query"] == 200 and outcomes["query_body"]["ok"]
    st = status(client, "2026-11-01")
    if outcomes["import"] == 200:
        # 导入先生效: 查询看到的是整批生效后的数据
        assert len(first_trips("2026-11-01")) == 6
    else:
        # 查询先锁定: 导入被拒, 数据保持整批生效前状态
        assert outcomes["import"] == 409
        assert first_trips("2026-11-01") == {}
        assert gate_record_count() == 0
    assert st["locked"] and st["budget_spent"] == 0.5  # 预算恰好扣一次
