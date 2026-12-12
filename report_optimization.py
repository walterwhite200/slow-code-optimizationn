"""
Задание 8. Оптимизация медленного кода: отчёт «Список заказов за период».

Скрипт имитирует построение отчёта и сравнивает:
  * build_report_slow  - исходный вариант (перебор + отдельный запрос за клиентом на каждый заказ);
  * build_report_fast  - оптимизированный вариант (один запрос с JOIN + индекс + потоковая запись).

Бизнес-логика (набор полей и порядок строк в отчёте) не меняется: проверяется
побайтовым сравнением итогового JSON.

Вместо PostgreSQL 15 используется встроенный SQLite (без установки сервера),
объём данных уменьшен: 400 000 заказов и 20 000 клиентов.
Запуск:  python report_optimization.py
"""
import cProfile
import hashlib
import io
import json
import os
import pstats
import random
import sqlite3
import statistics
import time
import tracemalloc
from datetime import date, timedelta

SEED = 8
N_CLIENTS = 20_000
N_ORDERS = 400_000
START = date(2025, 1, 1)
DAYS = 730
DB_PATH = "orders_demo.sqlite"
OUT_PATH = "report_out.json"

PERIODS = {
    "месяц": ("2026-03-01", "2026-03-31"),
    "год": ("2026-01-01", "2026-12-31"),
}
SELECT_ORDERS = ("SELECT id, client_id, created_at, amount, status "
                 "FROM orders WHERE created_at BETWEEN ? AND ? ORDER BY id")
SELECT_CLIENT = "SELECT name, city, segment FROM clients WHERE id = ?"
SELECT_JOIN = ("SELECT o.id, o.client_id, o.created_at, o.amount, o.status, "
               "c.name, c.city, c.segment "
               "FROM orders o JOIN clients c ON c.id = o.client_id "
               "WHERE o.created_at BETWEEN ? AND ? ORDER BY o.id")


# ---------------------------------------------------------------- данные
def make_db():
    if os.path.exists(DB_PATH):
        os.remove(DB_PATH)
    rnd = random.Random(SEED)
    con = sqlite3.connect(DB_PATH)
    con.executescript("""
        CREATE TABLE clients(id INTEGER PRIMARY KEY, name TEXT, city TEXT, segment TEXT);
        CREATE TABLE orders(id INTEGER PRIMARY KEY, client_id INTEGER, created_at TEXT,
                            amount REAL, status TEXT);
    """)  # как в условии: индекс только на первичный ключ
    cities = ["Самара", "Тольятти", "Сызрань", "Новокуйбышевск", "Казань", "Москва"]
    segs = ["розница", "опт", "франшиза"]
    con.executemany("INSERT INTO clients VALUES (?,?,?,?)",
                    [(i, f"Клиент {i:05d}", rnd.choice(cities), rnd.choice(segs))
                     for i in range(1, N_CLIENTS + 1)])
    statuses = ["new", "paid", "shipped", "done", "cancelled"]
    rows = []
    for i in range(1, N_ORDERS + 1):
        d = START + timedelta(days=rnd.randrange(DAYS))
        rows.append((i, rnd.randint(1, N_CLIENTS), d.isoformat(),
                     round(rnd.uniform(200, 25000), 2), rnd.choice(statuses)))
    con.executemany("INSERT INTO orders VALUES (?,?,?,?,?)", rows)
    con.commit()
    return con


# ---------------------------------------------------------------- версии отчёта
def build_report_slow(con, d1, d2, timers=None):
    """Исходный вариант: цикл + по запросу за клиентом на каждый заказ + json.dumps целиком."""
    t = timers if timers is not None else {}
    pc = time.perf_counter
    cur = con.cursor()
    a = pc()
    orders = cur.execute(SELECT_ORDERS, (d1, d2)).fetchall()
    t["основной запрос (выборка заказов)"] = pc() - a
    result, t_cli, t_dict = [], 0.0, 0.0
    for oid, cid, created, amount, status in orders:
        a = pc()
        name, city, seg = cur.execute(SELECT_CLIENT, (cid,)).fetchone()
        b = pc()
        result.append({"id": oid, "created_at": created, "amount": amount, "status": status,
                       "client": name, "city": city, "segment": seg})
        t_dict += pc() - b
        t_cli += b - a
    t["запросы за клиентом (N+1)"] = t_cli
    t["сборка списка словарей"] = t_dict
    a = pc()
    text = json.dumps(result, ensure_ascii=False)
    t["сериализация в JSON"] = pc() - a
    return text, len(result), len(orders) + 1  # число запросов = N + 1


def build_report_fast(con, d1, d2, out):
    """Оптимизация: один запрос с JOIN, построчное чтение (fetchmany) и потоковая запись JSON."""
    cur = con.cursor()
    cur.execute(SELECT_JOIN, (d1, d2))
    out.write("[")
    n = 0
    while True:
        chunk = cur.fetchmany(2000)
        if not chunk:
            break
        for oid, _cid, created, amount, status, name, city, seg in chunk:
            if n:
                out.write(", ")
            out.write(json.dumps({"id": oid, "created_at": created, "amount": amount,
                                  "status": status, "client": name, "city": city,
                                  "segment": seg}, ensure_ascii=False))
            n += 1
    out.write("]")
    return n, 1  # один запрос


# ---------------------------------------------------------------- измерения
def timed(fn, repeat=3):
    runs = []
    for _ in range(repeat):
        a = time.perf_counter()
        res = fn()
        runs.append(time.perf_counter() - a)
    return statistics.median(runs), res


def file_md5():
    h = hashlib.md5()
    with open(OUT_PATH, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def peak_mb(fn):
    tracemalloc.start()
    fn()
    _, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    return peak / 1024 / 1024


def run_slow(con, p):
    text, n, q = build_report_slow(con, *p)
    return hashlib.md5(text.encode()).hexdigest(), n, q


def run_fast(con, p):
    with open(OUT_PATH, "w", encoding="utf-8") as f:   # реальная потоковая запись в файл
        n, q = build_report_fast(con, *p, f)
    return None, n, q


def plan(con, sql, args):
    return [r[3] for r in con.execute("EXPLAIN QUERY PLAN " + sql, args)]


def main():
    print(">> генерация данных ...")
    con = make_db()
    res = {}

    print("\n=== ЭТАП 1. Профилирование исходного кода (период: месяц) ===")
    p = PERIODS["месяц"]
    print("EXPLAIN основного запроса (до):", plan(con, SELECT_ORDERS, p))
    timers = {}
    build_report_slow(con, *p, timers)
    total = sum(timers.values())
    for k, v in timers.items():
        print(f"  {k:40s} {v:8.3f} c  {v / total * 100:5.1f} %")
    print(f"  {'ИТОГО':40s} {total:8.3f} c")
    pr = cProfile.Profile()
    pr.enable()
    build_report_slow(con, *p)
    pr.disable()
    s = io.StringIO()
    pstats.Stats(pr, stream=s).sort_stats("tottime").print_stats(5)
    print(s.getvalue()[:1500])

    print("=== ЭТАП 2. Замеры ДО (медиана 3 запусков) ===")
    before = {}
    for name, p in PERIODS.items():
        t, (h, n, q) = timed(lambda p=p: run_slow(con, p))
        m = peak_mb(lambda p=p: run_slow(con, p))
        before[name] = (t, q, m, n, h)
        print(f"  {name}: {t:.3f} c, запросов {q}, память {m:.1f} МБ, строк {n}")

    print("\n=== ЭТАП 3. Поэтапная оптимизация ===")
    # 3.1 только JOIN (без индекса, без потока)
    def join_only(p):
        cur = con.cursor()
        rows = cur.execute(SELECT_JOIN, p).fetchall()
        result = [{"id": r[0], "created_at": r[2], "amount": r[3], "status": r[4],
                   "client": r[5], "city": r[6], "segment": r[7]} for r in rows]
        text = json.dumps(result, ensure_ascii=False)
        return hashlib.md5(text.encode()).hexdigest(), len(result), 1
    stage = {}
    for name, p in PERIODS.items():
        t, (h, n, q) = timed(lambda p=p: join_only(p))
        stage[("JOIN", name)] = (t, h)
        print(f"  [1] только JOIN            {name}: {t:.3f} c")
    # 3.2 + индекс
    con.execute("CREATE INDEX idx_orders_created_at ON orders(created_at)")
    con.commit()
    print("  EXPLAIN после индекса:", plan(con, SELECT_JOIN, PERIODS["месяц"]))
    for name, p in PERIODS.items():
        t, (h, n, q) = timed(lambda p=p: join_only(p))
        stage[("JOIN+индекс", name)] = (t, h)
        print(f"  [2] JOIN + индекс           {name}: {t:.3f} c")
    # 3.3 + потоковая запись
    after = {}
    for name, p in PERIODS.items():
        t, (h, n, q) = timed(lambda p=p: run_fast(con, p))
        m = peak_mb(lambda p=p: run_fast(con, p))
        run_fast(con, p)
        after[name] = (t, q, m, n, file_md5())
        stage[("JOIN+индекс+поток", name)] = (t, h)
        print(f"  [3] JOIN + индекс + поток   {name}: {t:.3f} c, память {m:.2f} МБ")

    print("\n=== ПРОВЕРКА КОРРЕКТНОСТИ (md5 результата до/после) ===")
    for name in PERIODS:
        ok = before[name][4] == after[name][4] and before[name][3] == after[name][3]
        print(f"  {name}: {'совпадает' if ok else 'РАЗЛИЧАЕТСЯ!'}  ({before[name][3]} строк)")

    print("\n=== ИТОГОВАЯ ТАБЛИЦА ДО/ПОСЛЕ ===")
    for name in PERIODS:
        b, a = before[name], after[name]
        print(f"  {name}: время {b[0]:.3f} -> {a[0]:.3f} c (x{b[0] / a[0]:.1f}); "
              f"запросы {b[1]} -> {a[1]}; память {b[2]:.1f} -> {a[2]:.2f} МБ; строк {b[3]}")

    RTT = 0.0003  # 0.3 мс - ОЦЕНКА сетевой задержки одного запроса к серверной СУБД (не замер!)
    print("\n=== ОЦЕНКА для сервера БД по сети (RTT 0.3 мс на запрос, расчётная) ===")
    for name in PERIODS:
        b, a = before[name], after[name]
        pb, pa = b[0] + b[1] * RTT, a[0] + a[1] * RTT
        print(f"  {name}: {pb:.1f} c -> {pa:.2f} c (x{pb / pa:.0f})")

    # сохраняем сырые результаты для отчёта
    with open("results.json", "w", encoding="utf-8") as f:
        json.dump({"timers": timers, "before": {k: v[:4] for k, v in before.items()},
                   "after": {k: v[:4] for k, v in after.items()},
                   "stage": {f"{k[0]}|{k[1]}": v[0] for k, v in stage.items()}},
                  f, ensure_ascii=False, indent=1)
    con.close()


if __name__ == "__main__":
    main()
