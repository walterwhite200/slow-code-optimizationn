"""
Задание 8. Оптимизация медленного кода: отчёт «Список заказов за период» (версия для PostgreSQL).

Сравниваются два варианта построения отчёта:
  * build_report_slow - исходный (отдельный запрос за клиентом на каждый заказ, всё собирается в памяти);
  * build_report_fast - оптимизированный (один запрос с JOIN + потоковая запись в файл).
Корректность проверяется сравнением md5 результатов.

Подготовка:  pip3 install psycopg2-binary
Запуск:      python3 report_optimization_pg.py > run_log.txt
Параметры подключения - в блоке НАСТРОЙКИ ниже (или переменные окружения PGHOST, PGPORT, PGUSER, PGPASSWORD, PGDATABASE).
"""
import cProfile
import hashlib
import io
import json
import os
import pstats
import random
import statistics
import time
import tracemalloc
from datetime import date, timedelta

import psycopg2

# ----------------------------------------------------------- НАСТРОЙКИ
DB = dict(
    host=os.getenv("PGHOST", "localhost"),
    port=int(os.getenv("PGPORT", "5432")),
    dbname=os.getenv("PGDATABASE", "orders_demo"),
    user=os.getenv("PGUSER") or None,          # None = имя пользователя Mac (так работает Postgres.app)
    password=os.getenv("PGPASSWORD") or None,
)
N_ORDERS = int(os.getenv("ORDERS", "2000000"))  # по заданию - 2 000 000 записей
N_CLIENTS = max(1000, N_ORDERS // 20)
SEED = 8
START = date(2025, 1, 1)
DAYS = 730
OUT_PATH = "report_out.json"
REPEAT_SLOW = int(os.getenv("REPEAT_SLOW", "1"))   # медленная версия долгая, поэтому по умолчанию 1 запуск
REPEAT_FAST = 3

PERIODS = {
    "месяц": ("2026-03-01", "2026-03-31"),
    "квартал": ("2026-01-01", "2026-03-31"),
}
COLS = "o.id, o.client_id, o.created_at::text, o.amount, o.status"
SELECT_ORDERS = ("SELECT id, client_id, created_at::text, amount, status FROM orders "
                 "WHERE created_at BETWEEN %s AND %s ORDER BY id")
SELECT_CLIENT = "SELECT name, city, segment FROM clients WHERE id = %s"
SELECT_JOIN = ("SELECT o.id, o.client_id, o.created_at::text, o.amount, o.status, c.name, c.city, c.segment "
               "FROM orders o JOIN clients c ON c.id = o.client_id "
               "WHERE o.created_at BETWEEN %s AND %s ORDER BY o.id")


# ----------------------------------------------------------- данные
def make_db(con):
    rnd = random.Random(SEED)
    cur = con.cursor()
    cur.execute("DROP TABLE IF EXISTS orders; DROP TABLE IF EXISTS clients;")
    cur.execute("""CREATE TABLE clients(id INTEGER PRIMARY KEY, name TEXT, city TEXT, segment TEXT);
                   CREATE TABLE orders(id INTEGER PRIMARY KEY, client_id INTEGER, created_at DATE,
                                       amount DOUBLE PRECISION, status TEXT);""")  # индекс только на первичный ключ
    cities = ["Самара", "Тольятти", "Сызрань", "Новокуйбышевск", "Казань", "Москва"]
    segs = ["розница", "опт", "франшиза"]
    buf = io.StringIO()
    for i in range(1, N_CLIENTS + 1):
        buf.write(f"{i}\tКлиент {i:06d}\t{rnd.choice(cities)}\t{rnd.choice(segs)}\n")
    buf.seek(0)
    cur.copy_from(buf, "clients")
    statuses = ["new", "paid", "shipped", "done", "cancelled"]
    i = 1
    while i <= N_ORDERS:
        buf = io.StringIO()
        for _ in range(min(200_000, N_ORDERS - i + 1)):
            d = START + timedelta(days=rnd.randrange(DAYS))
            buf.write(f"{i}\t{rnd.randint(1, N_CLIENTS)}\t{d.isoformat()}\t"
                      f"{round(rnd.uniform(200, 25000), 2)}\t{rnd.choice(statuses)}\n")
            i += 1
        buf.seek(0)
        cur.copy_from(buf, "orders")
    con.commit()
    cur.execute("ANALYZE")
    con.commit()


# ----------------------------------------------------------- версии отчёта
def build_report_slow(con, d1, d2, timers=None):
    """Исходный вариант: цикл + по запросу за клиентом на каждый заказ + json.dumps целиком."""
    t = timers if timers is not None else {}
    pc = time.perf_counter
    cur = con.cursor()
    a = pc()
    cur.execute(SELECT_ORDERS, (d1, d2))
    orders = cur.fetchall()
    t["основной запрос (выборка заказов)"] = pc() - a
    result, t_cli, t_dict = [], 0.0, 0.0
    for oid, cid, created, amount, status in orders:
        a = pc()
        cur.execute(SELECT_CLIENT, (cid,))
        name, city, seg = cur.fetchone()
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
    return text, len(result), len(orders) + 1


def build_report_fast(con, d1, d2, out):
    """Оптимизация: один запрос с JOIN, серверный курсор (fetchmany) и потоковая запись JSON."""
    cur = con.cursor(name="report_cur")        # именованный курсор: данные приходят порциями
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
    cur.close()
    con.commit()
    return n, 1


# ----------------------------------------------------------- измерения
def timed(fn, repeat):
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
    with open(OUT_PATH, "w", encoding="utf-8") as f:
        n, q = build_report_fast(con, *p, f)
    return None, n, q


def explain(con, sql, args):
    cur = con.cursor()
    cur.execute("EXPLAIN (ANALYZE, BUFFERS) " + sql, args)
    lines = [r[0] for r in cur.fetchall()]
    con.rollback()
    return lines


def show_plan(title, lines):
    print(title)
    for ln in lines[:12]:
        print("   ", ln)


def join_only(con, p):
    cur = con.cursor()
    cur.execute(SELECT_JOIN, p)
    rows = cur.fetchall()
    result = [{"id": r[0], "created_at": r[2], "amount": r[3], "status": r[4],
               "client": r[5], "city": r[6], "segment": r[7]} for r in rows]
    text = json.dumps(result, ensure_ascii=False)
    return hashlib.md5(text.encode()).hexdigest(), len(result), 1


def main():
    con = psycopg2.connect(**DB)
    cur = con.cursor()
    cur.execute("SELECT version()")
    version = cur.fetchone()[0]
    print("СУБД:", version)
    print(f">> генерация данных: {N_ORDERS} заказов, {N_CLIENTS} клиентов ...")
    make_db(con)

    print("\n=== ЭТАП 1. Профилирование исходного кода (период: месяц) ===")
    p = PERIODS["месяц"]
    show_plan("EXPLAIN (ANALYZE, BUFFERS) основного запроса (ДО индекса):", explain(con, SELECT_ORDERS, p))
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

    print("=== ЭТАП 2. Замеры ДО ===")
    before = {}
    for name, p in PERIODS.items():
        t, (h, n, q) = timed(lambda p=p: run_slow(con, p), REPEAT_SLOW)
        m = peak_mb(lambda p=p: run_slow(con, p))
        before[name] = (t, q, m, n, h)
        print(f"  {name}: {t:.3f} c, запросов {q}, память {m:.1f} МБ, строк {n}")

    print("\n=== ЭТАП 3. Поэтапная оптимизация ===")
    stage = {}
    for name, p in PERIODS.items():
        t, _ = timed(lambda p=p: join_only(con, p), REPEAT_FAST)
        stage[f"JOIN|{name}"] = t
        print(f"  [1] только JOIN            {name}: {t:.3f} c")
    cur.execute("CREATE INDEX idx_orders_created_at ON orders(created_at)")
    cur.execute("ANALYZE orders")
    con.commit()
    show_plan("EXPLAIN (ANALYZE, BUFFERS) запроса с JOIN (ПОСЛЕ индекса, месяц):",
              explain(con, SELECT_JOIN, PERIODS["месяц"]))
    for name, p in PERIODS.items():
        t, _ = timed(lambda p=p: join_only(con, p), REPEAT_FAST)
        stage[f"JOIN+индекс|{name}"] = t
        print(f"  [2] JOIN + индекс           {name}: {t:.3f} c")
    after = {}
    for name, p in PERIODS.items():
        t, (_, n, q) = timed(lambda p=p: run_fast(con, p), REPEAT_FAST)
        m = peak_mb(lambda p=p: run_fast(con, p))
        run_fast(con, p)
        after[name] = (t, q, m, n, file_md5())
        stage[f"JOIN+индекс+поток|{name}"] = t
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

    with open("results_pg.json", "w", encoding="utf-8") as f:
        json.dump({"db_version": version, "n_orders": N_ORDERS, "timers": timers,
                   "before": {k: v[:4] for k, v in before.items()},
                   "after": {k: v[:4] for k, v in after.items()}, "stage": stage},
                  f, ensure_ascii=False, indent=1)
    con.close()


if __name__ == "__main__":
    main()
