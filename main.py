import json
import random
import time
from datetime import datetime, timezone
from getpass import getpass

import psycopg2
from psycopg2.extras import Json

DB_NAME = "oid_lab2"
DB_USER = "postgres"
DB_HOST = "127.0.0.1"
DB_PORT = 5432

# ---------- 1. Підключення ----------
def get_conn():
    pw = getpass("Password for postgres: ")
    return psycopg2.connect(
        dbname=DB_NAME,
        user=DB_USER,
        password=pw,
        host=DB_HOST,
        port=DB_PORT,
    )

# ---------- 2. Генератор "поганих" подій ----------
def sensor_stream(n=50):
    """
    Імітує дані від датчика. Частина навмисно зіпсована.
    Подія має бути такою:
        {event_id, sensor_id, ts_utc, value_c}
    """
    sensor_ids = ["temp-1", "temp-2", "temp-3"]
    for i in range(n):
        base = {
            "event_id": f"evt-{i}",
            "sensor_id": random.choice(sensor_ids),
            "ts_utc": datetime.now(timezone.utc).isoformat(),
            "value_c": round(random.uniform(15, 40), 2),
        }

        r = random.random()
        if r < 0.15:
            # 15% – прибрати поле
            base.pop("value_c")
        elif r < 0.25:
            # 10% – неправильний тип
            base["value_c"] = "not-a-number"
        elif r < 0.30:
            # 5% – значення поза діапазоном
            base["value_c"] = 999.0
        elif r < 0.35:
            # 5% – продублюємо вже існуючий event_id для перевірки idempotency
            base["event_id"] = "evt-0"

        # трохи імітуємо “потік”
        time.sleep(0.05)
        yield base

# ---------- 3. Валідація ----------
def validate(evt: dict) -> tuple[bool, str]:
    required = ["event_id", "sensor_id", "ts_utc", "value_c"]
    for f in required:
        if f not in evt:
            return False, f"missing field: {f}"

    # типи
    try:
        val = float(evt["value_c"])
    except (ValueError, TypeError):
        return False, "value_c is not a number"

    # діапазон
    if not (-50.0 <= val <= 150.0):
        return False, "value_c out of range"

    # формат дати
    try:
        datetime.fromisoformat(evt["ts_utc"].replace("Z", "+00:00"))
    except ValueError:
        return False, "ts_utc has bad format"

    return True, ""

# ---------- 4. Збереження ----------
def save_good(cur, evt: dict):
    cur.execute(
        """
        INSERT INTO sensor_readings(event_id, sensor_id, ts_utc, value_c, source)
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (event_id) DO NOTHING
        """,
        (
            evt["event_id"],
            evt["sensor_id"],
            evt["ts_utc"],
            float(evt["value_c"]),
            "simulated",
        ),
    )

def save_bad(cur, evt: dict, error_msg: str):
    cur.execute(
        """
        INSERT INTO sensor_bad(raw_payload, error_msg)
        VALUES (%s, %s)
        """,
        (Json(evt), error_msg),
    )

# ---------- 5. Один крок конвеєра (ідемпотентний) ----------
def process_event(cur, evt: dict):
    ok, err = validate(evt)
    if not ok:
        save_bad(cur, evt, err)
        return "bad"

    # час від часу робимо "навмисний збій" – перевірка стійкості
    if random.random() < 0.03:
        raise RuntimeError("random processing error")

    save_good(cur, evt)
    return "ok"

# ---------- 6. Запуск ----------
def main():
    with get_conn() as conn:
        conn.autocommit = True
        with conn.cursor() as cur:
            # підготуємо таблиці
            from pathlib import Path
            schema_sql = Path("schema.sql").read_text(encoding="utf-8")
            cur.execute(schema_sql)
            print("schema ensured")

            ok_cnt = bad_cnt = err_cnt = 0

            for evt in sensor_stream(80):
                # у реальному конвеєрі тут би був message queue / http / kafka
                # ми просто обробляємо один за одним
                for attempt in (1, 2, 3):  # 3 спроби
                    try:
                        res = process_event(cur, evt)
                        if res == "ok":
                            ok_cnt += 1
                        else:
                            bad_cnt += 1
                        break
                    except Exception as e:
                        err_cnt += 1
                        if attempt == 3:
                            # навіть якщо 3 спроби не вдались — кладемо у bad
                            save_bad(cur, evt, f"processing failed: {e}")
                        else:
                            time.sleep(0.1)  # маленький бекоф

            print(f"done. good={ok_cnt} bad={bad_cnt} retries={err_cnt}")

if __name__ == "__main__":
    main()
