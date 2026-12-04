from etl.marts import build_mart_attendance
from etl.alerts import compute_current_missed_streak


# 1. Создаём искусственных хористов

people = [
    ("1", "Anna", "Soprano"),
    ("2", "Maria", "Alto"),
    ("3", "Olga", "Alto"),
    ("4", "Ivan", "Tenor"),
    ("5", "Pavel", "Tenor"),
    ("6", "Alex", "Bass"),
    ("7", "Elena", "Alto"),
]

dim_chorister = [
    {
        "chorister_id": cid,
        "full_name": name,
        "joined_date": "2026-01-01",
        "exit_date": "2026-11-03" if cid == "7" else "",
    }
    for cid, name, part in people
]


# 2. Распределяем хористов по партиям

assignments = [
    {
        "chorister_id": cid,
        "voice_part": part,
        "valid_from": "2026-01-01",
        "valid_to": "2026-11-04" if cid == "1" else "",
        "is_active": True,
    }
    for cid, name, part in people
]

# Anna переходит из сопрано в альты
assignments.append({
    "chorister_id": "1",
    "voice_part": "Alto",
    "valid_from": "2026-11-05",
    "valid_to": "",
    "is_active": True,
})


# 3. Создаём четыре репетиции
# Дата: ID присутствовавших хористов

rehearsals = {
    "2026-11-01": {"1", "2", "3", "4", "5", "6", "7"},
    "2026-11-04": {"2"},
    "2026-11-06": {"4"},
    "2026-11-08": {"2"},
}

fact_attendance = []

for date, attendees in rehearsals.items():
    for cid, name, part in people:
        fact_attendance.append({
            "rehearsal_date": date,
            "chorister_id": cid,
            "hours_attended": 2 if cid in attendees else 0,
            "missed_flag": 0 if cid in attendees else 1,
        })


# 4. Запускаем настоящую функцию ETL

header, rows = build_mart_attendance(
    dim_chorister,
    assignments,
    fact_attendance,
)

records = [dict(zip(header, row)) for row in rows]

lookup = {
    (r["rehearsal_date"], r["chorister_id"]): r
    for r in records
}


# 5. Проверяем результаты

def check(description, condition):
    if not condition:
        raise AssertionError(description)

    print(f"PASS: {description}")


check(
    "Общая репетиция доступна всем",
    all(
        lookup[("2026-11-01", cid)]["available_flag"] == 1
        for cid, name, part in people
    ),
)

check(
    "Альту доступна репетиция альтов",
    lookup[("2026-11-04", "3")]["available_flag"] == 1,
)

check(
    "Отсутствующему альту засчитан пропуск",
    lookup[("2026-11-04", "3")]["missed_flag"] == 1,
)

check(
    "Тенору недоступна репетиция альтов",
    lookup[("2026-11-04", "4")]["available_flag"] == 0,
)

check(
    "Тенору не засчитан пропуск",
    lookup[("2026-11-04", "4")]["missed_flag"] == 0,
)

check(
    "Недоступные часы равны нулю",
    lookup[("2026-11-04", "4")]["available_hours"] == 0,
)

check(
    "Тенор остаётся активным",
    lookup[("2026-11-04", "4")]["is_active"] == True,
)

check(
    "Одного тенора достаточно для приглашения партии",
    lookup[("2026-11-06", "5")]["available_flag"] == 1,
)

check(
    "До смены партии репетиция альтов недоступна",
    lookup[("2026-11-04", "1")]["available_flag"] == 0,
)

check(
    "После смены партии репетиция альтов доступна",
    lookup[("2026-11-08", "1")]["available_flag"] == 1,
)

check(
    "Бывшему хористу репетиция недоступна",
    lookup[("2026-11-08", "7")]["available_flag"] == 0,
)


# 6. Проверяем Telegram-алерты

violators = compute_current_missed_streak(
    records,
    lookback_weeks=4,
    streak_threshold=2,
)

violators_by_id = {
    r["chorister_id"]: r
    for r in violators
}

check(
    "Недоступная репетиция не прерывает серию пропусков",
    violators_by_id.get("3", {}).get("streak_len") == 2,
)

check(
    "Бывший хорист не попадает в алерт",
    "7" not in violators_by_id,
)
# 7. Check cumulative available rehearsals

field = "cumulative_available_rehearsals"

check(
    "Первая доступная репетиция увеличивает стаж до 1",
    lookup[("2026-11-01", "3")][field] == 1,
)

check(
    "Пропущенная доступная репетиция увеличивает стаж",
    lookup[("2026-11-04", "3")][field] == 2,
)

check(
    "Недоступная репетиция не увеличивает стаж",
    lookup[("2026-11-06", "3")][field] == 2,
)

check(
    "Следующая доступная репетиция увеличивает стаж",
    lookup[("2026-11-08", "3")][field] == 3,
)

check(
    "После выхода из хора стаж не увеличивается",
    lookup[("2026-11-08", "7")][field] == 1,
)

check(
    "Смена партии не обнуляет стаж",
    lookup[("2026-11-08", "1")][field] == 2,
)
check(
    "Количество столбцов соответствует заголовку",
    all(len(row) == len(header) for row in rows),
)

check(
    "Заголовки столбцов уникальны",
    len(header) == len(set(header)),
)

check(
    "Количество строк витрины не изменилось",
    len(rows) == len(fact_attendance),
)
print("\nALL TESTS PASSED")