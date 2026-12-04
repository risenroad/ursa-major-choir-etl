"""Tests for mart_attendance is_active with voice-part history overrides."""
from __future__ import annotations

from etl.dim_chorister import (
    build_dim_chorister_assignment_from_raw,
    build_dim_chorister_from_raw,
)
from etl.marts import build_mart_attendance


def _raw_row(tag: str, who: str = "Мария Дидуренко") -> list:
    return [tag, "16.06.24", "", who, "2", "", ""]


def _tables_from_raw(raw_values: list[list]) -> tuple[list[dict], list[dict]]:
    dim_rows, (by_key, norm_map) = build_dim_chorister_from_raw(raw_values)
    assign_rows = build_dim_chorister_assignment_from_raw(raw_values, by_key, norm_map)
    dim = [
        {
            "chorister_id": r[0],
            "tgid": r[1],
            "full_name": r[2],
            "joined_date": r[3],
            "exit_date": r[4],
        }
        for r in dim_rows[1:]
    ]
    assign = [
        {
            "assignment_id": r[0],
            "chorister_id": r[1],
            "voice_part": r[2],
            "is_active": r[3],
            "valid_from": r[4],
            "valid_to": r[5],
        }
        for r in assign_rows[1:]
    ]
    return dim, assign


def test_available_hours_is_max_per_rehearsal_date() -> None:
    dim = [
        {
            "chorister_id": "c1",
            "tgid": "",
            "full_name": "Alice",
            "joined_date": "2024-01-01",
        },
        {
            "chorister_id": "c2",
            "tgid": "",
            "full_name": "Bob",
            "joined_date": "2024-01-01",
        },
    ]
    assign = [
        {
            "assignment_id": "a1",
            "chorister_id": "c1",
            "voice_part": "soprano",
            "is_active": "TRUE",
            "valid_from": "2024-01-01",
            "valid_to": "",
        },
        {
            "assignment_id": "a2",
            "chorister_id": "c2",
            "voice_part": "alto",
            "is_active": "TRUE",
            "valid_from": "2024-01-01",
            "valid_to": "",
        },
    ]
    facts = [
        {
            "rehearsal_date": "2024-06-16",
            "chorister_id": "c1",
            "hours_attended": 2,
            "missed_flag": 0,
        },
        {
            "rehearsal_date": "2024-06-16",
            "chorister_id": "c2",
            "hours_attended": 2.5,
            "missed_flag": 0,
        },
        {
            "rehearsal_date": "2024-06-23",
            "chorister_id": "c1",
            "hours_attended": 0,
            "missed_flag": 1,
        },
        {
            "rehearsal_date": "2024-06-23",
            "chorister_id": "c2",
            "hours_attended": 0,
            "missed_flag": 1,
        },
    ]
    header, rows = build_mart_attendance(dim, assign, facts)
    idx_date = header.index("rehearsal_date")
    idx_hours = header.index("available_hours")
    by_key = {(r[idx_date], r[header.index("chorister_id")]): r[idx_hours] for r in rows}

    assert by_key[("2024-06-16", "c1")] == 2.5
    assert by_key[("2024-06-16", "c2")] == 2.5
    assert by_key[("2024-06-23", "c1")] == 0.0
    assert by_key[("2024-06-23", "c2")] == 0.0


def test_override_open_period_uses_raw_ex_tag_for_is_active() -> None:
    raw = [
        ["Tag", "Joined", "tgid", "Who", "16.06.24", "02.10.24", "01.11.24"],
        _raw_row("exAlto"),
    ]
    dim, assign = _tables_from_raw(raw)
    facts = [
        {
            "rehearsal_date": "2024-06-16",
            "chorister_id": "Мария Дидуренко",
            "hours_attended": 2,
            "missed_flag": 0,
        },
        {
            "rehearsal_date": "2024-11-01",
            "chorister_id": "Мария Дидуренко",
            "hours_attended": 0,
            "missed_flag": 1,
        },
    ]
    header, rows = build_mart_attendance(dim, assign, facts)
    by_date = {r[header.index("rehearsal_date")]: r for r in rows}

    assert by_date["2024-06-16"][header.index("is_active")] is True
    assert by_date["2024-06-16"][header.index("voice_part")] == "soprano"
    assert by_date["2024-11-01"][header.index("is_active")] is False
    assert by_date["2024-11-01"][header.index("available_flag")] == 0
    assert dim[0]["exit_date"] == "2024-06-17"


def test_override_open_period_active_tag() -> None:
    raw = [
        ["Tag", "Joined", "tgid", "Who", "01.11.24"],
        _raw_row("Alto"),
    ]
    dim, assign = _tables_from_raw(raw)
    facts = [
        {
            "rehearsal_date": "2024-11-01",
            "chorister_id": "Мария Дидуренко",
            "hours_attended": 1,
            "missed_flag": 0,
        },
    ]
    header, rows = build_mart_attendance(dim, assign, facts)
    assert rows[0][header.index("is_active")] is True
    assert rows[0][header.index("voice_part")] == "alto"
    assert dim[0]["exit_date"] == ""


def test_ex_tag_keeps_past_month_in_available_stats() -> None:
    """Marking someone ex later must not drop them from earlier rehearsals they were in for."""
    raw = [
        ["Tag", "Joined", "tgid", "Who", "06.10.24", "13.10.24", "03.11.24"],
        ["exAlto", "01.09.24", "", "Иван", "2", "", ""],
    ]
    dim, assign = _tables_from_raw(raw)
    assert dim[0]["exit_date"] == "2024-10-07"
    assert assign[0]["valid_to"] == "2024-10-06"
    assert assign[0]["is_active"] == "TRUE"
    facts = [
        {
            "rehearsal_date": "2024-10-06",
            "chorister_id": "Иван",
            "hours_attended": 2,
            "missed_flag": 0,
        },
        {
            "rehearsal_date": "2024-10-13",
            "chorister_id": "Иван",
            "hours_attended": 0,
            "missed_flag": 1,
        },
        {
            "rehearsal_date": "2024-11-03",
            "chorister_id": "Иван",
            "hours_attended": 0,
            "missed_flag": 1,
        },
    ]
    header, rows = build_mart_attendance(dim, assign, facts)
    by_date = {r[header.index("rehearsal_date")]: r for r in rows}
    idx_av = header.index("available_flag")
    idx_active = header.index("is_active")
    idx_exit = header.index("exit_date")

    assert by_date["2024-10-06"][idx_av] == 1
    assert by_date["2024-10-06"][idx_active] is True
    assert by_date["2024-10-06"][idx_exit] == "2024-10-07"
    # After last visit: already exited, so November (and later October misses after exit) are out.
    assert by_date["2024-10-13"][idx_av] == 0
    assert by_date["2024-11-03"][idx_av] == 0
    assert by_date["2024-11-03"][idx_active] is False


def test_ex_never_attended_exit_equals_joined() -> None:
    raw = [
        ["Tag", "Joined", "tgid", "Who", "06.10.24"],
        ["exBass", "01.09.24", "", "Пётр", ""],
    ]
    dim, assign = _tables_from_raw(raw)
    assert dim[0]["exit_date"] == "2024-09-01"
    assert assign[0]["valid_to"] == "2024-09-01"
    facts = [
        {
            "rehearsal_date": "2024-10-06",
            "chorister_id": "Пётр",
            "hours_attended": 0,
            "missed_flag": 1,
        },
    ]
    header, rows = build_mart_attendance(dim, assign, facts)
    assert rows[0][header.index("available_flag")] == 0
    assert rows[0][header.index("is_active")] is False
    assert rows[0][header.index("exit_date")] == "2024-09-01"
