"""Conservative policy for an owner-enabled, scoped advertising cleanup.

This module makes no WB requests. Only explicitly provisioned campaigns can be
cleaned, and the MCP action must still respect the client's approval settings.
"""
from __future__ import annotations

import json
import math
import re
from typing import Any

PROFILES = {"winter_boy_denim", "demi_boy_graphite"}
MAX_ADDITIONS = 10
MAX_ARCHIVED = 3
MAX_MINUS = 1000


class PolicyError(ValueError):
    pass


def parse_targets(raw: str) -> dict[tuple[int, int], str]:
    """The policy is supplied by the owner at deployment, never by a tool call."""
    try:
        obj = json.loads(raw)
    except (TypeError, ValueError) as exc:
        raise PolicyError("Некорректный JSON WB_AUTONOMOUS_ADS_TARGETS.") from exc
    if not isinstance(obj, list) or not 1 <= len(obj) <= 20:
        raise PolicyError("Укажите от 1 до 20 точных связок кампания/товар.")
    out: dict[tuple[int, int], str] = {}
    for row in obj:
        if not isinstance(row, dict) or set(row) != {"campaign_id", "nm_id", "profile"}:
            raise PolicyError("Каждая связка должна содержать campaign_id, nm_id, profile.")
        c, n, p = row["campaign_id"], row["nm_id"], row["profile"]
        if type(c) is not int or type(n) is not int or c <= 0 or n <= 0 or not isinstance(p, str) or p not in PROFILES:
            raise PolicyError("Недопустимый ID или профиль автономной чистки.")
        if (c, n) in out:
            raise PolicyError("Повторяющаяся связка кампания/товар.")
        out[(c, n)] = p
    return out


def _norm(q: str) -> str:
    return " ".join(q.casefold().replace("ё", "е").split())


def _has(q: str, pattern: str) -> bool:
    return re.search(pattern, q) is not None


_GRAPHITE_KEEP = {
    "шапка женская зимняя для мальчика 10 лет",
    "шапка для юноши",
}


def reason(phrase: str, profile: str) -> str | None:
    """Only unambiguous classes; unknown/ambiguous queries are not excluded."""
    if profile not in PROFILES:
        raise PolicyError("Неизвестный профиль.")
    q = _norm(phrase)
    if profile == "demi_boy_graphite" and q in _GRAPHITE_KEEP:
        return None
    boy = _has(q, r"\bмальчик\w*|\bюнош\w*")
    girl = _has(q, r"\bдевоч\w*")
    child = boy or girl or _has(q, r"\bдет\w*|\bребен\w*|\bподрост\w*")
    product = _has(q, r"\bшап\w*|\bснуд\w*")
    # When a gift phrase also explicitly names the product, intent is ambiguous.
    if not product and _has(q, r"\bподар\w*|\bчто можно подарить\b|\bчто подарить\b"):
        return "подарочный запрос без товарного интента"
    if not product and _has(q, r"\bнабор\w*\b") and _has(q, r"\bнов\w* год\w*|\bновогод\w*"):
        return "новогодний набор без шапки/снуда"
    if _has(q, r"\bновогод\w* шап\w*") and not _has(q, r"\bзимн\w*|\bснуд\w*|\bфлис\w*"):
        return "новогодняя тематическая шапка"
    if girl and not boy:
        return "девочковый запрос"
    if not child and product and _has(q, r"\bженск\w*|\bмужск\w*|\bдля женщин\b|\bдля мужчин\b"):
        return "взрослая аудитория"
    if product and _has(q, r"\bдо года\b|\bдо 1 года\b|\bна годик\b|\bдля малыша\b"):
        return "возраст до года/малыш (явная формулировка)"
    if _has(q, r"\bбез снуда\b") and _has(q, r"\bшап\w*"):
        return "шапка без снуда, а товар — комплект"
    if profile == "winter_boy_denim" and product and _has(q, r"\bосенн\w*|\bвесенн\w*|\bдемисезон\w*") and not _has(q, r"\bзим\w*|\bфлис\w*"):
        return "явно другой сезон"
    if profile == "demi_boy_graphite" and product and _has(q, r"\bчерн\w*\b") and not _has(q, r"\bсер\w*\b|\bграфит\w*\b"):
        return "явно чёрный цвет вместо графита"
    if profile == "demi_boy_graphite" and _has(q, r"\bтонкая шапка\b|\bшапка тонкая\b"):
        return "тонкая шапка (другая линия)"
    return None


def plan(rows: list[dict[str, Any]], current: list[str], profile: str) -> dict:
    if not isinstance(rows, list) or not isinstance(current, list) or not all(isinstance(q, str) and q for q in current):
        raise PolicyError("Нет полного списка кластеров/минусов.")
    if len(set(current)) != len(current):
        raise PolicyError("WB вернул дубли в списке минус-фраз; требуется проверка.")
    minus = set(current)
    seen: set[str] = set()
    candidates, review = [], []
    for row in rows:
        if not isinstance(row, dict) or not isinstance(row.get("norm_query"), str) or not row["norm_query"].strip():
            raise PolicyError("Некорректная строка статистики WB.")
        q = row["norm_query"]
        if q in seen:
            raise PolicyError("Повторяющийся кластер в статистике; требуется проверка.")
        seen.add(q)
        if q in minus:
            continue
        why = reason(q, profile)
        metrics = {k: row.get(k) for k in ("views", "clicks", "atbs", "orders")}
        known = all(type(v) in (int, float) and math.isfinite(v) and v >= 0 and v == int(v) for v in metrics.values() if v is not None) and all(v is not None for v in metrics.values())
        item = {"phrase": q, "reason": why, **metrics}
        if why and known and metrics["views"] > 0 and metrics["atbs"] == 0 and metrics["orders"] == 0:
            candidates.append(item)
        elif why or (known and metrics["views"] >= 300 and metrics["orders"] == 0):
            review.append(item)
    return {"candidates": candidates, "review": review, "checked": len(rows), "minus_before": len(current)}


def archived_report(detail: str | None, current: list[str], additions: list[str]) -> list[str]:
    """Identify exact existing minus phrases from the complete WB error.

    Never trust a truncated human-readable exception or remove a caller-supplied list.
    """
    if not isinstance(detail, str):
        raise PolicyError("Нет полного структурированного описания архивных кластеров.")
    match = re.fullmatch(r"cannot exclude archived presets:\s*('(?:[^'\r\n]+)'(?:,\s*'[^'\r\n]+')*)\s*", detail.strip())
    if not match:
        raise PolicyError("Нераспознанный формат ошибки архивных кластеров.")
    phrases = re.findall(r"'([^']+)'", match.group(1))
    if not phrases or len(set(phrases)) != len(phrases):
        raise PolicyError("Список архивных кластеров неоднозначен.")
    if not set(phrases).issubset(current) or set(phrases) & set(additions):
        raise PolicyError("WB назвал фразу, не входящую в исходный список минусов.")
    return phrases


def archived_to_remove(detail: str | None, current: list[str], additions: list[str]) -> list[str]:
    phrases = archived_report(detail, current, additions)
    if len(phrases) > MAX_ARCHIVED:
        raise PolicyError(f"WB назвал {len(phrases)} архивных минусов; автоматический лимит {MAX_ARCHIVED}.")
    return phrases


def desired_minus(current: list[str], additions: list[str], removed: list[str] | None = None) -> list[str]:
    """Preserve all other entries and reject duplicates, mass deletion and overflow."""
    remove = set(removed or [])
    result = [p for p in current if p not in remove]
    result += [p for p in additions if p not in result]
    if len(set(result)) != len(result) or not result or len(result) > MAX_MINUS:
        raise PolicyError("Недопустимый итоговый список минус-фраз.")
    return result
