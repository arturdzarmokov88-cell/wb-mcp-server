"""Conservative policy for an owner-enabled, scoped advertising cleanup.

This module makes no WB requests. Only explicitly provisioned campaigns can be
cleaned, and the MCP action must still respect the client's approval settings.
"""
from __future__ import annotations

import json
import math
import re
from typing import Any

PROFILES = {"winter_boy_denim", "demi_boy_graphite", "custom"}
MAX_MINUS = 1000


class PolicyError(ValueError):
    pass


def parse_targets(raw: str) -> dict[tuple[int, int], str]:
    """Validate initial targets supplied at deployment."""
    try:
        obj = json.loads(raw)
    except (TypeError, ValueError) as exc:
        raise PolicyError("Некорректный JSON WB_AUTONOMOUS_ADS_TARGETS.") from exc
    if not isinstance(obj, list) or not obj:
        raise PolicyError("Укажите хотя бы одну точную связку кампания/товар.")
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


COMMON = {"holiday", "gifts", "sets", "girls", "adults", "infants", "no_snood"}
CATEGORIES = {
    "custom": COMMON | {"season", "hood", "pompom", "black", "thin"},
    "winter_boy_denim": COMMON | {"season", "hood", "pompom"},
    "demi_boy_graphite": COMMON | {"black", "thin"},
}


def validate_rules(profile: str, rules: dict) -> dict:
    if profile not in PROFILES or not isinstance(rules, dict) or set(rules) - {"disabled", "keep", "exclude"}:
        raise PolicyError("Неизвестный профиль или параметр правил.")
    out = {}
    for key in ("disabled", "keep", "exclude"):
        values = rules.get(key, [])
        if not isinstance(values, list) or not all(isinstance(v, str) and v.strip() for v in values):
            raise PolicyError("Нужен список непустых строк.")
        out[key] = sorted({_norm(v) for v in values})
    if set(out["disabled"]) - CATEGORIES[profile]:
        raise PolicyError("Неизвестная категория для этого профиля.")
    protected = _GRAPHITE_KEEP if profile == "demi_boy_graphite" else set()
    if set(out["exclude"]) & (protected | set(out["keep"])):
        raise PolicyError("Фраза защищена от исключения.")
    return out


def reason(phrase: str, profile: str, rules: dict | None = None) -> str | None:
    """Match normalized text, always send the original WB phrase."""
    if profile not in PROFILES:
        raise PolicyError("Неизвестный профиль.")
    q = _norm(phrase)
    rules = rules or {}
    if q in rules.get("keep", ()) or (profile == "demi_boy_graphite" and q in _GRAPHITE_KEEP):
        return None
    if q in rules.get("exclude", ()):
        return "точное совпадение с правилом владельца"
    enabled = CATEGORIES[profile].difference(rules.get("disabled", ()))
    boy = _has(q, r"\b(?:мальчик|юнош)\w*")
    girl = _has(q, r"\bдевоч\w*")
    child = boy or girl or _has(q, r"\b(?:дет|ребен|подрост)\w*|\b\d+\s*(?:лет|год[а]?)\b")
    product = _has(q, r"\b(?:шап|снуд)\w*")
    if "holiday" in enabled and _has(q, r"\bновогод\w*|\bнов(?:ый|ому|ым|ого|ом)\s+(?:20\d\d\s+)?год(?:у|ом|а)?\b"):
        return "новогодний запрос"
    if not product and "gifts" in enabled and _has(q, r"\bподар\w*"):
        return "подарочный запрос без шапки/снуда"
    if not product and "sets" in enabled and _has(q, r"\bнабор(?:ы|а|у|ом|е|ов|ам|ами|ах)?\b"):
        return "набор без шапки/снуда"
    if "girls" in enabled and girl and not boy:
        return "девочковый запрос"
    if "adults" in enabled and not child and _has(q, r"\b(?:женск|мужск|взросл)\w*|\bдля (?:женщин|мужчин)\w*"):
        return "взрослая аудитория"
    if "infants" in enabled and product and _has(q, r"\bдо (?:1 )?года\b|\bна годик\b|\bдля малыша\b|\bноворожден\w*"):
        return "возраст до года/малыш"
    if "no_snood" in enabled and _has(q, r"\bбез снуда\b") and _has(q, r"\bшап\w*"):
        return "шапка без снуда, а товар — комплект"
    if "hood" in enabled and _has(q, r"\bкапор\w*") and not _has(q, r"\b(?:без|не)\s+капор\w*"):
        return "капор"
    if "pompom" in enabled and _has(q, r"\b(?:помпон|бубон|бамбон|помпончик)\w*") and not _has(
            q, r"\b(?:без|не|нет)\b(?:[\s-]+\w+){0,3}[\s-]+(?:помпон|бубон|бамбон)\w*|\b(?:помпон|бубон|бамбон)\w* (?:нет|не нужен)\b"):
        return "помпон или бубон"
    if "season" in enabled and product and _has(q, r"\b(?:осен|весен|весн|демисезон)\w*") and not _has(q, r"\b(?:зим|флис)\w*"):
        return "явно другой сезон"
    if "black" in enabled and product and _has(q, r"\bчерн\w*") and not _has(q, r"\b(?:сер|графит)\w*"):
        return "явно чёрный цвет вместо графита"
    if "thin" in enabled and product and _has(q, r"\bтонк\w*") and not _has(q, r"\bне тонк\w*"):
        return "тонкая шапка (другая линия)"
    return None


def plan(rows: list[dict[str, Any]], current: list[str], profile: str, rules: dict | None = None) -> dict:
    rules = validate_rules(profile, {} if rules is None else rules)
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
        why = reason(q, profile, rules)
        metrics = {k: row.get(k) for k in ("views", "clicks", "atbs", "orders")}
        known = all(type(v) in (int, float) and math.isfinite(v) and v >= 0 and v == int(v) for v in metrics.values() if v is not None) and all(v is not None for v in metrics.values())
        item = {"phrase": q, "reason": why, **metrics}
        if why and known and metrics["views"] > 0 and metrics["atbs"] == 0 and metrics["orders"] == 0:
            candidates.append(item)
        elif why or (known and metrics["views"] >= 300 and metrics["orders"] == 0):
            review.append(item)
    return {"candidates": candidates, "review": review, "checked": len(rows), "minus_before": len(current)}


def archived_in_request(detail: str | None, sent: list[str]) -> list[str]:
    """Identify exact submitted phrases from the complete WB error.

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
    if not set(phrases).issubset(sent):
        raise PolicyError("WB назвал фразу вне отправленного списка.")
    return phrases


def archived_report(detail: str | None, current: list[str], additions: list[str]) -> list[str]:
    phrases = archived_in_request(detail, current)
    if set(phrases) & set(additions):
        raise PolicyError("WB назвал фразу, не входящую в исходный список минусов.")
    return phrases


def archived_to_remove(detail: str | None, current: list[str], additions: list[str]) -> list[str]:
    return archived_report(detail, current, additions)


def desired_minus(current: list[str], additions: list[str], removed: list[str] | None = None) -> list[str]:
    """Preserve all other entries and reject duplicates, mass deletion and overflow."""
    remove = set(removed or [])
    result = [p for p in current if p not in remove]
    result += [p for p in additions if p not in result]
    if len(set(result)) != len(result) or not result or len(result) > MAX_MINUS:
        raise PolicyError("Недопустимый итоговый список минус-фраз.")
    return result
