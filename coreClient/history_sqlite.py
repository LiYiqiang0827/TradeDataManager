"""SQLite read routing over sealed history and a writable current database.

Only unqualified SELECT sources are routed. Explicit main.*, DML, PRAGMA
and schema operations retain the native connection's semantics.
"""

from __future__ import annotations

import json
import os
import re
import sqlite3
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import unquote, urlsplit

MANIFEST = "history_before_2026.json"
_HOT, _COLD, _BOTH = 1, 2, 3
_LEX = re.compile(
    r"""(?xs)
    (?P<skip>\s+|--[^\n]*|/\*.*?(?:\*/|\Z))
  | (?P<string>'(?:''|[^'])*')
  | (?P<quoted>"(?:""|[^"])*"|`(?:``|[^`])*`|\[[^\]]*\])
  | (?P<param>\?[0-9]*|[:@$][\w$]+)
  | (?P<word>[^\W\d][\w$]*)
  | (?P<number>\d+)
  | (?P<op>>=|<=|==|<>|!=|.)
"""
)
_STOP = set(
    "as on using where join inner cross natural left right full outer group order "
    "limit having window union except intersect indexed not returning".split()
)
_END = {"group", "order", "having", "limit", "window", "union", "except", "intersect", ";"}


@dataclass
class _Token:
    text: str
    kind: str
    start: int
    end: int
    depth: int
    value: object = None

    @property
    def kw(self):
        return self.text if self.kind in ("word", "op") else ""

    @property
    def name(self):
        return self.text if self.kind in ("word", "quoted") else ""


def _tokens(sql, params):
    depth = slot = 0
    names = {}
    for m in _LEX.finditer(sql):
        kind, raw = m.lastgroup, m.group()
        if kind == "skip":
            continue
        val = None
        text = raw.lower()
        if kind == "param":
            if raw.startswith("?"):
                index = int(raw[1:]) if len(raw) > 1 else slot + 1
            else:
                index = names.setdefault(raw, slot + 1)
            slot = max(index, slot)
            if isinstance(params, dict):
                val = params.get(raw[1:])
            elif isinstance(params, (tuple, list)) and 0 < index <= len(params):
                val = params[index - 1]
        elif kind == "string":
            val = raw[1:-1].replace("''", "'")
            text = val.lower()
        elif kind == "quoted":
            text = raw[1:-1].replace(raw[0] * 2, raw[0]).lower()
        elif kind == "number":
            val = raw
        depth -= raw == ")"
        yield _Token(text, kind, m.start(), m.end(), depth, val)
        depth += raw == "("


def _cte_names(tokens):
    """Return each WITH scope including its bodies. A nested CTE can shadow a real table."""
    scopes = []
    for i, t in enumerate(tokens):
        if t.kw != "with":
            continue
        top = []
        stop = len(tokens)
        for j in range(i + 1, len(tokens)):
            x = tokens[j]
            if x.depth < t.depth or x.kw == ";":
                stop = j
                break
            if x.depth == t.depth:
                top.append(x)
        top = iter(top)
        name = next(top, None)
        if name and name.kw == "recursive":
            name = next(top, None)
        while name and name.name:
            scopes.append((i, stop, name.name))
            if not any(x.kw == "as" for x in top):
                break
            if not any(x.kw == ")" for x in top):
                break
            comma = next(top, None)
            if not comma or comma.kw != ",":
                break
            name = next(top, None)
    return scopes


def _split(tokens, word):
    """Top-level boolean terms. BETWEEN consumes one AND."""
    if not tokens:
        return []
    base = min(t.depth for t in tokens)
    terms, start, between = [], 0, False
    for i, t in enumerate(tokens):
        if t.depth != base:
            continue
        if t.kw == "between":
            between = True
        elif t.kw == "and" and between:
            between = False
        elif t.kw == word:
            terms.append(tokens[start:i])
            start = i + 1
    return terms + [tokens[start:]]


def _side(value, op, cut):
    if not isinstance(value, (str, int)):
        return _BOTH
    v = str(value)
    pattern = r"[0-9]{8}" if len(cut) == 8 else r"[0-9]{4}-[0-9]{2}-[0-9]{2}(?:[ T].*)?"
    if not re.fullmatch(pattern, v):
        return _BOTH
    if op in ("=", "==", "is"):
        return _HOT if v >= cut else _COLD
    if op in (">", ">=") and v >= cut:
        return _HOT
    if (op == "<" and v <= cut) or (op == "<=" and v < cut):
        return _COLD
    return _BOTH


def _bounds(tokens, alias, column, cutoff, bare):
    """Return all possible tiers. Unrecognized expressions conservatively keep both."""
    if not tokens or any(t.kw == "case" for t in tokens):
        return _BOTH
    while (
        len(tokens) > 1
        and tokens[0].kw == "("
        and tokens[-1].kw == ")"
        and all(t.depth > tokens[0].depth for t in tokens[1:-1])
    ):
        tokens = tokens[1:-1]
    for op in ("or", "and"):
        terms = _split(tokens, op)
        if len(terms) > 1:
            result = 0 if op == "or" else _BOTH
            for term in terms:
                mask = _bounds(term, alias, column, cutoff, bare)
                result = (result | mask) if op == "or" else (result & mask)
            return result

    def field(part):
        return (bare and len(part) == 1 and part[0].name == column) or (
            len(part) == 3 and part[0].name == alias and part[1].kw == "." and part[2].name == column
        )

    rev = {"<": ">", "<=": ">=", ">": "<", ">=": "<=", "=": "=", "==": "==", "is": "is"}
    for i, t in enumerate(tokens):
        tail = tokens[i + 1 :]
        if field(tokens[:i]):
            if t.kw in rev and len(tail) == 1:
                return _side(tail[0].value, t.kw, cutoff)
            if t.kw == "between" and len(tail) == 3 and tail[1].kw == "and":
                return _side(tail[0].value, ">=", cutoff) & _side(tail[2].value, "<=", cutoff)
            if t.kw == "in" and len(tail) >= 3 and tail[0].kw == "(" and tail[-1].kw == ")":
                values = _split(tail[1:-1], ",")
                if values and all(len(v) == 1 for v in values):
                    sides = {_side(v[0].value, "=", cutoff) for v in values}
                    if len(sides) == 1:
                        return sides.pop()
        if i == 1 and t.kw in rev and field(tail):
            return _side(tokens[0].value, rev[t.kw], cutoff)
    return _BOTH


def _tiers(tables, sources, where, clause):
    """Infer independent bounds, then propagate date equality across a two-table join.

    An ON filter never limits the preserved side of an outer join.
    """
    specs = {
        alias or name: (tables[name][0].lower(), tables[name][1])
        for _, name, alias in sources
        if name in tables
    }
    kw = [t.kw if t.depth == clause[0].depth else "" for t in clause]
    using = set()
    if len(sources) == 2 and "using" in kw:
        using = {t.name for t in clause[kw.index("using") + 1 :] if t.name}
    sides = {}
    for q, (column, cut) in specs.items():
        bare = column in using or (
            len(sources) == len(specs) and sum(c == column for c, _ in specs.values()) == 1
        )
        sides[q] = _bounds(where, q, column, cut, bare)
    if len(sources) != 2 or len(specs) != 2 or "join" not in kw or "full" in kw:
        return sides
    a, b = specs
    on = clause[kw.index("on") + 1 :] if "on" in kw else []
    for q, keep in ((a, "left"), (b, "right")):
        if keep not in kw:
            sides[q] &= _bounds(on, q, *specs[q], False)
    equal = specs[a][0] == specs[b][0] and specs[a][0] in using
    if not any(t.kw in ("or", "case", "not") for t in on):
        for part in _split(on, "and"):
            if len(part) != 7 or part[3].kw not in ("=", "=="):
                continue
            left, right = part[:3], part[4:]
            if left[1].kw == right[1].kw == ".":
                pair = {(left[0].name, left[2].name), (right[0].name, right[2].name)}
                equal |= pair == {(q, specs[q][0]) for q in specs}
    if equal and specs[a][1] == specs[b][1]:
        if "right" not in kw:
            sides[b] &= sides[a]
        if "left" not in kw:
            sides[a] &= sides[b]
    return sides


def _quote(name):
    return '"' + name.replace('"', '""') + '"'


def _archive(config, name):
    mount = Path(config["mount"])
    folder = Path(config["cold_root"])
    marker = mount / "TradingDatabase/.tdm-volume"
    target = folder / name
    if (
        not mount.is_absolute()
        or not folder.resolve().is_relative_to(mount.resolve())
        or (mount.parts[:2] == ("/", "Volumes") and not mount.is_mount())
        or not config.get("marker")
        or not marker.is_file()
        or marker.read_text().strip() != config["marker"]
        or not target.is_file()
        or not target.resolve().is_relative_to(folder.resolve())
    ):
        raise FileNotFoundError(f"历史库未挂载、卷标不符或文件缺失，请连接归档盘：{target}")
    return target


class _Cursor(sqlite3.Cursor):
    def execute(self, sql, parameters=()):
        return super().execute(self.connection.route(sql, parameters), parameters)


class _Connection(sqlite3.Connection):
    _attached = False

    def cursor(self, factory=_Cursor):
        return super().cursor(factory)

    def execute(self, sql, parameters=()):
        return self.cursor().execute(sql, parameters)

    def route(self, sql, params):
        tokens = list(_tokens(sql, params))
        statement = next(
            (
                t.kw
                for t in tokens
                if t.depth == 0
                and t.kw
                in ("select", "insert", "update", "delete", "replace", "create", "drop", "alter", "pragma")
            ),
            None,
        )
        if statement != "select":
            return sql
        scopes = _cte_names(tokens)
        edits = []
        for i, t in enumerate(tokens):
            if t.kw != "select":
                continue
            end = next(
                (
                    j
                    for j in range(i + 1, len(tokens))
                    if tokens[j].depth < t.depth
                    or (tokens[j].depth == t.depth and tokens[j].kw in ("union", "except", "intersect"))
                ),
                len(tokens),
            )
            top = [j for j in range(i, end) if tokens[j].depth == t.depth]
            words = [tokens[j].kw for j in top]
            if "from" not in words:
                continue
            start = words.index("from")
            stop = next((k for k in range(start + 1, len(top)) if words[k] in _END | {"where"}), len(top))
            sources = []
            for k in range(start, stop):
                if words[k] not in ("from", "join", ",") or k + 1 >= stop:
                    continue
                src = tokens[top[k + 1]]
                table = src.name or (src.text if src.kind == "string" else "")
                n = k + 2
                if n < stop and words[n] == ".":
                    table = ""
                    n += 2
                elif n < stop and words[n] == "(":
                    table = ""
                elif src.kw == "(":
                    n += 1
                if any(a < i < b and name == table for a, b, name in scopes):
                    table = ""
                if n < stop and words[n] == "as":
                    n += 1
                alias = tokens[top[n]].name if n < stop and words[n] not in _STOP else ""
                sources.append((src, table, alias))
            if not any(table in self.tables for _, table, _ in sources):
                continue
            where = []
            if stop < len(top) and words[stop] == "where":
                last = next((top[k] for k in range(stop + 1, len(top)) if words[k] in _END), end)
                where = tokens[top[stop] + 1 : last]
            stars = {}
            clause = tokens[top[start] : (top[stop] if stop < len(top) else end)]
            tiers = _tiers(self.tables, sources, where, clause)
            for src, table, alias in sources:
                if table not in self.tables:
                    continue
                qualifier = alias or table
                tier = tiers[qualifier]
                if tier in (0, _HOT):
                    continue
                target = _archive(self.config, self.basename)
                if not self._attached:
                    super().execute(
                        "ATTACH DATABASE ? AS tdm_cold", (target.as_uri() + "?mode=ro&immutable=1",)
                    )
                    self._attached = True
                name = _quote(table)
                replacement = f"tdm_cold.{name}"
                if tier != _COLD:
                    rowids = set()
                    for j in range(i + 1, end):
                        tok = tokens[j]
                        if tok.name not in {"rowid", "_rowid_", "oid"} or tokens[j - 1].kw == "as":
                            continue
                        if (tokens[j - 1].kw == "." and tokens[j - 2].name == qualifier) or (
                            tokens[j - 1].kw != "." and len(sources) == 1
                        ):
                            rowids.add(tok.name)
                    fields = "".join(f"{x} AS {x}," for x in sorted(rowids)) + "*"
                    replacement = (
                        f"(SELECT {fields} FROM main.{name} UNION ALL "
                        f"SELECT {fields} FROM tdm_cold.{name})"
                    )
                    if not alias:
                        replacement += " AS " + name
                    if rowids:
                        cols = super().execute(f"PRAGMA main.table_xinfo({name})")
                        stars[qualifier] = ",".join(
                            f"{_quote(qualifier)}.{_quote(r[1])}" for r in cols if r[6] != 1
                        )
                edits.append((src.start, src.end, replacement))
            if stars:
                for k in range(1, start):
                    if words[k] != "*" or words[k + 1] not in (",", "from"):
                        continue
                    star = tokens[top[k]]
                    if words[k - 1] == ".":
                        q = tokens[top[k - 2]]
                        if q.name in stars:
                            edits.append((q.start, star.end, stars[q.name]))
                    elif words[k - 1] in ("select", "distinct", "all", ","):
                        items = [a or name for _, name, a in sources]
                        if all(items):
                            expanded = ",".join(stars.get(q, _quote(q) + ".*") for q in items)
                            edits.append((star.start, star.end, expanded))
        for a, b, text in sorted(edits, reverse=True):
            sql = sql[:a] + text + sql[b:]
        return sql


def connect(database, *args, **kwargs):
    """Drop-in for project connections, including pandas and file: URIs."""
    raw = os.fsdecode(database)
    path = Path(unquote(urlsplit(raw).path) if raw.startswith("file:") else raw).absolute()
    parent = path.parent
    if parent.name in {"legacy", "online"}:
        from coreClient.closed_storage import sealed_db
        sealed = sealed_db(path)
        if sealed is not None:
            database = sealed.as_uri() + "?mode=ro&immutable=1"
            kwargs["uri"] = True
    root = parent.parent if parent.name == "legacy" else parent
    manifest = root / MANIFEST
    config = json.loads(manifest.read_text(encoding="utf-8")) if manifest.is_file() else {}
    tables = config.get("sqlite", {}).get(str(path.relative_to(root)))
    if not tables:
        db = sqlite3.connect(database, *args, **kwargs)
        try:
            # Rebuild staging databases can carry cutoff metadata before sealing.
            # A production partition or any sealed copy must have a matching manifest.
            if (
                path.is_file()
                and sqlite3.Connection.execute(
                    db,
                    "SELECT 1 FROM main.sqlite_master WHERE name='tdm_history_partition' "
                    "AND (? OR EXISTS (SELECT 1 FROM main.sqlite_master "
                    "WHERE type='trigger' AND name GLOB 'tdm_cut_*'))",
                    (root.name == "offline" or manifest.is_file(),),
                ).fetchone()
            ):
                raise RuntimeError(f"已分库但分库表清单缺失，拒绝返回截断数据：{path}")
            return db
        except BaseException:
            db.close()
            raise
    if config["cutoff"] != "20260101" or not path.is_file():
        raise RuntimeError(f"分库配置或本地库异常：{path}")
    kwargs.update(factory=_Connection, uri=True)
    db = sqlite3.connect(database, *args, **kwargs)
    try:
        actual = {
            name: [column, cutoff]
            for name, column, cutoff in sqlite3.Connection.execute(
                db, "SELECT * FROM main.tdm_history_partition"
            )
        }
        if actual != tables:
            raise RuntimeError(f"分库表清单与本地库不符：{path}")
    except BaseException:
        db.close()
        raise
    db.basename = path.name
    db.config = config
    db.tables = {name.lower(): spec for name, spec in tables.items()}
    return db
