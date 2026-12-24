# -*- coding: utf-8 -*-
"""Extract database table names from SQL statements.

The module is self-contained and uses only syntax that is valid in both
Jython 2.7 and CPython 2.7/3.x.

Public API:
    extract_tables(sql, with_statement=True)
        -> list[(statement_type, table_name)] by default, e.g.
           [("SELECT", "hr.employees"), ("DELETE", "staging.tmp")]
        -> list[table_name] when with_statement=False
    extract_table_names(sql) -> list[table_name]  (old string-only result)

The parser is deliberately focused on table references rather than building a
complete SQL AST.  It understands query blocks, DML statements, CTEs, derived
tables, subqueries, joins, and the lexing details that commonly trip up simple
regular-expression based extractors (comments, Oracle q-quoted strings,
dollar-quoted strings, quoted identifiers, etc.).

Returned table names preserve the spelling and quoting used in the SQL.  CTE
names, table aliases, column aliases, derived-table aliases and table-valued
functions are not returned.  Results are unique and ordered by the text
position of their first occurrence.
"""

try:
    _text_type = unicode
except NameError:  # pragma: no cover - CPython 3
    _text_type = str


class SQLParseError(ValueError):
    """Raised when the SQL text cannot be tokenized safely."""


class _Token(object):
    __slots__ = ("kind", "value", "upper", "start", "end")

    def __init__(self, kind, value, start, end, upper=None):
        self.kind = kind
        self.value = value
        self.start = start
        self.end = end
        self.upper = upper if upper is not None else ""

    def is_word(self, word):
        return self.kind == "IDENT" and self.upper == word

    def __repr__(self):  # pragma: no cover - debugging helper
        return "_Token(%r, %r, %r, %r)" % (
            self.kind, self.value, self.start, self.end)


def _is_ident_start(ch):
    return (ch == "_" or ch == "$" or ch == "#" or ch.isalpha()
            or ord(ch) >= 128)


def _is_ident_part(ch):
    return _is_ident_start(ch) or ch.isdigit()


def _qident_content(value):
    """Return the unescaped content of a quoted identifier token."""
    opener = value[0]
    closer = opener
    if opener == "[":
        closer = "]"
    inner = value[1:-1]
    if opener == "[":
        return inner.replace("]]", "]")
    return inner.replace(closer + closer, closer)


_OPEN_TO_CLOSE = {"[": "]", "{": "}", "(": ")", "<": ">"}


class _Lexer(object):
    def __init__(self, sql):
        self.sql = sql
        self.n = len(sql)
        self.tokens = []

    def _error(self, message, pos):
        raise SQLParseError("%s at position %d" % (message, pos))

    def _add(self, kind, value, start, end, upper=None):
        self.tokens.append(_Token(kind, value, start, end, upper))

    def _scan_single_quoted(self, quote_pos, backslash_escapes=False):
        """Scan a standard single-quoted string; return index after it."""
        sql = self.sql
        n = self.n
        j = quote_pos + 1
        while j < n:
            ch = sql[j]
            if backslash_escapes and ch == "\\":
                j += 2
                continue
            if ch == "'":
                if j + 1 < n and sql[j + 1] == "'":
                    j += 2
                    continue
                return j + 1
            j += 1
        self._error("Unterminated string literal", quote_pos)

    def _scan_q_quoted(self, start, quote_pos):
        """Scan an Oracle q-quoted literal.

        ``start`` is the beginning of the optional N/NQ prefix and
        ``quote_pos`` points at the opening apostrophe after q/Q.
        """
        sql = self.sql
        n = self.n
        if quote_pos + 1 >= n:
            self._error("Unterminated q-quoted string literal", start)
        opener = sql[quote_pos + 1]
        closer = _OPEN_TO_CLOSE.get(opener, opener)
        terminator = closer + "'"
        end = sql.find(terminator, quote_pos + 2)
        if end < 0:
            self._error("Unterminated q-quoted string literal", start)
        return end + 2

    def _scan_dollar_quoted(self, pos):
        """Return index after a PostgreSQL dollar-quoted string, or None."""
        sql = self.sql
        n = self.n
        j = pos + 1
        # A dollar-quote tag is empty or an identifier-like word without '$'.
        while j < n and (sql[j] == "_" or sql[j].isalnum()
                         or ord(sql[j]) >= 128):
            j += 1
        if j < n and sql[j] == "$":
            tag = sql[pos:j + 1]
            end = sql.find(tag, j + 1)
            if end < 0:
                self._error("Unterminated dollar-quoted string literal", pos)
            return end + len(tag)
        return None

    def _scan_quoted_ident(self, pos, opener, closer):
        sql = self.sql
        n = self.n
        j = pos + 1
        while j < n:
            ch = sql[j]
            if ch == closer:
                if j + 1 < n and sql[j + 1] == closer:
                    j += 2
                    continue
                value = sql[pos:j + 1]
                self._add("QIDENT", value, pos, j + 1)
                return j + 1
            j += 1
        self._error("Unterminated quoted identifier", pos)

    def tokenize(self):
        sql = self.sql
        n = self.n
        i = 0
        while i < n:
            ch = sql[i]
            nxt = sql[i + 1] if i + 1 < n else ""

            if ch.isspace():
                i += 1
                continue

            # -- line comment
            if ch == "-" and nxt == "-":
                i += 2
                while i < n and sql[i] not in "\r\n":
                    i += 1
                continue

            # /* block comment or hint */
            if ch == "/" and nxt == "*":
                end = sql.find("*/", i + 2)
                if end < 0:
                    self._error("Unterminated block comment", i)
                i = end + 2
                continue

            # MySQL-style # comment (only when followed by whitespace, so
            # SQL Server #temp and Oracle identifiers containing # still work)
            if ch == "#" and nxt and nxt.isspace():
                i += 1
                while i < n and sql[i] not in "\r\n":
                    i += 1
                continue

            # Oracle q'[...]' and nq'[...]' literals
            if ch in "qQ" and nxt == "'":
                end = self._scan_q_quoted(i, i + 1)
                self._add("STRING", sql[i:end], i, end)
                i = end
                continue
            if (ch in "nN" and i + 2 < n and sql[i + 1] in "qQ"
                    and sql[i + 2] == "'"):
                end = self._scan_q_quoted(i, i + 2)
                self._add("STRING", sql[i:end], i, end)
                i = end
                continue

            # National character literal N'...'
            if ch in "nN" and nxt == "'":
                end = self._scan_single_quoted(i + 1)
                self._add("STRING", sql[i:end], i, end)
                i = end
                continue

            # PostgreSQL escape string E'...'
            if ch in "eE" and nxt == "'":
                end = self._scan_single_quoted(i + 1, backslash_escapes=True)
                self._add("STRING", sql[i:end], i, end)
                i = end
                continue

            # Standard single-quoted string.  Doubled apostrophes escape a
            # quote; backslashes are ordinary characters (Oracle semantics).
            if ch == "'":
                end = self._scan_single_quoted(i)
                self._add("STRING", sql[i:end], i, end)
                i = end
                continue

            # PostgreSQL dollar-quoted string
            if ch == "$":
                end = self._scan_dollar_quoted(i)
                if end is not None:
                    self._add("STRING", sql[i:end], i, end)
                    i = end
                    continue

            # Quoted identifiers: "name", `name`, [name]
            if ch == '"':
                i = self._scan_quoted_ident(i, '"', '"')
                continue
            if ch == "`":
                i = self._scan_quoted_ident(i, "`", "`")
                continue
            if ch == "[":
                i = self._scan_quoted_ident(i, "[", "]")
                continue

            # Unquoted identifier / keyword
            if _is_ident_start(ch):
                j = i + 1
                while j < n and _is_ident_part(sql[j]):
                    j += 1
                value = sql[i:j]
                self._add("IDENT", value, i, j, value.upper())
                i = j
                continue

            # Number
            if ch.isdigit():
                j = i + 1
                while j < n and (sql[j].isdigit() or sql[j].isalpha()
                                 or sql[j] in "._"):
                    j += 1
                self._add("NUMBER", sql[i:j], i, j)
                i = j
                continue

            # Punctuation and operators
            self._add("SYM", ch, i, i + 1)
            i += 1

        return self.tokens


class _Factor(object):
    __slots__ = ("name", "key", "pos", "is_table", "is_cte", "alias_key")

    def __init__(self, name=None, key=None, pos=0, is_table=False,
                 is_cte=False, alias_key=None):
        self.name = name
        self.key = key
        self.pos = pos
        self.is_table = is_table
        self.is_cte = is_cte
        self.alias_key = alias_key


# Words that terminate a FROM clause at the current parenthesis depth.
_FROM_BOUNDARIES = frozenset([
    "WHERE", "GROUP", "HAVING", "WINDOW", "QUALIFY", "ORDER", "LIMIT",
    "OFFSET", "FETCH", "FOR", "CONNECT", "START", "MODEL", "RETURNING",
    "OPTION", "UNION", "INTERSECT", "EXCEPT", "MINUS", "INTO", "EXECUTE",
])

# Words which cannot be an implicit (AS-less) table alias.
_ALIAS_STOPPERS = frozenset(list(_FROM_BOUNDARIES) + [
    "FROM", "SELECT", "AS", "ON", "USING", "SET", "WITH", "VALUES",
    "JOIN", "INNER", "LEFT", "RIGHT", "FULL", "OUTER", "CROSS", "NATURAL",
    "STRAIGHT_JOIN", "APPLY", "LATERAL", "VIEW", "PIVOT", "UNPIVOT",
    "MATCH_RECOGNIZE", "TABLESAMPLE", "SAMPLE", "PARTITION", "SUBPARTITION",
    "VERSIONS", "WHEN", "THEN", "ELSE", "END", "SEARCH", "CYCLE",
    "USE", "FORCE", "IGNORE", "LOCK", "KEY", "UPDATE", "DELETE", "INSERT",
    "MERGE", "AND", "OR", "NOT",
])

_SET_OPERATORS = frozenset(["UNION", "INTERSECT", "EXCEPT", "MINUS"])

# Words that cannot begin a table factor in FROM position.  This is kept
# narrower than _ALIAS_STOPPERS so that valid non-reserved table names such
# as KEY, VIEW, LOCK, SEARCH, or CYCLE are still accepted.
_BAD_FACTOR_WORDS = frozenset([
    "WHERE", "GROUP", "HAVING", "WINDOW", "QUALIFY", "ORDER", "LIMIT",
    "OFFSET", "FETCH", "FOR", "CONNECT", "START", "MODEL", "RETURNING",
    "OPTION", "UNION", "INTERSECT", "EXCEPT", "MINUS", "INTO", "ON",
    "USING", "JOIN", "INNER", "LEFT", "RIGHT", "FULL", "OUTER", "CROSS",
    "NATURAL", "STRAIGHT_JOIN", "APPLY", "LATERAL", "SET", "WHEN", "THEN",
    "ELSE", "END", "SELECT", "FROM", "WITH", "AS", "VALUES", "PIVOT",
    "UNPIVOT", "MATCH_RECOGNIZE", "TABLESAMPLE", "SAMPLE", "PARTITION",
    "SUBPARTITION", "VERSIONS", "AND", "OR", "NOT", "EXISTS", "IN", "IS",
    "LIKE", "BETWEEN", "CASE", "ASC", "DESC", "NULLS", "BY", "ONLY",
    "UPDATE", "DELETE", "INSERT", "MERGE",
])

_JOIN_MODIFIERS = frozenset([
    "NATURAL", "LEFT", "RIGHT", "FULL", "INNER", "OUTER", "CROSS",
    "SEMI", "ANTI", "ASOF", "POSITIONAL",
])


class _Extractor(object):
    def __init__(self, sql, strict=True):
        self.sql = sql
        self.tokens = _Lexer(sql).tokenize()
        self.match = self._build_paren_map(strict)
        # (source_position, raw_name, dedupe_key, statement_type)
        self.occurrences = []

    def _build_paren_map(self, strict=True):
        match = {}
        stack = []
        for idx, tok in enumerate(self.tokens):
            if tok.kind == "SYM" and tok.value == "(":
                stack.append(idx)
            elif tok.kind == "SYM" and tok.value == ")":
                if not stack:
                    if strict:
                        raise SQLParseError(
                            "Unmatched ')' at position %d" % tok.start)
                    continue
                open_idx = stack.pop()
                match[open_idx] = idx
                match[idx] = open_idx
        if stack:
            if strict:
                tok = self.tokens[stack[-1]]
                raise SQLParseError(
                    "Unmatched '(' at position %d" % tok.start)
            # Best-effort mode: treat each unmatched '(' as an empty group so
            # parsing continues with the tokens that follow it.
            for open_idx in stack:
                match[open_idx] = open_idx
        return match

    # ------------------------------------------------------------------
    # Token / identifier helpers
    # ------------------------------------------------------------------
    def _tok(self, i, end=None):
        if i < 0 or (end is not None and i >= end) or i >= len(self.tokens):
            return None
        return self.tokens[i]

    def _is_ident(self, tok):
        return tok is not None and tok.kind in ("IDENT", "QIDENT")

    def _is_sym(self, tok, value):
        return tok is not None and tok.kind == "SYM" and tok.value == value

    def _part_key(self, tok):
        if tok.kind == "QIDENT":
            content = _qident_content(tok.value)
        else:
            content = tok.upper
        # Length-prefixed so embedded dots cannot cause key collisions.
        return "%d:%s" % (len(content), content)

    def _ident_key(self, tok):
        return self._part_key(tok)

    def _prev_word(self, i, region_start):
        if i <= region_start:
            return None
        prev = self.tokens[i - 1]
        if prev.kind == "IDENT":
            return prev.upper
        return None

    def _record(self, raw, key, pos, sink=None, stmt_type="SELECT"):
        item = (pos, raw, key, stmt_type)
        if sink is not None:
            sink.append(item)
            return
        self.occurrences.append(item)

    def _record_sink(self, sink):
        self.occurrences.extend(sink)

    # ------------------------------------------------------------------
    # Parenthesis / region helpers
    # ------------------------------------------------------------------
    def _starts_query(self, pos, end):
        j = pos
        while j < end and self._is_sym(self.tokens[j], "("):
            j += 1
        if j >= end:
            return False
        tok = self.tokens[j]
        if tok.kind != "IDENT":
            return False
        return tok.upper in (
            "SELECT", "WITH", "VALUES", "INSERT", "UPDATE", "DELETE", "MERGE")

    def _statement_end(self, start, end):
        """Find the next top-level semicolon, skipping parentheses."""
        j = start
        while j < end:
            tok = self.tokens[j]
            if self._is_sym(tok, "("):
                j = self.match[j] + 1
                continue
            if self._is_sym(tok, ";"):
                return j
            j += 1
        return end

    def _find_top_level_word(self, start, end, word, stop_words=None):
        """Return index of top-level ``word`` or None.

        Stops searching when a word in ``stop_words`` is reached.
        """
        j = start
        while j < end:
            tok = self.tokens[j]
            if self._is_sym(tok, "("):
                j = self.match[j] + 1
                continue
            if self._is_sym(tok, ";"):
                return None
            if tok.kind == "IDENT":
                if tok.upper == word:
                    return j
                if stop_words and tok.upper in stop_words:
                    return None
            j += 1
        return None

    def _find_top_level_words(self, start, end, wanted):
        """Return a dict of first top-level positions for words in wanted."""
        found = {}
        j = start
        while j < end:
            tok = self.tokens[j]
            if self._is_sym(tok, "("):
                j = self.match[j] + 1
                continue
            if self._is_sym(tok, ";"):
                break
            if tok.kind == "IDENT" and tok.upper in wanted:
                if tok.upper not in found:
                    found[tok.upper] = j
            j += 1
        return found

    # ------------------------------------------------------------------
    # Entry point
    # ------------------------------------------------------------------
    def run(self, with_statement=True):
        self._scan(0, len(self.tokens), frozenset())
        ordered = sorted(self.occurrences, key=lambda item: item[0])
        seen = set()
        result = []
        for _pos, raw, key, stmt_type in ordered:
            if with_statement:
                ident = (stmt_type, key)
                if ident in seen:
                    continue
                seen.add(ident)
                result.append((stmt_type, raw))
            else:
                if key in seen:
                    continue
                seen.add(key)
                result.append(raw)
        return result

    # ------------------------------------------------------------------
    # Generic recursive scanner
    # ------------------------------------------------------------------
    def _scan(self, start, end, ctes):
        i = start
        while i < end:
            tok = self.tokens[i]

            if self._is_sym(tok, "("):
                close = self.match[i]
                self._scan(i + 1, close, ctes)
                i = close + 1
                continue

            if tok.kind != "IDENT":
                i += 1
                continue

            upper = tok.upper
            prev = self._prev_word(i, start)

            if upper == "WITH":
                if self._looks_like_cte(i, start, end):
                    i = self._parse_with(i, end, ctes)
                    continue
                i += 1
                continue

            if upper == "SELECT":
                self._parse_select(i, end, ctes)
                i += 1
                continue

            if upper == "INSERT":
                if prev not in ("THEN", "ON", "BEFORE", "AFTER", "INSTEAD",
                                "OF", "GRANT", "REVOKE", "FOR", "OR", ","):
                    self._parse_insert(i, end, ctes)
                i += 1
                continue

            if upper == "REPLACE":
                # MySQL/SQLite REPLACE INTO table ... (but not REPLACE(...))
                nxt = self._tok(i + 1, end)
                if nxt is not None and nxt.kind == "IDENT" and \
                        nxt.upper in ("INTO", "LOW_PRIORITY", "DELAYED"):
                    if prev not in ("OR", "THEN"):
                        self._parse_insert(i, end, ctes)
                i += 1
                continue

            if upper == "UPDATE":
                if prev not in ("FOR", "KEY", "DO", "THEN", "BEFORE",
                                "AFTER", "INSTEAD", "OF", "ON", "GRANT",
                                "REVOKE", "OR", ","):
                    self._parse_update(i, end, ctes)
                i += 1
                continue

            if upper == "DELETE":
                if prev not in ("ON", "BEFORE", "AFTER", "INSTEAD", "OF",
                                "THEN", "GRANT", "REVOKE", "OR", ","):
                    self._parse_delete(i, end, ctes)
                i += 1
                continue

            if upper == "MERGE":
                if prev not in ("THEN", "BEFORE", "AFTER", "INSTEAD", "OF"):
                    self._parse_merge(i, end, ctes)
                i += 1
                continue

            if upper == "TRUNCATE":
                if prev not in ("BEFORE", "AFTER", "INSTEAD", "OF", "ON",
                                "OR", ",", "GRANT", "REVOKE"):
                    self._parse_truncate(i, end, ctes)
                i += 1
                continue

            i += 1

    # ------------------------------------------------------------------
    # TRUNCATE
    # ------------------------------------------------------------------
    def _parse_truncate(self, i, end, ctes):
        stmt_end = self._statement_end(i + 1, end)
        j = i + 1

        # Optional prefixes: TABLE, ONLY, IF EXISTS
        while j < stmt_end:
            tok = self.tokens[j]
            if tok.kind != "IDENT":
                break
            up = tok.upper
            if up in ("TABLE", "ONLY"):
                j += 1
                continue
            if up == "IF":
                nxt = self._tok(j + 1, stmt_end)
                if nxt is not None and nxt.is_word("EXISTS"):
                    j += 2
                    continue
            break

        # One or more comma-separated table names.  Anything after the list
        # is a TRUNCATE option (DROP/REUSE STORAGE, CASCADE, RESTART IDENTITY,
        # WITH (PARTITIONS ...), etc.).
        while j < stmt_end:
            tok = self.tokens[j]
            if tok.kind == "IDENT" and tok.upper in _BAD_FACTOR_WORDS:
                break
            parsed = self._parse_name(j, stmt_end)
            if parsed is None:
                break
            j, raw, key, parts_count, has_dblink, pos = parsed

            # Optional PostgreSQL inheritance star and partition selector.
            while j < stmt_end:
                tok = self.tokens[j]
                if self._is_sym(tok, "*"):
                    j += 1
                    continue
                if tok.kind == "IDENT" and tok.upper in ("PARTITION",
                                                          "SUBPARTITION"):
                    j += 1
                    if j < stmt_end and self._is_sym(self.tokens[j], "("):
                        j = self.match[j] + 1
                    continue
                break

            is_cte = (parts_count == 1 and not has_dblink and key in ctes)
            if not is_cte:
                self._record(raw, key, pos, stmt_type="TRUNCATE")

            tok = self._tok(j, stmt_end)
            if self._is_sym(tok, ","):
                j += 1
                continue
            break

    # ------------------------------------------------------------------
    # WITH / CTE handling
    # ------------------------------------------------------------------
    def _looks_like_cte(self, i, region_start, end):
        prev = self._prev_word(i, region_start)
        if prev == "START":  # CONNECT BY ... START WITH
            return False

        j = i + 1
        tok = self._tok(j, end)
        if tok is not None and tok.is_word("RECURSIVE"):
            nxt = self._tok(j + 1, end)
            # "WITH recursive AS (...)" names the CTE "recursive"; only treat
            # RECURSIVE as a modifier when another name follows it.
            if self._is_ident(nxt) and not (
                    nxt.kind == "IDENT" and nxt.upper == "AS"):
                j += 1
        if not self._is_ident(self._tok(j, end)):
            return False
        j += 1

        # Optional CTE column list.
        tok = self._tok(j, end)
        if self._is_sym(tok, "("):
            close = self.match.get(j)
            if close is None or close >= end:
                return False
            j = close + 1

        tok = self._tok(j, end)
        if tok is None or not tok.is_word("AS"):
            return False
        j += 1

        # PostgreSQL: AS [NOT] MATERIALIZED (...)
        tok = self._tok(j, end)
        if tok is not None and tok.is_word("NOT"):
            nxt = self._tok(j + 1, end)
            if nxt is not None and nxt.is_word("MATERIALIZED"):
                j += 2
        else:
            tok = self._tok(j, end)
            if tok is not None and tok.is_word("MATERIALIZED"):
                j += 1

        tok = self._tok(j, end)
        return self._is_sym(tok, "(")

    def _parse_with(self, i, end, ctes):
        stmt_end = self._statement_end(i + 1, end)
        scope = set(ctes)
        j = i + 1

        tok = self._tok(j, stmt_end)
        if tok is not None and tok.is_word("RECURSIVE"):
            nxt = self._tok(j + 1, stmt_end)
            if self._is_ident(nxt) and not (
                    nxt.kind == "IDENT" and nxt.upper == "AS"):
                j += 1

        while j < stmt_end:
            name_tok = self._tok(j, stmt_end)
            if not self._is_ident(name_tok):
                break
            name_key = self._ident_key(name_tok)
            j += 1

            # Optional column list: cte (a, b) AS (...)
            tok = self._tok(j, stmt_end)
            if self._is_sym(tok, "("):
                close = self.match.get(j)
                if close is None or close >= stmt_end:
                    break
                j = close + 1

            tok = self._tok(j, stmt_end)
            if tok is not None and tok.is_word("AS"):
                j += 1

            # Optional [NOT] MATERIALIZED between AS and the body.
            tok = self._tok(j, stmt_end)
            if tok is not None and tok.is_word("NOT"):
                nxt = self._tok(j + 1, stmt_end)
                if nxt is not None and nxt.is_word("MATERIALIZED"):
                    j += 2
            else:
                tok = self._tok(j, stmt_end)
                if tok is not None and tok.is_word("MATERIALIZED"):
                    j += 1

            tok = self._tok(j, stmt_end)
            if not self._is_sym(tok, "("):
                break
            close = self.match[j]

            # The CTE is visible in its own body (for recursion) and in all
            # later CTE bodies and in the main statement.
            scope.add(name_key)
            self._scan(j + 1, close, scope)
            j = close + 1

            # Oracle/ANSI recursive CTE clauses: SEARCH ... SET ..., CYCLE ...
            while j < stmt_end:
                tok = self._tok(j, stmt_end)
                if tok is not None and tok.kind == "IDENT" and \
                        tok.upper in ("SEARCH", "CYCLE"):
                    j = self._skip_search_cycle(j, stmt_end)
                    continue
                break

            tok = self._tok(j, stmt_end)
            if self._is_sym(tok, ","):
                j += 1
                continue
            break

        if j < stmt_end:
            self._scan(j, stmt_end, scope)
        return stmt_end

    def _skip_search_cycle(self, j, end):
        tok = self.tokens[j]
        if tok.upper == "SEARCH":
            j += 1
            # SEARCH {DEPTH|BREADTH} FIRST BY col, col SET ord_col
            while j < end:
                t = self.tokens[j]
                if self._is_sym(t, "("):
                    j = self.match[j] + 1
                    continue
                if t.is_word("SET"):
                    j += 1
                    if self._is_ident(self._tok(j, end)):
                        j += 1
                    break
                j += 1
            return j

        # CYCLE col, col SET mark_col TO value DEFAULT value
        j += 1
        while j < end:
            t = self.tokens[j]
            if self._is_sym(t, "("):
                j = self.match[j] + 1
                continue
            if t.is_word("SET"):
                j += 1
                if self._is_ident(self._tok(j, end)):
                    j += 1
                break
            j += 1
        tok = self._tok(j, end)
        if tok is not None and tok.is_word("TO"):
            j = self._skip_simple_value(j + 1, end)
        tok = self._tok(j, end)
        if tok is not None and tok.is_word("DEFAULT"):
            j = self._skip_simple_value(j + 1, end)
        return j

    def _skip_simple_value(self, j, end):
        tok = self._tok(j, end)
        if tok is None:
            return j
        if self._is_sym(tok, "("):
            return self.match[j] + 1
        if self._is_sym(tok, ":") or self._is_sym(tok, "?"):
            return min(j + 2, end)
        j += 1
        # Optional function-call parentheses, e.g. CAST(...)
        if j < end and self._is_sym(self.tokens[j], "("):
            j = self.match[j] + 1
        return j

    # ------------------------------------------------------------------
    # SELECT
    # ------------------------------------------------------------------
    def _parse_select(self, i, end, ctes):
        from_pos = None
        j = i + 1
        while j < end:
            tok = self.tokens[j]
            if self._is_sym(tok, "("):
                j = self.match[j] + 1
                continue
            if self._is_sym(tok, ";"):
                break
            if tok.kind == "IDENT":
                if tok.upper in _SET_OPERATORS:
                    # BigQuery's SELECT * EXCEPT (col1, col2) modifier looks
                    # like a set operator.  Skipping the parenthesis is safe
                    # even for a real EXCEPT (SELECT ...): the nested SELECT
                    # is visited by the recursive scanner.
                    if tok.upper == "EXCEPT":
                        nxt = self._tok(j + 1, end)
                        if self._is_sym(nxt, "("):
                            close = self.match.get(j + 1)
                            if close is not None and close < end:
                                j = close + 1
                                continue
                    break
                if tok.upper == "FROM":
                    from_pos = j
                    break
            j += 1

        if from_pos is None:
            return

        # This SELECT term ends at the next set operator or semicolon.
        term_end = end
        j = from_pos + 1
        while j < end:
            tok = self.tokens[j]
            if self._is_sym(tok, "("):
                j = self.match[j] + 1
                continue
            if self._is_sym(tok, ";"):
                term_end = j
                break
            if tok.kind == "IDENT" and tok.upper in _SET_OPERATORS:
                term_end = j
                break
            j += 1

        self._parse_from_list(from_pos + 1, term_end, ctes)

    # ------------------------------------------------------------------
    # INSERT
    # ------------------------------------------------------------------
    def _parse_insert(self, i, end, ctes):
        stmt_end = self._statement_end(i + 1, end)
        stmt_type = "REPLACE" if self.tokens[i].is_word("REPLACE") else "INSERT"
        j = i + 1
        multi = False
        overwrite = False

        while j < stmt_end:
            tok = self.tokens[j]
            if tok.kind != "IDENT":
                break
            up = tok.upper
            if up in ("LOW_PRIORITY", "DELAYED", "HIGH_PRIORITY", "IGNORE"):
                j += 1
                continue
            if up == "OVERWRITE":
                overwrite = True
                j += 1
                continue
            if up in ("ALL", "FIRST"):
                multi = True
                j += 1
                continue
            if up == "OR":
                nxt = self._tok(j + 1, stmt_end)
                if nxt is not None and nxt.kind == "IDENT" and nxt.upper in (
                        "REPLACE", "IGNORE", "ABORT", "FAIL", "ROLLBACK"):
                    j += 2
                    continue
            break

        if overwrite:
            tok = self._tok(j, stmt_end)
            if tok is not None and tok.kind == "IDENT" and \
                    tok.upper in ("DIRECTORY", "LOCAL"):
                return
            if tok is not None and tok.is_word("TABLE"):
                j += 1

        # Oracle multi-table INSERT: INSERT ALL/FIRST [WHEN ... THEN]
        # INTO t1 ... INTO t2 ... SELECT ...
        if multi:
            k = j
            while k < stmt_end:
                tok = self.tokens[k]
                if self._is_sym(tok, "("):
                    k = self.match[k] + 1
                    continue
                if self._is_sym(tok, ";"):
                    break
                if tok.kind == "IDENT":
                    up = tok.upper
                    if up in ("SELECT", "WITH", "TABLE"):
                        break
                    if up == "INTO":
                        nk = self._parse_insert_target(
                            k + 1, stmt_end, ctes, stmt_type)
                        if nk is not None and nk > k:
                            k = nk
                            continue
                k += 1
            return

        tok = self._tok(j, stmt_end)
        if tok is not None and tok.is_word("INTO"):
            j += 1
            # Hive: INSERT INTO TABLE t ...
            tok = self._tok(j, stmt_end)
            if tok is not None and tok.is_word("TABLE"):
                j += 1
        elif (not self._is_ident(tok)
              or (tok.kind == "IDENT" and tok.upper in _BAD_FACTOR_WORDS)):
            return
        # SQL Server allows INSERT without INTO; in that case the target is
        # already at j.

        j = self._parse_insert_target(j, stmt_end, ctes, stmt_type)
        if j is None:
            return

        # Catch SQL Server OUTPUT ... INTO target before VALUES/SELECT.
        k = j
        while k < stmt_end:
            tok = self.tokens[k]
            if self._is_sym(tok, "("):
                k = self.match[k] + 1
                continue
            if self._is_sym(tok, ";"):
                break
            if tok.kind == "IDENT":
                up = tok.upper
                if up in ("SELECT", "WITH", "TABLE", "VALUES", "DEFAULT",
                          "EXEC", "EXECUTE", "SET"):
                    break
                if up == "INTO":
                    nk = self._parse_insert_target(
                        k + 1, stmt_end, ctes, stmt_type)
                    if nk is not None and nk > k:
                        k = nk
                        continue
            k += 1

    def _parse_insert_target(self, j, end, ctes, stmt_type="INSERT"):
        tok = self._tok(j, end)
        if tok is not None and tok.is_word("ONLY"):
            j += 1
        parsed = self._parse_name(j, end)
        if parsed is None:
            return None
        j, raw, key, parts_count, has_dblink, pos = parsed

        # INSERT INTO t PARTITION (p) ...
        while j < end:
            tok = self.tokens[j]
            if tok.kind == "IDENT" and tok.upper in ("PARTITION",
                                                      "SUBPARTITION"):
                j += 1
                if self._tok(j, end) is not None and \
                        self.tokens[j].is_word("FOR"):
                    j += 1
                if j < end and self._is_sym(self.tokens[j], "("):
                    j = self.match[j] + 1
                continue
            break

        # Optional target alias (PostgreSQL accepts INSERT INTO t AS x).
        tok = self._tok(j, end)
        if tok is not None and tok.is_word("AS"):
            nxt = self._tok(j + 1, end)
            if self._is_ident(nxt):
                j += 2

        is_cte = (parts_count == 1 and not has_dblink and key in ctes)
        if not is_cte:
            self._record(raw, key, pos, stmt_type=stmt_type)

        # Column list.
        tok = self._tok(j, end)
        if self._is_sym(tok, "("):
            j = self.match[j] + 1
        return j

    # ------------------------------------------------------------------
    # UPDATE
    # ------------------------------------------------------------------
    def _parse_update(self, i, end, ctes):
        stmt_end = self._statement_end(i + 1, end)
        j = self._skip_update_modifiers(i + 1, stmt_end)
        set_pos = self._find_top_level_word(j, stmt_end, "SET")
        if set_pos is None:
            return

        pre_tables = []
        pre_factors = []
        self._parse_from_list(j, set_pos, ctes, stop_words=frozenset(),
                              tables_out=pre_tables, factors_out=pre_factors,
                              stmt_type="UPDATE")

        # Find an optional FROM clause after SET (PostgreSQL / SQL Server).
        from_pos = None
        k = set_pos + 1
        while k < stmt_end:
            tok = self.tokens[k]
            if self._is_sym(tok, "("):
                k = self.match[k] + 1
                continue
            if self._is_sym(tok, ";"):
                break
            if tok.kind == "IDENT":
                up = tok.upper
                if up in ("WHERE", "RETURNING", "ORDER", "LIMIT", "OPTION"):
                    break
                if up == "FROM":
                    from_pos = k
                    break
            k += 1

        from_tables = []
        from_factors = []
        if from_pos is not None:
            self._parse_from_list(from_pos + 1, stmt_end, ctes,
                                  tables_out=from_tables,
                                  factors_out=from_factors,
                                  stmt_type="UPDATE")

        base_pre = [f for f in pre_factors if f.is_table]
        if len(base_pre) > 1:
            # MySQL-style joined/multi-table UPDATE.
            self._record_sink(pre_tables)
            self._record_sink(from_tables)
            return

        if not base_pre:
            # No parseable target; still keep tables from a possible FROM.
            self._record_sink(from_tables)
            return

        target = base_pre[0]
        from_aliases = set(f.alias_key for f in from_factors
                           if f.alias_key is not None)
        # Targets in SQL Server UPDATE alias ... FROM table alias refer to the
        # FROM alias, not to a table named like the alias.
        is_alias_target = (target.key in from_aliases)

        if not target.is_cte and not is_alias_target:
            self._record(target.name, target.key, target.pos,
                         stmt_type="UPDATE")
        self._record_sink(from_tables)

    def _skip_update_modifiers(self, j, end):
        while j < end:
            tok = self.tokens[j]
            if tok.kind != "IDENT":
                break
            up = tok.upper
            if up in ("LOW_PRIORITY", "IGNORE", "DELAYED"):
                j += 1
                continue
            if up == "OR":
                nxt = self._tok(j + 1, end)
                if nxt is not None and nxt.kind == "IDENT" and nxt.upper in (
                        "ROLLBACK", "ABORT", "REPLACE", "FAIL", "IGNORE"):
                    j += 2
                    continue
            if up == "TOP":
                j += 1
                tok = self._tok(j, end)
                if tok is not None and self._is_sym(tok, "("):
                    j = self.match[j] + 1
                elif tok is not None and tok.kind in ("NUMBER", "IDENT"):
                    j += 1
                tok = self._tok(j, end)
                if tok is not None and tok.is_word("PERCENT"):
                    j += 1
                tok = self._tok(j, end)
                if tok is not None and tok.is_word("WITH"):
                    nxt = self._tok(j + 1, end)
                    if nxt is not None and nxt.is_word("TIES"):
                        j += 2
                continue
            break
        return j

    # ------------------------------------------------------------------
    # DELETE
    # ------------------------------------------------------------------
    def _parse_delete(self, i, end, ctes):
        stmt_end = self._statement_end(i + 1, end)
        from_pos = None
        using_pos = None
        where_pos = None

        j = i + 1
        while j < stmt_end:
            tok = self.tokens[j]
            if self._is_sym(tok, "("):
                j = self.match[j] + 1
                continue
            if self._is_sym(tok, ";"):
                break
            if tok.kind == "IDENT":
                up = tok.upper
                if up in ("WHERE", "RETURNING", "ORDER", "LIMIT"):
                    where_pos = j
                    break
                if up == "FROM" and from_pos is None:
                    from_pos = j
                    continue
                if up == "USING" and using_pos is None:
                    using_pos = j
                    continue
            j += 1

        clause_end = where_pos if where_pos is not None else stmt_end
        using_boundaries = frozenset(["USING", "WHERE", "RETURNING",
                                      "ORDER", "LIMIT"])

        if from_pos is not None:
            from_end = clause_end
            if using_pos is not None and using_pos < from_end:
                from_end = using_pos
            self._parse_from_list(from_pos + 1, from_end, ctes,
                                  stop_words=using_boundaries,
                                  stmt_type="DELETE")
            if using_pos is not None and using_pos < clause_end:
                self._parse_from_list(using_pos + 1, clause_end, ctes,
                                      stmt_type="DELETE")
            return

        if using_pos is not None:
            # Rare target-before-USING form.
            self._parse_from_list(i + 1, using_pos, ctes,
                                  stop_words=using_boundaries,
                                  stmt_type="DELETE")
            if using_pos < clause_end:
                self._parse_from_list(using_pos + 1, clause_end, ctes,
                                      stmt_type="DELETE")
            return

        # FROM-less target form: DELETE table alias WHERE ...
        self._parse_from_list(i + 1, clause_end, ctes,
                              stop_words=using_boundaries,
                              stmt_type="DELETE")

    # ------------------------------------------------------------------
    # MERGE
    # ------------------------------------------------------------------
    def _parse_merge(self, i, end, ctes):
        stmt_end = self._statement_end(i + 1, end)
        using_pos = self._find_top_level_word(i + 1, stmt_end, "USING")
        if using_pos is None:
            return

        # Locate the target start (skip optional INTO and SQL Server TOP).
        target_start = i + 1
        tok = self._tok(target_start, using_pos)
        if tok is not None and tok.is_word("TOP"):
            target_start += 1
            tok = self._tok(target_start, using_pos)
            if tok is not None and self._is_sym(tok, "("):
                target_start = self.match[target_start] + 1
            elif tok is not None and tok.kind in ("NUMBER", "IDENT"):
                target_start += 1
            tok = self._tok(target_start, using_pos)
            if tok is not None and tok.is_word("PERCENT"):
                target_start += 1
        tok = self._tok(target_start, using_pos)
        if tok is not None and tok.is_word("INTO"):
            target_start += 1
        tok = self._tok(target_start, using_pos)
        if tok is not None and tok.is_word("ONLY"):
            target_start += 1

        self._parse_from_list(target_start, using_pos, ctes,
                              stop_words=frozenset(), stmt_type="MERGE")

        on_pos = self._find_top_level_word(
            using_pos + 1, stmt_end, "ON", stop_words=frozenset(["WHEN"]))
        source_end = on_pos if on_pos is not None else stmt_end
        self._parse_from_list(using_pos + 1, source_end, ctes,
                              stop_words=frozenset(["ON", "WHEN"]),
                              stmt_type="MERGE")

    # ------------------------------------------------------------------
    # FROM clause parsing
    # ------------------------------------------------------------------
    def _join_length(self, i, end):
        """Return number of tokens in a join keyword sequence, or 0."""
        tok = self._tok(i, end)
        if tok is None or tok.kind != "IDENT":
            return 0
        up = tok.upper
        if up == "JOIN":
            return 1
        if up == "STRAIGHT_JOIN":
            return 1
        if up == "APPLY":
            return 1
        if up not in _JOIN_MODIFIERS:
            return 0

        j = i
        limit = min(end, i + 6)
        while j < limit:
            t = self.tokens[j]
            if t.kind != "IDENT":
                return 0
            w = t.upper
            if j > i and w in ("JOIN", "APPLY"):
                return j - i + 1
            if w not in _JOIN_MODIFIERS:
                return 0
            j += 1
        return 0

    def _skip_join_condition(self, start, end, extra_stops):
        j = start
        while j < end:
            tok = self.tokens[j]
            if self._is_sym(tok, "("):
                j = self.match[j] + 1
                continue
            if self._is_sym(tok, ";"):
                return j
            if self._is_sym(tok, ","):
                return j
            if tok.kind == "IDENT":
                up = tok.upper
                if up in _FROM_BOUNDARIES or up in extra_stops:
                    return j
                if self._join_length(j, end):
                    return j
            j += 1
        return j

    def _parse_from_list(self, pos, end, ctes, stop_words=None,
                         tables_out=None, factors_out=None, stmt_type="SELECT"):
        if stop_words is None:
            stop_words = frozenset()
        i = pos
        expect_factor = True
        while i < end:
            tok = self.tokens[i]

            if self._is_sym(tok, ";"):
                break

            if tok.kind == "IDENT" and tok.upper in _FROM_BOUNDARIES:
                break
            if tok.kind == "IDENT" and tok.upper in stop_words:
                break

            # Parentheses outside a factor position belong to a join
            # condition or other expression; skip them as a unit so commas
            # inside function arguments cannot be mistaken for table lists.
            if not expect_factor and self._is_sym(tok, "("):
                i = self.match[i] + 1
                continue

            if expect_factor:
                if self._is_sym(tok, ","):
                    i += 1
                    continue
                # In non-strict mode an unmatched '(' is mapped to itself;
                # skip it without losing the current table-factor position.
                if (self._is_sym(tok, "(") and
                        self.match.get(i) == i):
                    i += 1
                    continue
                jlen = self._join_length(i, end)
                if jlen:
                    i += jlen
                    continue
                new_i, _info = self._parse_table_factor(
                    i, end, ctes, stop_words, tables_out, factors_out,
                    stmt_type=stmt_type)
                if new_i > i:
                    i = new_i
                    expect_factor = False
                    continue
                # Unrecognized token in factor position: skip it.
                i += 1
                expect_factor = False
                continue

            # After a complete table factor.
            if self._is_sym(tok, ","):
                i += 1
                expect_factor = True
                continue

            jlen = self._join_length(i, end)
            if jlen:
                i += jlen
                expect_factor = True
                continue

            if tok.kind == "IDENT":
                up = tok.upper
                if up == "ON":
                    i = self._skip_join_condition(i + 1, end, stop_words)
                    continue
                if up == "USING":
                    nxt = self._tok(i + 1, end)
                    if self._is_sym(nxt, "("):
                        i = self.match[i + 1] + 1
                        continue
                if up == "LATERAL":
                    nxt = self._tok(i + 1, end)
                    if nxt is not None and nxt.is_word("VIEW"):
                        i, _alias = self._consume_lateral_view(
                            i, end, factors_out)
                        continue
            i += 1

    def _parse_name(self, i, end):
        """Parse a dotted identifier and optional Oracle @dblink.

        Returns (next_i, raw, key, parts_count, has_dblink, start_pos) or None.
        """
        tok = self._tok(i, end)
        if not self._is_ident(tok):
            return None
        start_pos = tok.start
        parts = [tok]
        j = i + 1
        while j + 1 < end:
            dot = self.tokens[j]
            nxt = self.tokens[j + 1]
            if self._is_sym(dot, ".") and self._is_ident(nxt):
                parts.append(nxt)
                j += 2
                continue
            break

        dblink_parts = []
        if j + 1 < end and self._is_sym(self.tokens[j], "@") and \
                self._is_ident(self.tokens[j + 1]):
            j += 1
            dblink_parts.append(self.tokens[j])
            j += 1
            while j + 1 < end:
                dot = self.tokens[j]
                nxt = self.tokens[j + 1]
                if self._is_sym(dot, ".") and self._is_ident(nxt):
                    dblink_parts.append(nxt)
                    j += 2
                    continue
                break

        raw = ".".join(t.value for t in parts)
        key = ".".join(self._part_key(t) for t in parts)
        if dblink_parts:
            raw += "@" + ".".join(t.value for t in dblink_parts)
            key += "@" + ".".join(self._part_key(t) for t in dblink_parts)
        return (j, raw, key, len(parts), bool(dblink_parts), start_pos)

    def _parse_table_factor(self, i, end, ctes, stop_words,
                            tables_out, factors_out, stmt_type="SELECT"):
        j = i
        tok = self._tok(j, end)
        if tok is None:
            return i, None

        # Prefixes: LATERAL, ONLY, and Hive LATERAL VIEW.
        while j < end and self.tokens[j].kind == "IDENT":
            up = self.tokens[j].upper
            if up == "LATERAL":
                nxt = self._tok(j + 1, end)
                if nxt is not None and nxt.is_word("VIEW"):
                    j, alias_key = self._consume_lateral_view(
                        j, end, factors_out)
                    info = _Factor(name=None, key=None, pos=tok.start,
                                   is_table=False, alias_key=alias_key)
                    self._emit_factor(info, factors_out, None)
                    return j, info
                j += 1
                continue
            if up == "ONLY":
                j += 1
                continue
            break

        tok = self._tok(j, end)
        if tok is None:
            return j, None

        # Parenthesized table factor: derived table, VALUES table, or a
        # parenthesized join/list of tables.
        if self._is_sym(tok, "("):
            close = self.match[j]
            if close > end:
                return j, None
            if not self._starts_query(j + 1, close):
                self._parse_from_list(j + 1, close, ctes, None,
                                      tables_out, factors_out,
                                      stmt_type=stmt_type)
            after, alias_key, _trail = self._consume_alias(close + 1, end)
            info = _Factor(name=None, key=None, pos=tok.start,
                           is_table=False, alias_key=alias_key)
            self._emit_factor(info, factors_out, None)
            return after, info

        # PostgreSQL / SQL standard: ROWS FROM (func1(...), func2(...)) AS t
        if tok.kind == "IDENT" and tok.upper == "ROWS":
            nxt = self._tok(j + 1, end)
            if nxt is not None and nxt.is_word("FROM"):
                j += 2
                if j < end and self._is_sym(self.tokens[j], "("):
                    j = self.match[j] + 1
                j = self._consume_function_trailing(j, end)
                j, alias_key, _trail = self._consume_alias(j, end)
                info = _Factor(name=None, key=None, pos=tok.start,
                               is_table=False, alias_key=alias_key)
                self._emit_factor(info, factors_out, None)
                return j, info

        # VALUES (...) table constructor
        if tok.kind == "IDENT" and tok.upper == "VALUES":
            j += 1
            while j < end and self._is_sym(self.tokens[j], "("):
                j = self.match[j] + 1
                # Spark's bare VALUES can have multiple row groups.
                if j < end and self._is_sym(self.tokens[j], ","):
                    nxt = self._tok(j + 1, end)
                    if self._is_sym(nxt, "("):
                        j += 1
                        continue
                break
            j, alias_key, _trail = self._consume_alias(j, end)
            info = _Factor(name=None, key=None, pos=tok.start,
                           is_table=False, alias_key=alias_key)
            self._emit_factor(info, factors_out, None)
            return j, info

        # Direct table name or table-valued function.
        tok = self._tok(j, end)
        if tok.kind == "IDENT" and tok.upper in _BAD_FACTOR_WORDS:
            return i, None

        parsed = self._parse_name(j, end)
        if parsed is None:
            return i, None
        after_name, raw, key, parts_count, has_dblink, pos = parsed

        # A name immediately followed by '(' in FROM position is a table
        # function / TVF, not a base table (e.g. TABLE(...), JSON_TABLE(...),
        # UNNEST(...), GENERATE_SERIES(...), schema.fn(...)).
        if after_name < end and self._is_sym(self.tokens[after_name], "("):
            j = self.match[after_name] + 1
            j = self._consume_function_trailing(j, end)
            j, alias_key, _trail = self._consume_alias(j, end)
            info = _Factor(name=None, key=None, pos=pos, is_table=False,
                           alias_key=alias_key)
            self._emit_factor(info, factors_out, None)
            return j, info

        if raw.startswith("@"):  # SQL Server table variable, defensive
            j = self._consume_postfix(after_name, end)
            j, alias_key, _trail = self._consume_alias(j, end)
            info = _Factor(name=None, key=None, pos=pos, is_table=False,
                           alias_key=alias_key)
            self._emit_factor(info, factors_out, None)
            return j, info

        j = self._consume_postfix(after_name, end)
        j, alias_key, _trail = self._consume_alias(j, end)

        is_cte = (parts_count == 1 and not has_dblink and key in ctes)
        info = _Factor(name=raw, key=key, pos=pos, is_table=True,
                       is_cte=is_cte, alias_key=alias_key)
        if not is_cte:
            self._record(raw, key, pos, tables_out, stmt_type=stmt_type)
        self._emit_factor(info, factors_out, None)
        return j, info

    def _consume_lateral_view(self, j, end, factors_out=None):
        """Consume Hive's LATERAL VIEW [OUTER] func(...) t AS c1, c2."""
        j += 2  # LATERAL VIEW
        tok = self._tok(j, end)
        if tok is not None and tok.is_word("OUTER"):
            j += 1
        parsed = self._parse_name(j, end)
        if parsed is not None:
            j = parsed[0]
        if j < end and self._is_sym(self.tokens[j], "("):
            j = self.match[j] + 1

        alias_key = None
        had_as = False
        tok = self._tok(j, end)
        if tok is not None and tok.is_word("AS"):
            had_as = True
            j += 1
        elif self._is_ident(tok) and not (
                tok.kind == "IDENT" and tok.upper in _ALIAS_STOPPERS):
            alias_key = self._ident_key(tok)
            j += 1
            tok = self._tok(j, end)
            if tok is not None and tok.is_word("AS"):
                had_as = True
                j += 1

        if had_as:
            # Column aliases are a comma-separated identifier list without
            # parentheses.  Consume it here so those commas are not mistaken
            # for FROM-list separators.
            while j < end:
                tok = self.tokens[j]
                if not self._is_ident(tok):
                    break
                if tok.kind == "IDENT" and tok.upper in _ALIAS_STOPPERS:
                    break
                j += 1
                if j + 1 < end and self._is_sym(self.tokens[j], ",") and \
                        self._is_ident(self.tokens[j + 1]):
                    nxt = self.tokens[j + 1]
                    if nxt.kind == "IDENT" and nxt.upper in _ALIAS_STOPPERS:
                        break
                    j += 1
                    continue
                break
        return j, alias_key

    def _emit_factor(self, info, factors_out, _unused):
        if factors_out is not None:
            factors_out.append(info)

    def _consume_function_trailing(self, j, end):
        # PostgreSQL: func(...) WITH ORDINALITY
        tok = self._tok(j, end)
        if tok is not None and tok.is_word("WITH"):
            nxt = self._tok(j + 1, end)
            if nxt is not None and nxt.is_word("ORDINALITY"):
                j += 2
        return self._consume_postfix(j, end)

    def _consume_postfix(self, j, end):
        while j < end:
            tok = self.tokens[j]
            if tok.kind == "IDENT":
                up = tok.upper
                if up in ("PARTITION", "SUBPARTITION"):
                    j += 1
                    nxt = self._tok(j, end)
                    if nxt is not None and nxt.is_word("FOR"):
                        j += 1
                    if j < end and self._is_sym(self.tokens[j], "("):
                        j = self.match[j] + 1
                    continue

                if up in ("SAMPLE", "TABLESAMPLE"):
                    j += 1
                    nxt = self._tok(j, end)
                    if nxt is not None and nxt.kind == "IDENT" and \
                            nxt.upper in ("BLOCK", "SYSTEM", "BERNOULLI",
                                          "ROW"):
                        j += 1
                    if j < end and self._is_sym(self.tokens[j], "("):
                        j = self.match[j] + 1
                    for extra in ("SEED", "REPEATABLE"):
                        nxt = self._tok(j, end)
                        if nxt is not None and nxt.is_word(extra):
                            j += 1
                            if j < end and self._is_sym(self.tokens[j], "("):
                                j = self.match[j] + 1
                    continue

                if up == "VERSIONS":
                    nxt = self._tok(j + 1, end)
                    if nxt is not None and nxt.is_word("BETWEEN"):
                        j = self._consume_flashback_versions(j, end)
                        continue

                if up == "AS":
                    nxt = self._tok(j + 1, end)
                    if nxt is not None and nxt.is_word("OF"):
                        j = self._consume_as_of(j, end)
                        continue

                if up == "FOR":
                    t1 = self._tok(j + 1, end)
                    if t1 is not None and t1.is_word("SYSTEM_TIME"):
                        j = self._consume_for_system_time(j, end)
                        continue

                if up == "WITH":
                    nxt = self._tok(j + 1, end)
                    if self._is_sym(nxt, "("):
                        j = self.match[j + 1] + 1
                        continue
                    if nxt is not None and nxt.is_word("ORDINALITY"):
                        j += 2
                        continue

                if up in ("USE", "FORCE", "IGNORE"):
                    t1 = self._tok(j + 1, end)
                    t2 = self._tok(j + 2, end)
                    if (t1 is not None and t1.kind == "IDENT"
                            and t1.upper in ("INDEX", "KEY")
                            and self._is_sym(t2, "(")):
                        j = self.match[j + 2] + 1
                        continue

                if up == "PIVOT":
                    j += 1
                    nxt = self._tok(j, end)
                    if nxt is not None and nxt.is_word("XML"):
                        j += 1
                    if j < end and self._is_sym(self.tokens[j], "("):
                        j = self.match[j] + 1
                    continue

                if up == "UNPIVOT":
                    j += 1
                    for word in ("INCLUDE", "EXCLUDE"):
                        nxt = self._tok(j, end)
                        if nxt is not None and nxt.is_word(word):
                            j += 1
                            nxt = self._tok(j, end)
                            if nxt is not None and nxt.is_word("NULLS"):
                                j += 1
                            break
                    if j < end and self._is_sym(self.tokens[j], "("):
                        j = self.match[j] + 1
                    continue

                if up == "MATCH_RECOGNIZE":
                    j += 1
                    if j < end and self._is_sym(self.tokens[j], "("):
                        j = self.match[j] + 1
                    continue

                # Snowflake time travel: AT (TIMESTAMP => ...), BEFORE (...)
                if up in ("AT", "BEFORE", "CHANGES"):
                    nxt = self._tok(j + 1, end)
                    if self._is_sym(nxt, "("):
                        j = self.match[j + 1] + 1
                        continue

            break
        return j

    def _consume_flashback_versions(self, j, end):
        # VERSIONS BETWEEN [SCN|TIMESTAMP] expr AND [SCN|TIMESTAMP] expr
        j += 2  # VERSIONS BETWEEN
        j = self._consume_simple_expr(j, end)
        tok = self._tok(j, end)
        if tok is not None and tok.is_word("AND"):
            j += 1
            j = self._consume_simple_expr(j, end)
        return j

    def _consume_as_of(self, j, end):
        # j points at AS (or SYSTEM_TIME in FOR SYSTEM_TIME AS OF)
        tok = self._tok(j, end)
        if tok is not None and tok.is_word("SYSTEM_TIME"):
            j += 1
            tok = self._tok(j, end)
            if tok is not None and tok.is_word("AS"):
                j += 1
        else:
            j += 1  # AS
        tok = self._tok(j, end)
        if tok is not None and tok.is_word("OF"):
            j += 1
        # Oracle 12c temporal validity: AS OF PERIOD FOR valid_time <expr>
        tok = self._tok(j, end)
        if tok is not None and tok.is_word("PERIOD"):
            j += 1
            tok = self._tok(j, end)
            if tok is not None and tok.is_word("FOR"):
                j += 1
            if self._is_ident(self._tok(j, end)):
                j += 1
        j = self._consume_simple_expr(j, end)
        return j

    def _consume_for_system_time(self, j, end):
        # SQL Server: FOR SYSTEM_TIME {AS OF expr | ALL | FROM expr TO expr |
        # BETWEEN expr AND expr | CONTAINED IN (expr, expr)}
        j += 2  # FOR SYSTEM_TIME
        tok = self._tok(j, end)
        if tok is None:
            return j
        if tok.is_word("AS"):
            nxt = self._tok(j + 1, end)
            if nxt is not None and nxt.is_word("OF"):
                return self._consume_simple_expr(j + 2, end)
            return j
        if tok.is_word("ALL"):
            return j + 1
        if tok.is_word("FROM"):
            j = self._consume_simple_expr(j + 1, end)
            tok = self._tok(j, end)
            if tok is not None and tok.is_word("TO"):
                j = self._consume_simple_expr(j + 1, end)
            return j
        if tok.is_word("BETWEEN"):
            j = self._consume_simple_expr(j + 1, end)
            tok = self._tok(j, end)
            if tok is not None and tok.is_word("AND"):
                j = self._consume_simple_expr(j + 1, end)
            return j
        if tok.is_word("CONTAINED"):
            nxt = self._tok(j + 1, end)
            if nxt is not None and nxt.is_word("IN"):
                j += 2
                nxt = self._tok(j, end)
                if self._is_sym(nxt, "("):
                    j = self.match[j] + 1
            return j
        return j

    def _consume_simple_expr(self, j, end):
        tok = self._tok(j, end)
        if tok is None:
            return j
        if tok.kind == "IDENT" and tok.upper in ("SCN", "TIMESTAMP"):
            j += 1
            tok = self._tok(j, end)
            if tok is None:
                return j
        if self._is_sym(tok, "("):
            return self.match[j] + 1
        if self._is_sym(tok, ":") or self._is_sym(tok, "?"):
            return min(j + 2, end)
        j += 1
        if j < end and self._is_sym(self.tokens[j], "("):
            j = self.match[j] + 1
        return j

    def _consume_alias(self, j, end):
        """Consume an optional table alias and column-alias list.

        Returns (next_index, alias_key, did_consume_alias).
        """
        alias_key = None
        consumed = False
        tok = self._tok(j, end)

        if tok is not None and tok.is_word("AS"):
            nxt = self._tok(j + 1, end)
            if self._is_ident(nxt):
                alias_key = self._ident_key(nxt)
                consumed = True
                j += 2
                if j < end and self._is_sym(self.tokens[j], "("):
                    j = self.match[j] + 1

        if not consumed and self._is_ident(tok):
            if tok.kind == "QIDENT" or tok.upper not in _ALIAS_STOPPERS:
                alias_key = self._ident_key(tok)
                consumed = True
                j += 1
                if j < end and self._is_sym(self.tokens[j], "("):
                    j = self.match[j] + 1

        # SQL Server table hints after alias: WITH (NOLOCK, ...)
        while j < end:
            tok = self.tokens[j]
            if tok.kind == "IDENT" and tok.upper == "WITH":
                nxt = self._tok(j + 1, end)
                if self._is_sym(nxt, "("):
                    j = self.match[j + 1] + 1
                    continue
            break
        return j, alias_key, consumed


def extract_tables(sql, with_statement=True, strict=True):
    """Return unique database table references in ``sql``.

    By default the result is a list of ``(statement_type, table_name)``
    tuples such as ``("SELECT", "hr.employees")`` or
    ``("TRUNCATE", "staging.tmp")``.  Statement types are ``SELECT``,
    ``INSERT``, ``REPLACE``, ``UPDATE``, ``DELETE``, ``MERGE`` and
    ``TRUNCATE``.

    DML targets are tagged with their DML keyword.  Tables used by nested
    queries are tagged ``SELECT`` (for example, the source table in
    ``INSERT INTO target SELECT * FROM source`` is tagged ``SELECT``).

    Set ``with_statement=False`` (or call :func:`extract_table_names`) to get
    the previous list-of-strings result.

    With ``strict=True`` (the default), unbalanced parentheses raise
    :class:`SQLParseError`.  With ``strict=False``, unmatched parentheses are
    ignored/repaired best-effort so parsing can continue.

    ``sql`` may contain one statement or a semicolon-separated script.
    Table names are returned as they appear in the SQL (including schema,
    database/catalog, dblink, and identifier quoting) in textual order of
    their first occurrence.  CTE names, aliases, derived tables and
    table-valued functions are excluded.
    """
    if not isinstance(sql, (str, _text_type)):
        raise TypeError("sql must be a string")
    return _Extractor(sql, strict=strict).run(with_statement=with_statement)


def extract_table_names(sql, strict=True):
    """Return unique table names without statement types (old behavior)."""
    return extract_tables(sql, with_statement=False, strict=strict)


__all__ = ["extract_tables", "extract_table_names", "SQLParseError"]
