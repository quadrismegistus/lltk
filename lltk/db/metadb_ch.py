"""
MetaDBCH — ClickHouse-backed replacement for MetaDB.

Same public API as the old DuckDB-backed MetaDB class, but all storage and
queries go through ClickHouse. No DuckDB files touched anywhere.

Methods are migrated in phases (see below). Unported methods raise
NotImplementedError with a hint to the phase they'll land in.

Phase A (done):  query, get, corpora, corpus_info, drop, drop_matches,
                 rebuild, ingest, build_freqs_db, read_freqs, detect_langs
Phase B (next):  match, find_matches, get_group, match_stats, wordcounts,
                 enrich_genres, detect_translations, build_word_index_sql,
                 ngram, has_word_index
Phase C (later): info, validate, validate_genres, virtual texts/corpus,
                 backup
"""

import os
import json
import re
import time
import pandas as pd
from logmap import logmap

from lltk.db.adapter import get_adapter, ch_quote
from lltk.db.schema import create_all_tables


# Default ClickHouse URL for local-development. Production deployments
# should set LLTK_CLICKHOUSE_URL explicitly so credentials aren't sourced
# from this hardcoded value. See README / CLAUDE.md for setup.
_DEV_FALLBACK_CH_URL = 'clickhouse://lltk:lltk@localhost:8123/lltk'


def resolve_ch_url(url=None, readonly=False):
    """Resolve the ClickHouse connection URL.

    Precedence: explicit `url` > env var > localhost dev fallback. When
    readonly=True, prefer LLTK_CLICKHOUSE_URL_READONLY — point that at a
    SELECT-only ClickHouse user so the public explorer cannot mutate data; it
    falls back to the read-write URL when unset. In production set
    LLTK_CLICKHOUSE_URL so real credentials are never sourced from code.
    """
    if url:
        return url
    if readonly:
        ro = os.environ.get('LLTK_CLICKHOUSE_URL_READONLY')
        if ro:
            return ro
    return os.environ.get('LLTK_CLICKHOUSE_URL') or _DEV_FALLBACK_CH_URL

# _id format: '_{corpus}/{text_id}'. corpus = manifest-controlled lowercase
# alphanumeric+underscore. text_id can be very broad — markmark/txtlab IDs
# contain apostrophes, commas, spaces, even combining diacritics. We
# validate only that:
#   - it starts with `_{corpus}/`
#   - it contains no control chars / NULs (those would let an attacker
#     break out of contexts other than SQL string literals)
# Single-quote escaping is applied separately at the SQL-build site.
_VALID_ID_PREFIX_RE = re.compile(r'^_[a-z0-9_]+/.+$')
_VALID_CORPUS_RE = re.compile(r'^[a-z0-9_]+$')
_FORBIDDEN_ID_CHARS_RE = re.compile(r'[\x00-\x1f\x7f]')  # control chars + DEL


def _validate_id(_id):
    """Reject _ids that don't match the canonical `_{corpus}/{text_id}` form
    or that contain control characters.

    Defense-in-depth against SQL injection via untrusted _id values. The
    actual SQL escape (`'` → `''`) happens at the call site via _sql_str().
    Public API methods call this at their entry points.
    """
    if not isinstance(_id, str):
        raise TypeError(f'_id must be a string, got {type(_id).__name__}')
    if not _VALID_ID_PREFIX_RE.match(_id):
        raise ValueError(
            f'Invalid _id {_id!r}: expected `_{{corpus}}/{{text_id}}`'
        )
    if _FORBIDDEN_ID_CHARS_RE.search(_id):
        raise ValueError(
            f'Invalid _id {_id!r}: contains control characters'
        )
    return _id


def _validate_corpus(corpus):
    """Reject corpus names that don't match manifest convention.

    Corpus names ARE used in SQL with bare interpolation (no single-quote
    escape) in some places, so this regex must stay strict.
    """
    if not isinstance(corpus, str):
        raise TypeError(f'corpus must be a string, got {type(corpus).__name__}')
    if not _VALID_CORPUS_RE.match(corpus):
        raise ValueError(
            f'Invalid corpus {corpus!r}: expected lowercase alphanumeric + underscore'
        )
    return corpus


def _sql_str(s):
    """Escape a string for safe inclusion in a single-quoted SQL literal.

    Doubles `'` per SQL standard. Use after _validate_id has rejected
    control characters. Returns the escaped value WITHOUT surrounding quotes
    (caller wraps in '...').
    """
    return ch_quote(s)


# Mapping of legacy DuckDB-style table references → ClickHouse equivalents.
# Applied by the legacy conn shim for web-app backwards compatibility.
_LEGACY_TABLE_REWRITES = [
    ('match_db.matches',         'lltk.matches'),
    ('match_db.match_groups',    'lltk.match_groups'),
    ('wc_db.wordcounts',         'lltk.wordcounts'),
    ('wi_db.word_year_corpus',   'lltk.word_year_corpus'),
    ('wi_db.year_corpus_totals', 'lltk.year_corpus_totals'),
    ('freqs_db.text_freqs',      'lltk.text_freqs'),
]


def _rewrite_legacy_sql(sql):
    """Rewrite DuckDB-specific syntax in a SQL string for ClickHouse.

    - Table name qualifiers (match_db.* → lltk.*, etc.)
    - `FROM texts` (bare) → `FROM lltk.texts`
    - `json_extract_string(col, '$.x')` → `JSONExtractString(col, 'x')`
    - `to_timestamp(x)` → `toDateTime(x)`
    """
    import re
    for old, new in _LEGACY_TABLE_REWRITES:
        sql = sql.replace(old, new)

    # Bare `texts` / `corpus_info` references → lltk.*.
    # Only match when the identifier stands alone (whitespace/paren/start-of-line on either side),
    # and is NOT already prefixed with a database name.
    sql = re.sub(r'(?<![.\w])(texts|corpus_info)(?![.\w])',
                 lambda m: f'lltk.{m.group(1)}', sql)

    # Re-undo any double-prefixing that may have occurred
    sql = sql.replace('lltk.lltk.', 'lltk.')

    # json_extract_string → JSONExtractString, stripping '$.' if present
    def _json_extract(m):
        col = m.group(1).strip()
        path = m.group(2).strip().strip("'\"")
        if path.startswith('$.'):
            path = path[2:]
        return f"JSONExtractString({col}, '{path}')"
    sql = re.sub(
        r"json_extract_string\s*\(\s*([^,]+)\s*,\s*('\$\.[^']+'|\"\$\.[^\"]+\")\s*\)",
        _json_extract, sql,
    )

    # to_timestamp(x) → toDateTime(x)
    sql = re.sub(r'\bto_timestamp\s*\(', 'toDateTime(', sql)

    # random() → rand() — DuckDB has random(), ClickHouse needs rand()/rand64()
    sql = re.sub(r'\brandom\s*\(\s*\)', 'rand()', sql)

    return sql


class _LegacyResult:
    """Mimic DuckDB's result-object surface over ClickHouse query results."""

    def __init__(self, adapter, sql, params=None):
        self._adapter = adapter
        self._sql = sql
        self._params = params

    def _run(self):
        # A dict of params => clickhouse-connect server-side bound parameters
        # ({name:Type} placeholders). Safe for untrusted values (the web app).
        if isinstance(self._params, dict):
            return self._adapter.client.query(
                self._sql, parameters=self._params).result_rows
        if self._params:
            # DuckDB-style positional '?' params aren't natively supported by
            # clickhouse-connect. Inline them (backslash-safe via ch_quote).
            sql = self._sql
            for p in self._params:
                if isinstance(p, str):
                    p = "'" + ch_quote(p) + "'"
                elif p is None:
                    p = 'NULL'
                else:
                    p = str(p)
                sql = sql.replace('?', p, 1)
        else:
            sql = self._sql
        return self._adapter.client.query(sql).result_rows

    def fetchone(self):
        rows = self._run()
        return rows[0] if rows else None

    def fetchall(self):
        return self._run()

    def fetchdf(self):
        if isinstance(self._params, dict):
            return self._adapter.client.query_df(
                self._sql, parameters=self._params)
        sql = self._sql
        if self._params:
            for p in self._params:
                if isinstance(p, str):
                    p = "'" + ch_quote(p) + "'"
                elif p is None:
                    p = 'NULL'
                else:
                    p = str(p)
                sql = sql.replace('?', p, 1)
        return self._adapter.client.query_df(sql)


class _LegacyConnShim:
    """DuckDB-style conn shim over a ClickHouse adapter.

    Use for backward-compat with code that does:
        db.conn.execute(sql, params).fetchone()/fetchall()/fetchdf()

    New code should call `db.adapter.query(...)` / `db.query_df(...)` directly.
    """

    def __init__(self, adapter):
        self._adapter = adapter

    def execute(self, sql, params=None):
        return _LegacyResult(self._adapter, _rewrite_legacy_sql(sql), params)


class MetaDBCH:
    def __init__(self, url=None, readonly=False):
        # explicit arg > LLTK_CLICKHOUSE_URL env > localhost dev fallback.
        # readonly=True prefers LLTK_CLICKHOUSE_URL_READONLY (see resolve_ch_url).
        self.url = resolve_ch_url(url, readonly=readonly)
        self._adapter = None

    @property
    def adapter(self):
        if self._adapter is None:
            self._adapter = get_adapter(self.url)
        return self._adapter

    @property
    def client(self):
        return self.adapter.client

    # ── Reads ──

    def query(self, sql):
        """Run an arbitrary SELECT. Returns a DataFrame."""
        return self.adapter.query_df(sql)

    def get(self, *args):
        """Single-row lookup. Returns dict (core fields + unpacked meta JSON) or None.

            .get('_estc/T012345')
            .get('estc', 'T012345')
        """
        if len(args) == 1:
            _id = args[0]
        elif len(args) == 2:
            _validate_corpus(args[0])
            _id = f'_{args[0]}/{args[1]}'
        else:
            raise ValueError('get() takes 1 or 2 arguments')
        _validate_id(_id)
        _id_esc = _sql_str(_id)

        rows = self.adapter.query(
            f"SELECT * FROM lltk.texts WHERE _id = '{_id_esc}' LIMIT 1"
        )
        if not rows:
            return None

        # Column names from system.columns
        cols = [r[0] for r in self.adapter.query(
            "SELECT name FROM system.columns "
            "WHERE database='lltk' AND table='texts' ORDER BY position"
        )]
        row = dict(zip(cols, rows[0]))
        meta_json = row.pop('meta', None)
        if meta_json:
            try:
                row.update(json.loads(meta_json))
            except (json.JSONDecodeError, TypeError):
                pass
        return {k: v for k, v in row.items() if v not in (None, '', 0)} or None

    def corpora(self):
        """List ingested corpora with row counts."""
        return self.query(
            "SELECT corpus, COUNT(*) AS n FROM lltk.texts "
            "GROUP BY corpus ORDER BY corpus"
        )

    def corpus_info(self):
        """Ingest timestamps and row counts per corpus."""
        try:
            return self.query("""
                SELECT corpus, n_texts,
                       toDateTime(ingested_at) AS ingested_at
                FROM lltk.corpus_info
                ORDER BY corpus
            """)
        except Exception:
            return pd.DataFrame()

    # ── Writes ──

    def ensure_schema(self):
        """Create database + all tables if missing. Idempotent."""
        self.adapter.execute("CREATE DATABASE IF NOT EXISTS lltk")
        create_all_tables(self.adapter, database='lltk')

    def ingest(self, corpus_id, force=True):
        """Ingest one corpus's metadata into lltk.texts. Returns row count."""
        from lltk.db.rebuild import ingest_corpus_to_clickhouse
        return ingest_corpus_to_clickhouse(corpus_id, self.adapter, force=force)

    @logmap.fn
    def rebuild(self, corpus_ids=None, progress=True):
        """Full rebuild from corpus metadata CSVs into ClickHouse."""
        from lltk.db.rebuild import rebuild_clickhouse
        return rebuild_clickhouse(
            self.adapter, corpora=corpus_ids, force=(corpus_ids is None),
        )

    def drop(self, corpus_id=None):
        """Drop data for one corpus, or all data if corpus_id is None.

        TRUNCATE for full drops (fast); ALTER TABLE DELETE for per-corpus.
        """
        if corpus_id:
            _validate_corpus(corpus_id)
            self.adapter.execute(
                f"ALTER TABLE lltk.texts DELETE WHERE corpus = '{corpus_id}' "
                f"SETTINGS mutations_sync=1"
            )
            self.adapter.execute(
                f"ALTER TABLE lltk.corpus_info DELETE WHERE corpus = '{corpus_id}' "
                f"SETTINGS mutations_sync=1"
            )
            self.adapter.execute(
                f"ALTER TABLE lltk.text_freqs DELETE WHERE corpus = '{corpus_id}' "
                f"SETTINGS mutations_sync=1"
            )
            self.adapter.execute(
                f"ALTER TABLE lltk.matches DELETE "
                f"WHERE _id_a LIKE '_{corpus_id}/%' OR _id_b LIKE '_{corpus_id}/%' "
                f"SETTINGS mutations_sync=1"
            )
        else:
            for t in ('texts', 'corpus_info', 'text_freqs',
                      'matches', 'match_groups', 'wordcounts',
                      'word_year_corpus', 'year_corpus_totals'):
                try:
                    self.adapter.execute(f"TRUNCATE TABLE lltk.{t}")
                except Exception:
                    pass

    def drop_matches(self):
        """Clear all matches; keep texts intact."""
        for t in ('matches', 'match_groups'):
            try:
                self.adapter.execute(f"TRUNCATE TABLE lltk.{t}")
            except Exception:
                pass

    # ── Freqs (delegates to clickhouse_ingest) ──

    def build_freqs_db(self, corpora=None, num_proc=None, batch_size=2000,
                       truncate_first=False):
        from lltk.db.ingest import ingest_freqs_from_jsons
        return ingest_freqs_from_jsons(
            self.adapter, corpora=corpora, batch_size=batch_size,
            num_proc=num_proc, truncate_first=truncate_first,
        )

    def dedup_frame(self, df, by='rank', id_col='_id'):
        """Reduce a DataFrame to one row per match group using lltk.match_groups.

        Singletons (rows whose _id has no match group) always pass through —
        most texts in most corpora are singletons, so this is the common case.

            by='rank'   — keep rank=0 representatives (corpus-priority source).
            by='oldest' — within the rows present in df, keep the earliest-year
                          member per group; ties broken by _id ascending.

        Returns a new DataFrame with the same columns, fewer rows. The input
        is not mutated. Requires `lltk db-match` to have populated
        lltk.match_groups — if empty, df is returned unchanged (everything
        treated as a singleton).

        Generic over any _id-keyed frame: scores, norms, stats, embeddings.
        Book-specific aggregation (averaging within groups) should happen in
        the caller — this only resolves which _ids to keep.
        """
        if by not in ('rank', 'oldest'):
            raise ValueError(f"by must be 'rank' or 'oldest', got {by!r}")
        if id_col not in df.columns:
            raise KeyError(f"id_col {id_col!r} not in df.columns")
        if len(df) == 0:
            return df.copy()

        df_ids = set(df[id_col].dropna().astype(str))
        if not df_ids:
            return df.copy()

        if by == 'rank':
            # Pull all non-representatives, intersect locally. match_groups is
            # ~1M non-rep rows even at corpus scale — cheap enough to pull whole.
            rows = self.adapter.query(
                "SELECT _id FROM lltk.match_groups FINAL WHERE rank > 0"
            )
            drop = {r[0] for r in rows} & df_ids
        else:  # oldest
            # Pull (group_id, _id, year) and resolve argmin-in-batch per group.
            grp = self.adapter.query_df("""
                SELECT mg._id AS _id, mg.group_id AS group_id, t.year AS year
                FROM (SELECT _id, group_id FROM lltk.match_groups FINAL) AS mg
                INNER JOIN (SELECT _id, year FROM lltk.texts FINAL) AS t
                    ON t._id = mg._id
            """)
            grp = grp[grp['_id'].isin(df_ids)]
            if len(grp) == 0:
                return df.copy()
            grp = grp.sort_values(['year', '_id'], na_position='last')
            keepers = set(grp.groupby('group_id')['_id'].first())
            grouped_ids = set(grp['_id'])
            drop = grouped_ids - keepers

        if not drop:
            return df.copy()
        return df[~df[id_col].astype(str).isin(drop)].copy()

    def _build_where_ch(self, *, where=None, genre=None, year_min=None,
                        year_max=None, corpora=None, sources=None):
        """Build a CH WHERE clause from keyword filters.

        No column alias — the caller queries `lltk.texts FINAL` directly.
        Values go through SQL escaping; numeric values cast to int.
        `sources` dict semantics: OR across corpus_ids, AND within each,
        with `_min`/`_max` suffixes becoming range predicates.
        """
        clauses = []
        if where:
            clauses.append(f'({where})')
        if genre:
            clauses.append(f"genre = '{_sql_str(str(genre))}'")
        if year_min is not None:
            clauses.append(f'year >= {int(year_min)}')
        if year_max is not None:
            clauses.append(f'year <= {int(year_max)}')
        if corpora:
            for c in corpora:
                _validate_corpus(c)
            lst = ', '.join(f"'{c}'" for c in corpora)
            clauses.append(f'corpus IN ({lst})')
        if sources:
            _RANGE = {'_min': '>=', '_max': '<='}
            source_clauses = []
            for corpus_id, filters in sources.items():
                _validate_corpus(corpus_id)
                parts = [f"corpus = '{corpus_id}'"]
                for k, v in filters.items():
                    handled = False
                    for suffix, op in _RANGE.items():
                        if k.endswith(suffix):
                            col = k[:-len(suffix)]
                            parts.append(f"{col} {op} {int(v)}")
                            handled = True
                            break
                    if not handled:
                        parts.append(f"{k} = '{_sql_str(str(v))}'")
                source_clauses.append('(' + ' AND '.join(parts) + ')')
            clauses.append('(' + ' OR '.join(source_clauses) + ')')
        return ' AND '.join(clauses) if clauses else '1=1'

    def texts_df(self, where=None, *, genre=None, year_min=None, year_max=None,
                 corpora=None, sources=None, dedup=True, dedup_by='rank'):
        """Return a DataFrame of `lltk.texts` rows matching filters.

        `sources` is a dict {corpus_id: {filter_key: value}}; a row is
        included if it matches any corpus's filter block (OR), with all
        within-block conditions required (AND). Keys ending in `_min` /
        `_max` become range predicates.

        If `dedup` is True, the result is reduced via `dedup_frame` — one
        row per match group, picked by rank or oldest-year.
        """
        where_sql = self._build_where_ch(
            where=where, genre=genre, year_min=year_min, year_max=year_max,
            corpora=corpora, sources=sources,
        )
        sql = (
            f"SELECT * FROM lltk.texts FINAL WHERE {where_sql} "
            f"ORDER BY year, corpus, id"
        )
        df = self.adapter.query_df(sql)
        # CH returns UInt8 for booleans (is_translated). Promote to pandas
        # nullable `boolean` so downstream `.fillna(False)` / `== False`
        # in ArcFictionFr etc. doesn't choke on the UInt8 MaskedArray.
        for col in df.columns:
            if str(df[col].dtype) == 'UInt8':
                df[col] = df[col].astype('boolean')
        if dedup and len(df):
            df = self.dedup_frame(df, by=dedup_by, id_col='_id')
        return df

    def texts(self, where=None, *, genre=None, year_min=None, year_max=None,
              corpora=None, sources=None, dedup=True, dedup_by='rank',
              progress=False):
        """Yield BaseText objects for rows matching filters.

        Texts are constructed via their source `Corpus(corpus_id).text(id)`
        so path resolution and file I/O route through the originating corpus.
        """
        from lltk.corpus.corpus import Corpus
        from lltk.tools.tools import get_tqdm

        where_sql = self._build_where_ch(
            where=where, genre=genre, year_min=year_min, year_max=year_max,
            corpora=corpora, sources=sources,
        )
        cols = '_id, corpus, id, year' if dedup else 'corpus, id'
        sql = (
            f"SELECT {cols} FROM lltk.texts FINAL WHERE {where_sql} "
            f"ORDER BY year, corpus, id"
        )
        df = self.adapter.query_df(sql)
        if dedup and len(df):
            df = self.dedup_frame(df, by=dedup_by, id_col='_id')

        rows = list(df.itertuples(index=False))
        if progress:
            rows = get_tqdm(rows, desc='[MetaDB] Loading texts')

        for row in rows:
            try:
                corpus_obj = Corpus(row.corpus)
                t = corpus_obj.text(row.id)
                yield t
            except Exception:
                continue

    def corpus(self, where=None, id='_query', **kwargs):
        """Return a SyntheticCorpus wrapping a metadb query."""
        from lltk.corpus.synthetic import SyntheticCorpus
        return SyntheticCorpus(id=id, _query_kwargs={'where': where, **kwargs})

    def read_freqs(self, ids=None, corpora=None, as_df=True):
        """Read rows from lltk.text_freqs. Returns DataFrame or list of tuples.

        Validates each id and corpus name before interpolation — these come
        from external callers (the abstraction project, web requests).
        """
        wheres = []
        if corpora:
            for c in corpora:
                _validate_corpus(c)
            cl = ', '.join(f"'{c}'" for c in corpora)
            wheres.append(f"corpus IN ({cl})")
        if ids is not None:
            id_list = list(ids)
            for i in id_list:
                _validate_id(i)
            il = ', '.join(f"'{_sql_str(i)}'" for i in id_list)
            wheres.append(f"_id IN ({il})")
        where_sql = f"WHERE {' AND '.join(wheres)}" if wheres else ''
        sql = f"SELECT _id, corpus, freqs FROM lltk.text_freqs {where_sql}"
        return self.adapter.query_df(sql) if as_df else self.adapter.query(sql)

    # ── Phase B / C placeholders ──

    def _phase_b(self, name):
        raise NotImplementedError(
            f'{name}() not yet ported to ClickHouse. Tracking in Phase B.'
        )

    @logmap.fn
    def match(self, corpora=None, fuzzy=False, containment=True, progress=True):
        from lltk.db.match import match_clickhouse
        return match_clickhouse(self.adapter, corpora=corpora, fuzzy=fuzzy,
                                containment=containment, progress=progress)

    def find_matches(self, query):
        from lltk.db.match import find_matches_ch
        return find_matches_ch(self.adapter, query)

    def get_group(self, _id):
        from lltk.db.match import get_group_ch
        return get_group_ch(self.adapter, _id)

    def fetch_metadata(self, ids, columns=None):
        """Batch metadata fetch by _id. Returns DataFrame.

        Uses a tmp Memory table for >10K IDs to avoid max_query_size limits.
        """
        import pandas as pd
        ids = list(ids)
        if not ids:
            return pd.DataFrame()
        for i in ids:
            _validate_id(i)

        if columns and '_id' not in columns:
            columns = ['_id'] + list(columns)
        cols_sql = ', '.join(columns) if columns else '*'

        if len(ids) > 10_000:
            self.adapter.execute(
                "CREATE TABLE IF NOT EXISTS tmp.fetch_meta_ids "
                "(_id String) ENGINE=Memory"
            )
            self.adapter.execute("TRUNCATE TABLE tmp.fetch_meta_ids")
            self.adapter.client.insert(
                'tmp.fetch_meta_ids', [[i] for i in ids],
                column_names=['_id'],
            )
            return self.adapter.query_df(
                f"SELECT {cols_sql} FROM lltk.texts FINAL AS t "
                f"JOIN tmp.fetch_meta_ids f ON t._id = f._id"
            )

        ids_sql = ', '.join(f"'{_sql_str(i)}'" for i in ids)
        return self.adapter.query_df(
            f"SELECT {cols_sql} FROM lltk.texts FINAL "
            f"WHERE _id IN ({ids_sql})"
        )

    def longest_titles(self, ids):
        """For each _id, return the longest title across its match group.

        Returns DataFrame with columns (_id, title, title_source_id).
        If a text has no match group, returns its own title.
        """
        import pandas as pd
        ids = list(ids)
        if not ids:
            return pd.DataFrame(columns=['_id', 'title', 'title_source_id'])
        for i in ids:
            _validate_id(i)

        self.adapter.execute(
            "CREATE TABLE IF NOT EXISTS tmp.lt_ids "
            "(_id String) ENGINE=Memory"
        )
        self.adapter.execute("TRUNCATE TABLE tmp.lt_ids")
        self.adapter.client.insert(
            'tmp.lt_ids', [[i] for i in ids], column_names=['_id'],
        )

        return self.adapter.query_df("""
            SELECT
                f._id AS _id,
                argMax(t.title, length(t.title)) AS title,
                argMax(t._id, length(t.title)) AS title_source_id
            FROM tmp.lt_ids f
            LEFT JOIN (SELECT _id, group_id FROM lltk.match_groups FINAL) mg_self
                ON f._id = mg_self._id
            LEFT JOIN (SELECT _id, group_id FROM lltk.match_groups FINAL) mg_sib
                ON mg_sib.group_id = mg_self.group_id AND mg_self.group_id != 0
            JOIN (SELECT _id, title FROM lltk.texts FINAL) t
                ON t._id = if(mg_self.group_id != 0, mg_sib._id, f._id)
            GROUP BY f._id
        """)

    def genre_tags(self, ids, *, propagate=True):
        """Per-text genre tags by facet. Returns DataFrame (_id, facet, tag).

        If propagate=True, includes tags from match-group siblings: for each
        input _id, finds all sibling _ids in the same match group, then
        collects their tags.
        """
        import pandas as pd
        ids = list(ids)
        if not ids:
            return pd.DataFrame(columns=['_id', 'facet', 'tag'])
        for i in ids:
            _validate_id(i)

        self.adapter.execute(
            "CREATE TABLE IF NOT EXISTS tmp.tag_lookup_ids "
            "(_id String) ENGINE=Memory"
        )
        self.adapter.execute("TRUNCATE TABLE tmp.tag_lookup_ids")
        self.adapter.client.insert(
            'tmp.tag_lookup_ids', [[i] for i in ids],
            column_names=['_id'],
        )

        if not propagate:
            return self.adapter.query_df(
                "SELECT t._id, t.facet, t.tag "
                "FROM lltk.text_genre_tags t "
                "JOIN tmp.tag_lookup_ids f ON t._id = f._id"
            )

        return self.adapter.query_df("""
            SELECT DISTINCT f._id AS _id, tgt.facet, tgt.tag
            FROM tmp.tag_lookup_ids f
            LEFT JOIN (SELECT _id, group_id FROM lltk.match_groups FINAL) mg_self
                ON f._id = mg_self._id
            LEFT JOIN (SELECT _id, group_id FROM lltk.match_groups FINAL) mg_sib
                ON mg_sib.group_id = mg_self.group_id
            JOIN lltk.text_genre_tags tgt
                ON tgt._id = if(mg_self.group_id != 0, mg_sib._id, f._id)
        """)

    def match_stats(self):
        from lltk.db.match import match_stats_ch
        return match_stats_ch(self.adapter)
    def wordcounts(self, *a, **kw):       return self._phase_b('wordcounts')

    def enrich_genres(self, progress=True):
        from lltk.db.enrich import enrich_genres_ch
        return enrich_genres_ch(self.adapter, progress=progress)

    def detect_translations(self):
        from lltk.db.enrich import detect_translations_ch
        return detect_translations_ch(self.adapter)

    def purge_excluded(self, corpora=None, dry_run=True):
        """Delete rows of `web = false` corpora from every table (run on lltk.net after a migration)."""
        from lltk.db.web_exclude import purge_excluded_corpora
        return purge_excluded_corpora(self.adapter, corpora=corpora, dry_run=dry_run)
    def build_word_index_sql(self, vocab_size=50_000, min_count=1,
                             corpora=None,
                             # Legacy kwargs from the old DuckDB --sql path
                             jobs=None, memory_limit=None):
        rejected = {k: v for k, v in dict(jobs=jobs, memory_limit=memory_limit).items()
                    if v is not None}
        if rejected:
            raise TypeError(
                f'build_word_index_sql(): legacy kwargs no longer supported: '
                f'{sorted(rejected)} (CH manages parallelism + memory)'
            )
        from lltk.db.wordindex import build_word_index_ch
        return build_word_index_ch(
            self.adapter, vocab_size=vocab_size, min_count=min_count,
            corpora=corpora,
        )

    def build_text_words(self, corpora=None, force=False):
        """Build lltk.text_words + lltk.text_stats from text_freqs.

        text_words is a flat (word, _id, count) inversion of freqs. Queries
        on a single word become sub-second index-range scans instead of
        full-column Map scans. text_stats stores per-text total_tokens.
        """
        from lltk.db.text_words import (
            build_text_words, build_text_stats,
        )
        n_words = build_text_words(
            self.adapter, corpora=corpora, force=force,
        )
        build_text_stats(self.adapter, force=force)
        return n_words

    def ngram(self, words, genre=None, corpus=None, year_min=1500,
              year_max=2020, lang=None, normalize='per_million',
              by='decade', dedup=False, dedup_by='rank', by_corpus=False):
        """Word frequency over time. Live aggregation from lltk.text_words
        + lltk.year_corpus_totals (denominator cache).

            lltk.db.ngram('virtue')
            lltk.db.ngram(['virtue', 'honor'], genre='Fiction', dedup=True)
            lltk.db.ngram('virtue', by_corpus=True)
        """
        from lltk.db.wordindex import ngram_ch
        return ngram_ch(self.adapter, words,
                        genre=genre, corpus=corpus,
                        year_min=year_min, year_max=year_max, lang=lang,
                        normalize=normalize, dedup=dedup, dedup_by=dedup_by,
                        by_corpus=by_corpus, by=by)

    def ngram_examples(self, word, genre=None, corpus=None,
                       year_min=None, year_max=None, lang=None, limit=20,
                       dedup=False, dedup_by='rank'):
        """Texts scoring highest (per_million) on a word."""
        from lltk.db.wordindex import ngram_examples_ch
        return ngram_examples_ch(self.adapter, word,
                                 genre=genre, corpus=corpus,
                                 year_min=year_min, year_max=year_max,
                                 lang=lang, limit=limit,
                                 dedup=dedup, dedup_by=dedup_by)

    def has_word_index(self):
        from lltk.db.wordindex import has_word_index_ch
        return has_word_index_ch(self.adapter)

    def detect_langs(self, min_tokens=50, coverage_threshold=0.05,
                     confidence_threshold=2.0, progress=True,
                     skip_existing=True,
                     # Legacy DuckDB-era kwargs that no longer apply. Caught
                     # explicitly so a stale --apply on the CLI raises rather
                     # than silently no-ops.
                     apply=None, apply_conservative=None, only_apply=None,
                     num_proc=None, batch_size=None):
        """Run stopword-intersection language detection. Writes to
        lltk.text_langs (ReplacingMergeTree dedups on _id).

        The legacy `apply` / `apply_conservative` / `only_apply` flags
        wrote results back to texts.lang directly. With CH that step
        belongs in a separate "promote text_langs to texts" function;
        passing those flags here raises explicitly rather than silently
        succeeding.
        """
        rejected = {
            k: v for k, v in dict(
                apply=apply, apply_conservative=apply_conservative,
                only_apply=only_apply, num_proc=num_proc, batch_size=batch_size,
            ).items() if v is not None
        }
        if rejected:
            raise TypeError(
                f'detect_langs(): legacy DuckDB-era kwargs no longer supported: '
                f'{sorted(rejected)}. The new pipeline writes results to '
                f'lltk.text_langs; promote to texts.lang with a follow-up step.'
            )
        from lltk.db.detect_langs import detect_langs_clickhouse
        return detect_langs_clickhouse(
            self.adapter,
            min_tokens=min_tokens,
            coverage_threshold=coverage_threshold,
            confidence_threshold=confidence_threshold,
            progress=progress,
            skip_existing=skip_existing,
        )

    def minhash_match(self, threshold=0.5, num_perm=128, corpus=None):
        from lltk.db.minhash import minhash_match_ch
        return minhash_match_ch(
            self.adapter, threshold=threshold, num_perm=num_perm,
            corpus=corpus,
        )

    def score_ocr_accuracy(self, corpora=None, skip_existing=True,
                           wordlist_path=None, progress=True):
        from lltk.db.ocr_accuracy import score_ocr_accuracy
        return score_ocr_accuracy(
            self.adapter, corpora=corpora, skip_existing=skip_existing,
            wordlist_path=wordlist_path, progress=progress,
        )

    # ── Legacy compatibility shim ────────────────────────────────────
    # The web app (and some abstraction-project code) expects a DuckDB-style
    # `.conn.execute(sql).fetchone()/fetchall()/fetchdf()` interface. The
    # shim routes those calls to ClickHouse after rewriting DuckDB-only
    # table references (match_db.x → lltk.x, texts → lltk.texts).

    # ── Passages ────────────────────────────────────────────────────────────

    def build_passages_db(self, n: int = 500, num_proc=None, corpora=None,
                          force: bool = False, year_min=None, year_max=None,
                          dedup: bool = False, dedup_by: str = 'rank'):
        """Chunk corpus txt files into ~n-word passages → lltk.passages (CH).

        When `corpora` contains a SyntheticCorpus ID (e.g. 'arc_fiction'), or
        when year_min/year_max/dedup filters are set, the text list is resolved
        via texts_df() before chunking so only the matching subset is ingested.

        Examples:
            lltk.db.build_passages_db(corpora=['arc_fiction'],
                                      year_max=1800, dedup=True)
        """
        from lltk.db.passages import build_passages_ch

        needs_resolution = year_min is not None or year_max is not None or dedup
        if not needs_resolution and corpora is not None:
            from lltk.corpus.utils import load as load_corpus
            from lltk.corpus.synthetic import SyntheticCorpus
            for cid in corpora:
                try:
                    if isinstance(load_corpus(cid), SyntheticCorpus):
                        needs_resolution = True
                        break
                except Exception:
                    pass

        if needs_resolution:
            tasks = self._resolve_passage_tasks(
                corpora, year_min=year_min, year_max=year_max,
                dedup=dedup, dedup_by=dedup_by, n=n,
            )
            return build_passages_ch(self.adapter, n=n, num_proc=num_proc,
                                     force=force, tasks=tasks)

        return build_passages_ch(self.adapter, n=n, num_proc=num_proc,
                                 corpora=corpora, force=force)

    def _resolve_passage_tasks(self, corpora, year_min=None, year_max=None,
                                dedup=False, dedup_by='rank', n=500):
        """Resolve a corpus list (possibly synthetic) to chunker task tuples.

        Returns list of (_id, corpus_id, txt_path, lang, n) ready for
        build_passages_ch(tasks=...).
        """
        from lltk.corpus.utils import load as load_corpus
        from lltk.corpus.synthetic import SyntheticCorpus
        from lltk.corpus.corpus import Corpus
        from lltk.tools.vocabs import normalize_lang

        all_sources: dict = {}
        for cid in (corpora or []):
            try:
                c = load_corpus(cid)
            except Exception:
                continue
            if isinstance(c, SyntheticCorpus) and hasattr(c, 'SOURCES'):
                all_sources.update(c.SOURCES)
            else:
                all_sources[cid] = {}

        df = self.texts_df(
            sources=all_sources if all_sources else None,
            corpora=None if all_sources else (corpora or None),
            year_min=year_min, year_max=year_max,
            dedup=dedup, dedup_by=dedup_by,
        )
        if not len(df):
            return []

        corpus_cache: dict = {}
        tasks = []
        for _, row in df.iterrows():
            _id = str(row['_id'])
            corpus_id = str(row['corpus'])
            text_id = str(row['id'])

            if corpus_id not in corpus_cache:
                try:
                    corpus_cache[corpus_id] = Corpus(corpus_id)
                except Exception:
                    corpus_cache[corpus_id] = None
            c = corpus_cache[corpus_id]
            if c is None:
                continue

            try:
                t = c.text(text_id)
            except Exception:
                continue

            txt_path = getattr(t, 'path_txt', None)
            if not txt_path or not os.path.exists(txt_path):
                continue

            lang = None
            if t._meta:
                for key in ('lang', 'language', 'language_1', 'estc_lang'):
                    val = t._meta.get(key)
                    if val and str(val).strip() and str(val) != 'nan':
                        lang = normalize_lang(str(val).strip())
                        if lang:
                            break
            if not lang:
                lang = normalize_lang(getattr(c, 'lang', None) or '')

            tasks.append((_id, corpus_id, txt_path, lang, n))

        return tasks

    def get_passages(self, ids, scheme: str = 'p500'):
        """Return passages DataFrame for given text _ids.

        Columns: _id, scheme, seq, text, n_words, lang.
        Used by largeliterarymodels via lltk.db.get_passages(ids).
        """
        from lltk.db.passages import get_passages_ch
        return get_passages_ch(self.adapter, ids, scheme=scheme)

    def export_passages(self, ids=None, corpus=None, year_min=None,
                        year_max=None, scheme: str = 'p500', out_dir=None):
        """Export passages to per-text JSONL files.

        Each JSONL has a header line (metadata, no 'text' key) then one
        passage per line (has 'text' key).
        """
        from lltk.db.passages import export_passages_ch
        return export_passages_ch(
            self.adapter, ids=ids, corpus=corpus,
            year_min=year_min, year_max=year_max,
            scheme=scheme, out_dir=out_dir,
        )

    def search(self, query: str, genre=None, corpus=None, lang=None,
               year_min=None, year_max=None, limit: int = 20,
               offset: int = 0, snippet_words: int = 30):
        """Keyword search over lltk.passages via CH full_text index.

        Returns list of dicts: _id, seq, snippet, n_words, title, author,
        year, corpus, genre, lang.  No BM25 ranking — results ordered by
        (_id, seq).  Snippet extracted in Python.
        """
        from lltk.db.passages import search_passages_ch
        return search_passages_ch(
            self.adapter, query, genre=genre, corpus=corpus, lang=lang,
            year_min=year_min, year_max=year_max, limit=limit,
            offset=offset, snippet_words=snippet_words,
        )

    def search_count(self, query: str) -> int:
        """Count passages matching query (scheme='p500', no metadata filter)."""
        from lltk.db.passages import search_passages_count_ch
        return search_passages_count_ch(self.adapter, query)

    # ── Embeddings ──────────────────────────────────────────────────────────

    def build_embeddings_db(self, model='intfloat/multilingual-e5-large',
                            device='auto', batch_size=200,
                            encode_batch_size=64, corpora=None,
                            force=False, scheme='p500'):
        """Encode passages -> lltk.passage_embeddings.

        Prerequisite: lltk.passages must be populated (run db-passages first).
        """
        from lltk.db.embeddings import build_embeddings_ch
        return build_embeddings_ch(
            self.adapter, model_name=model, device=device,
            batch_size=batch_size, encode_batch_size=encode_batch_size,
            corpora=corpora, force=force, scheme=scheme,
        )

    def text_embedding(self, _id, model='multilingual-e5-large', scheme='p500'):
        """Return mean-pooled embedding (numpy array) for a text."""
        from lltk.db.embeddings import get_text_embedding_ch
        return get_text_embedding_ch(self.adapter, _id, model=model,
                                     scheme=scheme)

    def similar_texts(self, _id, model='multilingual-e5-large', scheme='p500',
                      limit=20, corpora=None, lang=None):
        """Find texts most similar to _id by mean-pooled cosine similarity."""
        from lltk.db.embeddings import similar_texts_ch
        return similar_texts_ch(
            self.adapter, _id, model=model, scheme=scheme,
            limit=limit, corpora=corpora, lang=lang,
        )

    def search_semantic(self, query_text, model='intfloat/multilingual-e5-large',
                        scheme='p500', limit=20, device='auto',
                        corpora=None, lang=None):
        """Semantic search over passages using embedding similarity."""
        from lltk.db.embeddings import search_embeddings_ch
        return search_embeddings_ch(
            self.adapter, query_text, model_name=model, scheme=scheme,
            limit=limit, device=device, corpora=corpora, lang=lang,
        )

    def match_embeddings(self, model='multilingual-e5-large', scheme='p500',
                         threshold=0.998, same_corpus=False):
        """Insert embedding-based duplicate/translation matches."""
        from lltk.db.embeddings import match_by_embeddings_ch
        return match_by_embeddings_ch(
            self.adapter, model=model, scheme=scheme,
            threshold=threshold, same_corpus=same_corpus,
        )

    # ── Legacy shim ─────────────────────────────────────────────────────────

    @property
    def conn(self):
        return _LegacyConnShim(self.adapter)

    @property
    def match_conn(self):
        return _LegacyConnShim(self.adapter)

    def __repr__(self):
        try:
            n = self.adapter.query("SELECT COUNT(*) FROM lltk.texts")[0][0]
            nc = self.adapter.query("SELECT COUNT(DISTINCT corpus) FROM lltk.texts")[0][0]
            return f'MetaDBCH({n:,} texts, {nc} corpora @ {self.url})'
        except Exception:
            return f'MetaDBCH(@ {self.url})'

    def close(self):
        if self._adapter is not None:
            try:
                self._adapter.close()
            except Exception:
                pass
            self._adapter = None

    def __del__(self):
        try:
            self.close()
        except Exception:
            pass
