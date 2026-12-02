"""
Keep licence-restricted corpora off the public lltk.net server.

A corpus opts out with ``web = false`` in its manifest stanza (e.g. bnc2014,
whose licence forbids cloud storage and redistribution). The lltk.net data
migration copies whole ClickHouse parts, so it cannot skip rows per corpus;
instead, run ``purge_excluded_corpora`` on the server immediately after any
migration:

    LLTK_CLICKHOUSE_URL=clickhouse://lltk:lltk@localhost:8123/lltk \\
        lltk db-purge-excluded --yes

It finds every table in the database with a ``corpus`` or ``_id``-style
column, deletes the excluded corpora's rows, re-counts, and raises if any
remain. NEVER run with --yes against the local (chambers) ClickHouse — it
would delete the local ingest of those corpora.
"""

import pandas as pd
from logmap import logmap

from lltk.db.adapter import ch_quote


FALSY = {'false', 'no', 'n', '0', 'off'}
ID_COLUMNS = ('_id', '_id_a', '_id_b')
SKIP_ENGINES = {'View', 'MaterializedView', 'LiveView', 'WindowView', 'Dictionary'}


def web_excluded_corpora(manifest=None):
    """Corpus ids whose manifest stanza sets ``web = false``."""
    if manifest is None:
        from lltk.corpus.utils import load_manifest
        manifest = load_manifest()
    return sorted({
        d['id'] for d in manifest.values()
        if d.get('id') and str(d.get('web', '')).strip().lower() in FALSY
    })


def _where(columns, corpora):
    """SQL predicate matching rows that belong to any of `corpora`."""
    conds = []
    if 'corpus' in columns:
        cl = ', '.join(f"'{ch_quote(c)}'" for c in corpora)
        conds.append(f"corpus IN ({cl})")
    for col in ID_COLUMNS:
        if col in columns:
            conds += [f"startsWith({col}, '_{ch_quote(c)}/')" for c in corpora]
    return ' OR '.join(conds)


def _purgeable_tables(ch_adapter, database):
    cols = ch_adapter.query_df(f"""
        SELECT c.table AS table, groupArray(c.name) AS columns
        FROM system.columns AS c
        INNER JOIN system.tables AS t ON t.database = c.database AND t.name = c.table
        WHERE c.database = '{ch_quote(database)}'
          AND c.name IN ('corpus', '_id', '_id_a', '_id_b')
          AND t.engine NOT IN ({', '.join(f"'{e}'" for e in sorted(SKIP_ENGINES))})
        GROUP BY c.table
        ORDER BY c.table
    """)
    return [(r.table, list(r.columns)) for r in cols.itertuples(index=False)]


def purge_excluded_corpora(ch_adapter, corpora=None, database='lltk', dry_run=True):
    """Delete all rows of web-excluded corpora from every table in `database`.

    Returns a DataFrame (table, n_before, n_after). With dry_run=True (default)
    only counts. Raises RuntimeError if rows remain after a real purge.
    """
    corpora = sorted(corpora) if corpora else web_excluded_corpora()
    if not corpora:
        return pd.DataFrame(columns=['table', 'n_before', 'n_after'])
    rows = []
    with logmap(f"{'Checking' if dry_run else 'Purging'} {corpora} in {database}...") as log:
        for table, columns in _purgeable_tables(ch_adapter, database):
            where = _where(columns, corpora)
            fq = f"{database}.{table}"
            n = ch_adapter.query(f"SELECT count() FROM {fq} WHERE {where}")[0][0]
            if n and not dry_run:
                try:
                    # lightweight delete: marks rows instead of rewriting parts
                    ch_adapter.execute(f"DELETE FROM {fq} WHERE {where} SETTINGS lightweight_deletes_sync = 2")
                except Exception as e:
                    log.debug(f'  {table}: lightweight DELETE failed ({type(e).__name__}); using ALTER DELETE')
                    ch_adapter.execute(f"ALTER TABLE {fq} DELETE WHERE {where} SETTINGS mutations_sync = 2")
                n_after = ch_adapter.query(f"SELECT count() FROM {fq} WHERE {where}")[0][0]
            else:
                n_after = n
            rows.append(dict(table=table, n_before=n, n_after=n_after))
            if n:
                log.debug(f'  {table}: {n:,} -> {n_after:,}')
    df = pd.DataFrame(rows)
    if not dry_run and len(df) and df.n_after.sum():
        raise RuntimeError(f'Rows of {corpora} remain after purge:\n{df[df.n_after > 0].to_string(index=False)}')
    return df
