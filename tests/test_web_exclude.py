"""Unit tests for lltk.db.web_exclude (no ClickHouse needed: fake adapter)."""

import pandas as pd
import pytest

from lltk.db.web_exclude import web_excluded_corpora, _where, purge_excluded_corpora


def test_web_excluded_from_manifest():
    manifest = {
        'BNC2014': {'id': 'bnc2014', 'web': 'false'},
        'Paige': {'id': 'paige'},
        'X': {'id': 'x', 'web': 'No'},
        'Y': {'id': 'y', 'web': 'true'},
    }
    assert web_excluded_corpora(manifest) == ['bnc2014', 'x']


def test_shipped_manifest_excludes_bnc2014():
    assert 'bnc2014' in web_excluded_corpora()


def test_where_corpus_and_id_columns():
    w = _where(['corpus', '_id'], ['bnc2014'])
    assert "corpus IN ('bnc2014')" in w and "startsWith(_id, '_bnc2014/')" in w
    w = _where(['_id_a', '_id_b'], ['bnc2014'])
    assert "startsWith(_id_a, '_bnc2014/')" in w and "startsWith(_id_b, '_bnc2014/')" in w


class FakeAdapter:
    """Simulates two tables holding excluded rows; DELETE empties them."""

    def __init__(self, fail_lightweight=False):
        self.counts = {'texts': 5, 'matches': 2}
        self.executed = []
        self.fail_lightweight = fail_lightweight

    def query_df(self, sql, params=None):
        return pd.DataFrame({'table': ['matches', 'texts'],
                             'columns': [['_id_a', '_id_b'], ['corpus', '_id']]})

    def query(self, sql, params=None):
        table = sql.split('FROM lltk.')[1].split()[0]
        return [(self.counts[table],)]

    def execute(self, sql, params=None):
        self.executed.append(sql)
        if self.fail_lightweight and sql.startswith('DELETE FROM'):
            raise RuntimeError('lightweight delete unsupported')
        table = sql.split('lltk.')[1].split()[0]
        self.counts[table] = 0


def test_dry_run_counts_without_deleting():
    a = FakeAdapter()
    df = purge_excluded_corpora(a, corpora=['bnc2014'], dry_run=True)
    assert a.executed == []
    assert df.set_index('table').n_before.to_dict() == {'matches': 2, 'texts': 5}


def test_purge_deletes_and_verifies():
    a = FakeAdapter()
    df = purge_excluded_corpora(a, corpora=['bnc2014'], dry_run=False)
    assert df.n_after.sum() == 0
    assert all(s.startswith('DELETE FROM') for s in a.executed)


def test_purge_falls_back_to_alter_delete():
    a = FakeAdapter(fail_lightweight=True)
    df = purge_excluded_corpora(a, corpora=['bnc2014'], dry_run=False)
    assert df.n_after.sum() == 0
    assert any(s.startswith('ALTER TABLE') for s in a.executed)


def test_purge_raises_if_rows_remain():
    a = FakeAdapter()
    a.execute = lambda sql, params=None: None  # delete silently does nothing
    with pytest.raises(RuntimeError):
        purge_excluded_corpora(a, corpora=['bnc2014'], dry_run=False)
