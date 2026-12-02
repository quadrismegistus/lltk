import os
import re

import pandas as pd
from lltk.imports import BaseCorpus, BaseText, log


# Spoken BNC2014 (Love et al. 2017), XML release v1.1 from Lancaster/CUP.
# Licensed, not redistributable: local copies only, no cloud storage, no
# transfer to other people/institutions (see Spoken-BNC2014-Licence.pdf).
ZIP_NAME = 'bnc2014spoken-xml.zip'  # expected at {corpus path}/raw/

TEXT_FIELDS = ['rec_length', 'rec_date', 'rec_year', 'rec_period', 'n_speakers', 'list_speakers',
               'rec_loc', 'relationships', 'topics', 'activity', 'conv_type', 'conventions',
               'in_sample', 'transcriber']
SPEAKER_FIELDS = ['exactage', 'age1994', 'agerange', 'gender', 'nat', 'birthplace', 'birthcountry',
                  'l1', 'lingorig', 'dialect_rep', 'hab_city', 'hab_country', 'hab_dur',
                  'dialect_l1', 'dialect_l2', 'dialect_l3', 'dialect_l4', 'edqual', 'occupation',
                  'socgrade', 'nssec', 'l2', 'fls', 'in_core']


def _anon_token(el):
    """<anon type="name" nameType="f"/> -> ANON_NAME_F; <anon type="place"/> -> ANON_PLACE.
    Distinct placeholder types so they don't inflate counts of real words like 'name'."""
    parts = ['ANON', el.get('type', 'misc')]
    if el.get('nameType'):
        parts.append(el.get('nameType'))
    return '_'.join(p.upper() for p in parts)


def utterance_text(u):
    """Plain text of one <u>: keeps words (incl. <unclear>guesses</unclear>, <trunc>, <foreign>),
    anonymisation placeholders; drops <pause>, <vocal>, <event>, <shift>, empty <unclear/>."""
    out = []

    def walk(el):
        tag = el.tag
        if tag == 'anon':
            out.append(_anon_token(el))
        elif tag in ('pause', 'vocal', 'event', 'shift'):
            pass
        elif el.text:
            out.append(el.text)
        for child in el:
            walk(child)
            if child.tail:
                out.append(child.tail)

    if u.text:
        out.append(u.text)
    for child in u:
        walk(child)
        if child.tail:
            out.append(child.tail)
    return re.sub(r'\s+', ' ', ' '.join(out)).strip()


def parse_untagged(xml_bytes):
    """-> list of turn dicts (n, who, trans, whoConfidence, text) for one transcript."""
    from lxml import etree
    root = etree.fromstring(xml_bytes)
    turns = []
    for u in root.iter('u'):
        turns.append(dict(n=int(u.get('n', 0) or 0), who=u.get('who', ''), trans=u.get('trans', ''),
                          whoConfidence=u.get('whoConfidence', ''), text=utterance_text(u)))
    return turns


class TextBNC2014(BaseText):
    def turns(self):
        """Speaker-attributed turns for this conversation (from the corpus-level turns.parquet)."""
        df = self.corpus.turns()
        return df[df.id == self.id].reset_index(drop=True)


class BNC2014(BaseCorpus):
    TEXT_CLASS = TextBNC2014

    @property
    def path_turns(self): return os.path.join(self.path, 'turns.parquet')
    @property
    def path_speakers(self): return os.path.join(self.path, 'speakers.csv')

    def turns(self):
        if getattr(self, '_turns_df', None) is None:
            self._turns_df = pd.read_parquet(self.path_turns)
        return self._turns_df

    def speakers(self):
        return pd.read_csv(self.path_speakers, dtype=str).fillna('')

    def compile(self, zip_path=None, force=False):
        """Build metadata.csv, speakers.csv, turns.parquet, txt/ and xml/ from the BNC2014 XML zip.

        One text = one recorded conversation (1,251). txt/{id}.txt has one utterance per line,
        no speaker labels (so freqs aren't polluted); speaker attribution lives in turns.parquet.
        xml/{id}.xml = untagged original (with header); xml_tagged/{id}.xml = CLAWS6/USAS-tagged.
        """
        import zipfile
        if not force and os.path.exists(self.path_metadata) and os.path.exists(self.path_turns):
            log('Already compiled. Use force=True to recompile.')
            return
        zip_path = os.path.expanduser(zip_path or os.path.join(self.path, 'raw', ZIP_NAME))
        os.makedirs(self.path, exist_ok=True)
        for sub in ('txt', 'xml', 'xml_tagged', 'docs'):
            os.makedirs(os.path.join(self.path, sub), exist_ok=True)

        with zipfile.ZipFile(zip_path) as zf:
            names = zf.namelist()
            for doc in ('BNC2014manual.pdf', 'README.txt', 'Spoken-BNC2014-Licence.pdf', 'VERSION.txt'):
                if doc in names:
                    open(os.path.join(self.path, 'docs', doc), 'wb').write(zf.read(doc))
            for n in names:
                if n.startswith('spoken/metadata/') and not n.endswith('/'):
                    open(os.path.join(self.path, 'docs', os.path.basename(n)), 'wb').write(zf.read(n))

            textdata = pd.read_csv(zf.open('spoken/metadata/bnc2014spoken-textdata.tsv'), sep='\t',
                                   header=None, names=['id'] + TEXT_FIELDS, dtype=str).fillna('')
            speakers = pd.read_csv(zf.open('spoken/metadata/bnc2014spoken-speakerdata.tsv'), sep='\t',
                                   header=None, names=['speaker_id'] + SPEAKER_FIELDS, dtype=str).fillna('')
            speakers.to_csv(self.path_speakers, index=False)
            spk = speakers.set_index('speaker_id')

            all_turns = []
            stats = {}
            untagged = sorted(n for n in names if n.startswith('spoken/untagged/') and n.endswith('.xml'))
            for i, n in enumerate(untagged):
                tid = os.path.basename(n)[:-4]
                raw = zf.read(n)
                open(os.path.join(self.path, 'xml', f'{tid}.xml'), 'wb').write(raw)
                tagged = f'spoken/tagged/{tid}-tgd.xml'
                if tagged in names:
                    open(os.path.join(self.path, 'xml_tagged', f'{tid}.xml'), 'wb').write(zf.read(tagged))
                turns = parse_untagged(raw)
                lines = [t['text'] for t in turns if t['text']]
                with open(os.path.join(self.path, 'txt', f'{tid}.txt'), 'w', encoding='utf-8') as f:
                    f.write('\n'.join(lines) + '\n')
                for t in turns:
                    t['id'] = tid
                all_turns.extend(turns)
                stats[tid] = dict(n_turns=len(turns), num_words=sum(len(l.split()) for l in lines))
                if i % 200 == 0:
                    log(f'{i}/{len(untagged)} transcripts')

        tdf = pd.DataFrame(all_turns)[['id', 'n', 'who', 'trans', 'whoConfidence', 'text']]
        tdf.to_parquet(self.path_turns, index=False)

        meta = textdata.copy()
        meta['title'] = meta['activity']
        meta['author'] = ''
        meta['year'] = pd.to_numeric(meta['rec_year'], errors='coerce')
        meta['genre'] = 'Spoken'
        meta['genre_raw'] = 'Conversation'
        meta['lang'] = 'en'
        meta['n_turns'] = meta['id'].map(lambda i: stats.get(i, {}).get('n_turns', 0))
        meta['num_words'] = meta['id'].map(lambda i: stats.get(i, {}).get('num_words', 0))

        # per-conversation speaker summaries (pipe-joined, in list_speakers order)
        def summarize(ids, field):
            vals = [spk.at[s, field] if s in spk.index else '' for s in ids.split()]
            return '|'.join(vals)
        for field in ('gender', 'agerange', 'socgrade', 'dialect_l3'):
            meta[f'speaker_{field}'] = meta['list_speakers'].map(lambda ids: summarize(ids, field))

        front = ['id', 'title', 'author', 'year', 'genre', 'genre_raw', 'lang', 'num_words', 'n_turns']
        meta = meta[front + [c for c in meta.columns if c not in front]]
        meta.to_csv(self.path_metadata, index=False)
        log(f'Saved {len(meta)} conversations, {len(tdf):,} turns, {meta.num_words.sum():,} words')

    def load_metadata(self, *x, **y):
        meta = super().load_metadata(*x, **y)
        if meta is not None and len(meta) and 'year' in meta.columns:
            meta['year'] = pd.to_numeric(meta['year'], errors='coerce')
        return meta
