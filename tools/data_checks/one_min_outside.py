"""Read only the source partitions; build or verify a self-contained archive."""
from pathlib import Path
import argparse
from datetime import datetime
import hashlib
import json
import zlib

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
DATA = Path.home() / 'TradingDatabase/offline/oneMinute'
DB = HERE / 'one_min_outside_2019_2024.duckdb'
COLUMNS = 'ts_code,name,trade_date,datetime,open,high,low,close,vol,amount,adj_factor'


def sha(data):
    return hashlib.sha256(data).hexdigest()


def source_files(root):
    folder = root / 'outside_session/zip_2019_2024'
    files = sorted(f for f in folder.rglob('*') if f.is_file())
    if len(files) != 1456 or any(f.name != 'part-000.parquet' or f.is_symlink() for f in files):
        raise ValueError('Unexpected source set')
    return files


def create(root, target):
    if target.exists() or target.is_symlink():
        raise FileExistsError(target)
    files = source_files(root)
    with duckdb.connect(str(target), config={'threads': 3,'memory_limit':'2GB'}) as c:
        c.execute('SET preserve_insertion_order=true')
        c.execute('CREATE TABLE bars(ts_code VARCHAR,name VARCHAR,trade_date INTEGER,datetime TIMESTAMP_MS,'
                  'open DOUBLE,high DOUBLE,low DOUBLE,close DOUBLE,vol DOUBLE,amount DOUBLE,adj_factor DOUBLE,'
                  'source_row INTEGER NOT NULL)')
        c.execute('CREATE TABLE payload(trade_date INTEGER PRIMARY KEY,relative_path VARCHAR UNIQUE,'
                  'source_bytes BIGINT, row_count BIGINT, sha256 VARCHAR, codec VARCHAR, data BLOB NOT NULL)')
        c.execute('BEGIN')
        for i,f in enumerate(files,1):
            day = f.parent.name[-8:]
            datetime.strptime(day,'%Y%m%d')
            manifest = root / 'parquet/schema_v2/_manifest' / (f.parent.name+'.json')
            m = json.loads(manifest.read_text())
            raw = f.read_bytes()
            digest = sha(raw)
            table = pq.ParquetFile(pa.BufferReader(raw)).read()
            if (m['outside_session_file'] != str(f) or m['outside_session_sha256'] != digest or
                m['discarded_outside_session_rows'] != len(table) or str(m['trade_date']) != day or
                table.column_names != COLUMNS.split(',') or set(table['trade_date'].to_pylist()) != {int(day)}):
                raise ValueError(f'Manifest, date or schema mismatch: {f}')
            c.register('part',table)
            c.execute('INSERT INTO bars SELECT *, row_number() OVER () FROM part')
            c.unregister('part')
            c.execute('INSERT INTO payload VALUES (?,?,?,?,?,?,?)',
                      [int(day),str(f.relative_to(root)),len(raw),len(table),digest,'zlib',zlib.compress(raw,1)])
            if i%200==0:
                print('stored',i,day,flush=True)
        c.execute('COMMIT')
        c.execute('CHECKPOINT')


def verify(target, root=None):
    originals = set(str(f.relative_to(root)) for f in source_files(root)) if root else None
    n = total = packed = 0
    with duckdb.connect(str(target), read_only=True, config={'threads':3,'memory_limit':'2GB'}) as c:
        cursor = c.cursor()
        cursor.execute('SELECT * FROM payload ORDER BY trade_date')
        keys=set()
        for i,(day,rel,size,count,digest,codec,blob) in enumerate(iter(cursor.fetchone,None),1):
            raw = zlib.decompress(blob)
            if codec!='zlib' or len(raw)!=size or sha(raw)!=digest or (root and (root/rel).read_bytes()!=raw):
                raise ValueError(f'Payload mismatch {day}')
            source = pq.ParquetFile(pa.BufferReader(raw)).read()
            bars = c.execute(f'SELECT {COLUMNS} FROM bars WHERE trade_date=? ORDER BY source_row',[day]).to_arrow_table()
            if not source.equals(bars) or len(bars)!=count:
                raise ValueError(f'Bar mismatch {day}: {source.schema} vs {bars.schema}')
            total+=size
            n+=count
            packed+=len(blob)
            keys.add(rel)
            if i%200==0:
                print('checked',i,day,flush=True)
        if ((originals is not None and originals!=keys) or len(keys)!=1456 or
                c.execute('SELECT count(*) FROM bars').fetchone()[0]!=n or n!=10259356):
            raise ValueError('Archive content count mismatch')
        times=c.execute("SELECT countif(datetime::TIME='09:30:00'), countif(datetime::TIME>'15:00:00') FROM bars").fetchone()
    with target.open('rb') as file:
        digest=hashlib.file_digest(file,'sha256').hexdigest()
    print(json.dumps(dict(files=len(keys),rows=n,original_bytes=total,packed_bytes=packed,
                          at_0930=times[0],after_1500=times[1],db_bytes=target.stat().st_size,sha256=digest)),flush=True)


def restore(target, folder):
    folder.mkdir(parents=True,exist_ok=False)
    with duckdb.connect(str(target), read_only=True) as c:
        c.execute('SELECT relative_path,sha256,data FROM payload ORDER BY trade_date')
        for rel,digest,blob in iter(c.fetchone,None):
            raw=zlib.decompress(blob)
            if sha(raw)!=digest or Path(rel).is_absolute() or '..' in Path(rel).parts:
                raise ValueError(rel)
            file=folder/rel
            file.parent.mkdir(parents=True,exist_ok=True)
            with file.open('xb') as f:
                f.write(raw)
            if file.read_bytes()!=raw:
                raise ValueError(rel)


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('action',choices=('create','verify','restore'))
    p.add_argument('--db',type=Path,default=DB)
    p.add_argument('--root',type=Path)
    p.add_argument('--to',type=Path)
    a=p.parse_args()
    if a.action=='create':
        create(a.root or DATA,a.db)
        verify(a.db,a.root or DATA)
    elif a.action=='restore':
        if not a.to: p.error('restore requires --to NEW_DIRECTORY')
        restore(a.db,a.to)
    else:
        verify(a.db,a.root)
