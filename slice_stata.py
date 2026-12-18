#!/usr/bin/env python3
"""Download a time window of the MIT Stata Center rosbag from Google Drive via HTTP Range
and write a new compressed ROS1 bag containing only messages in [T0, T1].

Only standard library + requests + rosbags (+ lz4 if needed) are used.
"""
import os
import sys
import json
import time
import struct
import bz2
import math
import hashlib
import concurrent.futures
import requests
from collections import Counter
from pathlib import Path

try:
    import lz4.frame as lz4frame
except Exception:
    lz4frame = None

from rosbags.rosbag1 import Writer

DRIVE_ID = os.environ.get('DRIVE_ID', '1v8NXTWCKO3xxQ73aERFHGUQbVyR2DEiW')
URL = f'https://drive.usercontent.google.com/download?id={DRIVE_ID}&export=download&confirm=t'
UA = {'User-Agent': 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/120.0 Safari/537.36'}

# GT part2 first timestamp = 1335965227.896298 s. Longest corridor segment starts at GT+1215 s (90 s long).
GT_START = float(os.environ.get('GT_START', '1335965227.896298'))
REL_T0 = float(os.environ.get('REL_T0', '1210.0'))
REL_T1 = float(os.environ.get('REL_T1', '1310.0'))
T0 = GT_START + REL_T0
T1 = GT_START + REL_T1
MARGIN = float(os.environ.get('MARGIN', '0.10'))
T0_SEL = T0 - MARGIN
T1_SEL = T1 + MARGIN

WORK = Path(os.environ.get('WORK', 'work'))
OUT = Path(os.environ.get('OUT', 'stata_corridor_100s_full.bag'))
INDEX_BIN = WORK / 'index.bin'
WINDOW_BIN = WORK / 'window_chunks.bin'
THREADS = int(os.environ.get('THREADS', '16'))
BLOCK = int(os.environ.get('BLOCK_MB', '16')) * 1024 * 1024
KEEP_TOPICS = set(x.strip() for x in os.environ.get('KEEP_TOPICS', '').split(',') if x.strip())


def log(*a):
    print(*a, flush=True)


def norm_msgtype(t):
    """rosbags >=0.10 expects pkg/msg/Type; ROS1 bags store pkg/Type."""
    t = (t or '').strip()
    if '/msg/' in t:
        return t
    parts = t.split('/')
    if len(parts) == 2:
        return parts[0] + '/msg/' + parts[1]
    return t


def parse_fields(buf):
    fields = {}
    p = 0
    n = len(buf)
    while p + 4 <= n:
        fl = struct.unpack_from('<I', buf, p)[0]
        p += 4
        if p + fl > n:
            break
        fb = buf[p:p + fl]
        p += fl
        if b'=' in fb:
            k, v = fb.split(b'=', 1)
            fields[k.decode('latin1', 'ignore')] = v
        else:
            fields[fb.decode('latin1', 'ignore')] = b''
    return fields


def iter_records(buf, off=0):
    n = len(buf)
    while off + 8 <= n:
        hl = struct.unpack_from('<I', buf, off)[0]
        if off + 4 + hl + 4 > n:
            break
        hdr = buf[off + 4:off + 4 + hl]
        dl = struct.unpack_from('<I', buf, off + 4 + hl)[0]
        ds = off + 4 + hl + 4
        if ds + dl > n:
            break
        yield parse_fields(hdr), buf[ds:ds + dl]
        off = ds + dl


def read_record_fp(f):
    b = f.read(4)
    if len(b) < 4:
        return None
    hl = struct.unpack('<I', b)[0]
    hdr = f.read(hl)
    if len(hdr) < hl:
        return None
    b = f.read(4)
    if len(b) < 4:
        return None
    dl = struct.unpack('<I', b)[0]
    data = f.read(dl)
    if len(data) < dl:
        return None
    return parse_fields(hdr), data


def get_range(a, b, tmo=120, tries=8):
    last = None
    for k in range(tries):
        try:
            r = requests.get(URL, headers={**UA, 'Range': f'bytes={a}-{b}'}, timeout=tmo)
            if r.status_code == 206:
                if len(r.content) == (b - a + 1):
                    return r.content
                last = f'short {len(r.content)} != {b-a+1}'
            else:
                last = f'status {r.status_code}'
        except Exception as e:
            last = repr(e)
        log(f'  retry range {a}-{b} attempt {k+1}: {last}')
        time.sleep(min(30, 2 + k * 2))
    raise RuntimeError(f'range failed {a}-{b}: {last}')


def download_parallel(url_headers, start, end, out_path):
    """Download byte range [start, end] (inclusive) to out_path using threads and pwrite."""
    total = end - start + 1
    blocks = []
    pos = start
    while pos <= end:
        e = min(end, pos + BLOCK - 1)
        blocks.append((pos, e, pos - start))
        pos = e + 1
    log(f'download {total/1e6:.1f} MB in {len(blocks)} blocks x {BLOCK//1048576} MB, threads={THREADS}')
    fd = os.open(out_path, os.O_CREAT | os.O_RDWR | os.O_TRUNC, 0o644)
    os.ftruncate(fd, total)
    done = 0
    t0 = time.time()
    try:
        def work(bl):
            a, b, off = bl
            data = get_range(a, b, tmo=180, tries=8)
            os.pwrite(fd, data, off)
            return len(data)
        with concurrent.futures.ThreadPoolExecutor(max_workers=THREADS) as ex:
            futs = [ex.submit(work, bl) for bl in blocks]
            for fut in concurrent.futures.as_completed(futs):
                done += fut.result()
                if done % (64 * 1024 * 1024) < BLOCK or done == total:
                    dt = max(1e-6, time.time() - t0)
                    log(f'  downloaded {done/1e6:.1f}/{total/1e6:.1f} MB ({done/dt/1e6:.1f} MB/s)')
    finally:
        os.close(fd)
    log(f'download done: {total/1e6:.1f} MB in {time.time()-t0:.1f}s')


def main():
    WORK.mkdir(parents=True, exist_ok=True)
    log(f'bag id={DRIVE_ID} window abs=[{T0:.3f},{T1:.3f}] rel=[{REL_T0},{REL_T1}]')

    # 1) total size + header
    r = requests.get(URL, headers={**UA, 'Range': 'bytes=0-0'}, timeout=60)
    if r.status_code != 206:
        log('WARN first request status', r.status_code, r.text[:200])
        r = requests.get(URL, headers=UA, timeout=120, stream=True)
        log('headers', dict(r.headers))
        r.close()
        raise SystemExit('Range not supported or blocked')
    total = int(r.headers['content-range'].split('/')[-1])
    log('total size', total, f'({total/1e9:.2f} GB)')
    head = get_range(0, 16383, tmo=90)
    o = 13
    hl = struct.unpack_from('<I', head, o)[0]
    hdr = head[o + 4:o + 4 + hl]
    f = parse_fields(hdr)
    index_pos = struct.unpack('<Q', f['index_pos'][:8])[0]
    conn_count = struct.unpack('<I', f['conn_count'][:4])[0]
    chunk_count = struct.unpack('<I', f['chunk_count'][:4])[0]
    log(f'bag header: index_pos={index_pos} conn_count={conn_count} chunk_count={chunk_count}')

    # 2) fetch index section
    index_len = total - index_pos
    if not INDEX_BIN.exists() or INDEX_BIN.stat().st_size != index_len:
        log(f'fetch index {index_len/1e6:.2f} MB ...')
        # download index in parallel blocks directly to file
        download_parallel(None, index_pos, total - 1, str(INDEX_BIN))
    else:
        log('reuse existing index.bin')
    idx = INDEX_BIN.read_bytes()

    # 3) parse index: connections + chunk infos
    conns = {}
    chunks = []
    for fields, data in iter_records(idx):
        op = fields.get('op', b'\0')[0]
        if op == 7:
            conn = struct.unpack('<I', fields['conn'])[0]
            topic = fields['topic'].decode('utf-8', 'ignore').split('\0')[0]
            meta = parse_fields(data)

            def mstr(k):
                v = meta.get(k, b'')
                if isinstance(v, str):
                    return v
                return v.decode('utf-8', 'ignore').rstrip('\0')

            conns[conn] = {
                'topic': topic,
                'type': mstr('type'),
                'md5sum': mstr('md5sum'),
                'message_definition': mstr('message_definition'),
                'callerid': mstr('callerid'),
                'latching': mstr('latching') or '0',
            }
        elif op == 6:
            cp = struct.unpack('<Q', fields['chunk_pos'])[0]
            st = struct.unpack('<II', fields['start_time'][:8])
            en = struct.unpack('<II', fields['end_time'][:8])
            cnt = struct.unpack('<I', fields['count'])[0]
            chunks.append((cp, st[0] + st[1] * 1e-9, en[0] + en[1] * 1e-9, cnt))
    chunks.sort(key=lambda x: x[0])
    log(f'index parsed: {len(conns)} connections, {len(chunks)} chunks')
    for cid in sorted(conns):
        log(f'  conn {cid}: {conns[cid]["topic"]}  [{conns[cid]["type"]}]  latching={conns[cid]["latching"]}')
    if not chunks:
        raise SystemExit('no chunks in index')
    log(f'bag time range: {chunks[0][1]:.3f} .. {chunks[-1][2]:.3f}  dur={chunks[-1][2]-chunks[0][1]:.1f}s')

    # 4) select chunks
    sel = [i for i, c in enumerate(chunks) if c[2] >= T0_SEL and c[1] <= T1_SEL]
    if not sel:
        raise SystemExit('no chunks intersect window!')
    i0, i1 = sel[0], sel[-1]
    start_byte = chunks[i0][0]
    end_byte_excl = chunks[i1 + 1][0] if i1 + 1 < len(chunks) else index_pos
    log(f'selected chunks {i0}..{i1} ({len(sel)} chunks), byte span {start_byte}..{end_byte_excl} = {(end_byte_excl-start_byte)/1e6:.1f} MB')
    log(f'selected chunk time range: {chunks[i0][1]:.3f} .. {chunks[i1][2]:.3f}')

    # 5) download byte span
    if not WINDOW_BIN.exists() or WINDOW_BIN.stat().st_size != (end_byte_excl - start_byte):
        download_parallel(None, start_byte, end_byte_excl - 1, str(WINDOW_BIN))
    else:
        log('reuse existing window_chunks.bin')

    # map original connections -> writer connections (one per topic)
    w = Writer(OUT)
    w.set_compression(Writer.CompressionFormat.BZ2)
    w.open()
    topic_to_wconn = {}
    orig_to_wconn = {}
    for cid in sorted(conns):
        c = conns[cid]
        topic = c['topic']
        if KEEP_TOPICS and topic not in KEEP_TOPICS:
            continue
        if topic not in topic_to_wconn:
            kwargs = dict(msgdef=c['message_definition'], md5sum=c['md5sum'])
            if c['callerid']:
                kwargs['callerid'] = c['callerid']
            try:
                lat = int(c['latching'])
            except Exception:
                lat = 0
            kwargs['latching'] = lat
            try:
                wc = w.add_connection(topic, norm_msgtype(c['type']), **kwargs)
            except Exception as e:
                log(f'WARN add_connection {topic} failed: {e!r}; retry without callerid')
                wc = w.add_connection(topic, norm_msgtype(c['type']), msgdef=c['message_definition'], md5sum=c['md5sum'])
            topic_to_wconn[topic] = wc
        orig_to_wconn[cid] = topic_to_wconn[topic]

    counts = Counter()
    unknown_conn = set()
    n_msgs = 0
    t_start = time.time()
    n_chunks_done = 0
    with open(WINDOW_BIN, 'rb') as fp:
        while True:
            rec = read_record_fp(fp)
            if rec is None:
                break
            fields, data = rec
            op = fields.get('op', b'\0')[0]
            if op != 5:
                continue
            comp = fields.get('compression', b'none').split(b'\0')[0].decode('latin1', 'ignore') or 'none'
            if comp == 'bz2':
                raw = bz2.decompress(data)
            elif comp == 'lz4':
                if lz4frame is None:
                    raise SystemExit('lz4 chunk but no lz4 module')
                raw = lz4frame.decompress(data)
            elif comp in ('none', ''):
                raw = data
            else:
                raise SystemExit(f'unsupported compression {comp}')
            for mf, mdata in iter_records(raw):
                mop = mf.get('op', b'\0')[0]
                if mop == 2:
                    conn = struct.unpack('<I', mf['conn'])[0]
                    sec, nsec = struct.unpack('<II', mf['time'][:8])
                    t = sec + nsec * 1e-9
                    if T0 <= t <= T1:
                        if KEEP_TOPICS and conns.get(conn, {}).get('topic', '') not in KEEP_TOPICS:
                            continue
                        wc = orig_to_wconn.get(conn)
                        if wc is None:
                            unknown_conn.add(conn)
                            continue
                        w.write(wc, int(round(t * 1e9)), mdata)
                        counts[conns[conn]['topic']] += 1
                        n_msgs += 1
                elif mop == 7:
                    # connection record repeated in chunk; ignore
                    pass
            n_chunks_done += 1
            if n_chunks_done % 200 == 0:
                log(f'  parsed {n_chunks_done}/{len(sel)} chunks, written {n_msgs} msgs ...')
    w.close()
    log(f'written {n_msgs} messages to {OUT} ({OUT.stat().st_size/1e6:.1f} MB) in {time.time()-t_start:.1f}s')
    for topic, n in counts.most_common():
        log(f'  {topic}: {n}')
    if unknown_conn:
        log('WARNING unknown conn ids:', sorted(unknown_conn))
    summary = {
        'drive_id': DRIVE_ID,
        'window_abs': [T0, T1],
        'window_rel_gt': [REL_T0, REL_T1],
        'gt_start': GT_START,
        'output': str(OUT),
        'output_bytes': OUT.stat().st_size,
        'output_sha256': hashlib.sha256(OUT.read_bytes()).hexdigest() if OUT.stat().st_size < 3_500_000_000 else None,
        'messages': n_msgs,
        'counts': dict(counts),
        'selected_chunks': len(sel),
        'all_chunks': len(chunks),
        'connections': conns,
    }
    Path('bag_summary.json').write_text(json.dumps(summary, indent=2, default=str))
    if n_msgs == 0:
        raise SystemExit('ERROR: 0 messages written')
    if OUT.stat().st_size > 2_000_000_000:
        log('WARNING output > 2GB; workflow should split for release')


if __name__ == '__main__':
    main()
