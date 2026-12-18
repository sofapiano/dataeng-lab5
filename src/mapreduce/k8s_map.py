"""Map-фаза для Kubernetes: один под = один чанк объекта в S3.

Номер чанка берётся из JOB_COMPLETION_INDEX (Indexed Job) или из --index.
Результат — частичные частоты в s3://<bucket>/results/k8s/parts/part-XX/.

Запуск:
    python src/mapreduce/k8s_map.py                 # индекс из окружения
    python src/mapreduce/k8s_map.py --index 0       # явно
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import os
import sys
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT / "src"))

from common.config import load_settings                      # noqa: E402
from common.mempeak import PeakMemory, report_peak            # noqa: E402
from common.s3 import make_s3_client                         # noqa: E402
from common.variant import VARIANT                           # noqa: E402
from mapreduce.mapper import MAX_K, NEEDED_COLUMNS, ChunkTask, map_chunk  # noqa: E402
from mapreduce.reader import plan_chunks, read_range         # noqa: E402

K_COLUMNS = {1: ["skill"], 2: ["skill1", "skill2"], 3: ["skill1", "skill2", "skill3"]}


def log(msg=""):
    print(msg, flush=True)


def csv_bytes(header: list[str], rows: list[list]) -> bytes:
    buf = io.StringIO(newline="")
    w = csv.writer(buf)
    w.writerow(header)
    w.writerows(rows)
    return buf.getvalue().encode("utf-8")


def main(argv=None) -> int:
    settings = load_settings()
    p = argparse.ArgumentParser(description="Map-фаза: один чанк")
    p.add_argument("--index", type=int, default=None)
    p.add_argument("--chunk-size-mb", type=int, default=settings.chunk_size_mb)
    p.add_argument("--reducers", type=int, default=settings.reducers)
    p.add_argument("--parts-prefix", default="results/k8s/parts")
    p.add_argument("--fail-mode", choices=["none", "exception", "exit"], default="none")
    args = p.parse_args(argv)

    index = args.index if args.index is not None else int(os.environ.get("JOB_COMPLETION_INDEX", "0"))
    client = make_s3_client(settings)
    bucket, key = settings.s3_bucket, settings.input_object
    size = client.head_object(Bucket=bucket, Key=key)["ContentLength"]
    chunks = plan_chunks(size, args.chunk_size_mb * 1024 * 1024)
    if not 0 <= index < len(chunks):
        log(f"[ОШИБКА] индекс {index} вне диапазона 0..{len(chunks) - 1}")
        return 2
    chunk = chunks[index]

    head = read_range(client, bucket, key, 0, 4095)
    header = next(csv.reader([head.split(b"\n", 1)[0].decode("utf-8")]))
    columns = {name: header.index(name) for name in NEEDED_COLUMNS}

    log("=" * 72)
    log(f"MAP-ПОД: вариант {VARIANT['number']} — {VARIANT['title']}")
    log(f"  объект      : s3://{bucket}/{key} ({size} байт)")
    log(f"  чанк        : {index} из {len(chunks)}, размер чанка {args.chunk_size_mb} МБ")
    log(f"  диапазон    : [{chunk.start}..{chunk.end}] ({chunk.nbytes} байт)")
    log(f"  редьюсеров  : {args.reducers}")
    log(f"  JOB_COMPLETION_INDEX={os.environ.get('JOB_COMPLETION_INDEX', '(нет)')}")
    log("=" * 72)

    peak = PeakMemory()
    peak.start()
    log(f"  читаю чанк {index} Range-запросом...")
    t0 = time.perf_counter()
    task = ChunkTask(chunk=chunk, size=size, columns=columns,
                     reducers=args.reducers, settings=settings, fail_mode=args.fail_mode)
    res = map_chunk(task)
    elapsed = time.perf_counter() - t0
    peak.stop()

    log(f"  прочитано и посчитано за {elapsed:.2f} с")
    log(f"  строк {res.rows}, битых {res.bad_rows}, вакансий варианта {res.matched}, "
        f"с навыками {res.with_skills}")

    prefix = f"{args.parts_prefix}/part-{index:02d}"
    for k in range(1, MAX_K + 1):
        rows = []
        for r in range(args.reducers):
            for combo, cnt in res.counts[k][r].items():
                rows.append([*combo, cnt])
        rows.sort(key=lambda row: (-row[-1], tuple(row[:-1])))
        client.put_object(Bucket=bucket, Key=f"{prefix}/k{k}.csv",
                          Body=csv_bytes(K_COLUMNS[k] + ["count"], rows), ContentType="text/csv")
        log(f"  [OK] s3://{bucket}/{prefix}/k{k}.csv ({len(rows)} ключей)")

    hist_rows = [[n, v] for n, v in sorted(res.skill_hist.items())]
    client.put_object(Bucket=bucket, Key=f"{prefix}/hist.csv",
                      Body=csv_bytes(["skills_per_vacancy", "vacancies"], hist_rows))

    log("")
    mem = report_peak(peak.peak, log=log)
    meta = {
        "index": index, "chunk_start": chunk.start, "chunk_end": chunk.end,
        "chunk_nbytes": chunk.nbytes, "chunk_size_mb": args.chunk_size_mb,
        "reducers": args.reducers, "rows": res.rows, "bad_rows": res.bad_rows,
        "matched": res.matched, "with_skills": res.with_skills,
        "elapsed_s": round(elapsed, 3), "memory": mem,
    }
    client.put_object(Bucket=bucket, Key=f"{prefix}/meta.json",
                      Body=json.dumps(meta, ensure_ascii=False, indent=2).encode("utf-8"))
    log(f"  [OK] s3://{bucket}/{prefix}/meta.json")
    log(f"ИТОГ MAP-ПОДА {index}: OK, {elapsed:.2f} с, P={mem['P_mib']} MiB")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())