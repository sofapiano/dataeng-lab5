"""Reduce-фаза для Kubernetes: собирает частичные частоты всех map-подов,
суммирует (shuffle по zlib.crc32, как в ДЗ №3), пишет итоги и сверяет с эталоном.

Запуск:
    python src/mapreduce/k8s_reduce.py --top 10
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import sys
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from math import comb
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT / "src"))

from botocore.exceptions import ClientError                  # noqa: E402

from common.config import load_settings                      # noqa: E402
from common.mempeak import PeakMemory, report_peak            # noqa: E402
from common.s3 import make_s3_client                         # noqa: E402
from mapreduce.mapper import MAX_K, partition_of             # noqa: E402
from mapreduce.reader import plan_chunks                     # noqa: E402
from mapreduce.reducer import reduce_partition               # noqa: E402

K_COLUMNS = {1: ["skill"], 2: ["skill1", "skill2"], 3: ["skill1", "skill2", "skill3"]}


def log(msg=""):
    print(msg, flush=True)


def parse_csv(text: str) -> list[list[str]]:
    return list(csv.reader(io.StringIO(text, newline="")))[1:]


def get_text(client, bucket, key) -> str | None:
    try:
        return client.get_object(Bucket=bucket, Key=key)["Body"].read().decode("utf-8")
    except ClientError as e:
        if e.response["Error"]["Code"] in ("NoSuchKey", "404"):
            return None
        raise


def sorted_items(counts: dict) -> list:
    return sorted(counts.items(), key=lambda kv: (-kv[1], kv[0]))


def main(argv=None) -> int:
    settings = load_settings()
    p = argparse.ArgumentParser(description="Reduce-фаза + сверка с ДЗ №3")
    p.add_argument("--parts-prefix", default="results/k8s/parts")
    p.add_argument("--out-prefix", default="results/k8s/mr")
    p.add_argument("--chunk-size-mb", type=int, default=settings.chunk_size_mb)
    p.add_argument("--reducers", type=int, default=settings.reducers)
    p.add_argument("--expected-parts", type=int, default=None)
    p.add_argument("--top", type=int, default=10)
    p.add_argument("--reference-dir", default=str(REPO_ROOT / "reference"))
    args = p.parse_args(argv)

    client = make_s3_client(settings)
    bucket = settings.s3_bucket
    size = client.head_object(Bucket=bucket, Key=settings.input_object)["ContentLength"]
    expected = args.expected_parts or len(plan_chunks(size, args.chunk_size_mb * 1024 * 1024))

    peak = PeakMemory()
    peak.start()
    t0 = time.perf_counter()

    log("=" * 72)
    log(f"REDUCE-ПОД: ожидаю {expected} частей в s3://{bucket}/{args.parts_prefix}/")
    log("=" * 72)

    shuffle = {(k, r): [] for k in range(1, MAX_K + 1) for r in range(args.reducers)}
    hist: Counter = Counter()
    totals = Counter()
    peaks = []
    missing = []

    for i in range(expected):
        base = f"{args.parts_prefix}/part-{i:02d}"
        texts = {k: get_text(client, bucket, f"{base}/k{k}.csv") for k in range(1, MAX_K + 1)}
        if any(t is None for t in texts.values()):
            missing.append(i)
            continue
        for k, text in texts.items():
            tmp = {r: {} for r in range(args.reducers)}
            for row in parse_csv(text):
                combo, cnt = tuple(row[:-1]), int(row[-1])
                tmp[partition_of(combo, args.reducers)][combo] = cnt
            for r in range(args.reducers):
                shuffle[(k, r)].append(tmp[r])
        h = get_text(client, bucket, f"{base}/hist.csv")
        if h:
            for n, v in parse_csv(h):
                hist[int(n)] += int(v)
        m = get_text(client, bucket, f"{base}/meta.json")
        if m:
            meta = json.loads(m)
            for f in ("rows", "bad_rows", "matched", "with_skills"):
                totals[f] += meta[f]
            peaks.append(meta.get("memory", {}).get("P_mib", 0))
        log(f"  [OK] часть {i:02d} загружена")

    if missing:
        log(f"[ОШИБКА] нет частей с индексами {missing}. Досчитай map-поды и повтори.")
        return 2

    reduced = {k: {} for k in range(1, MAX_K + 1)}
    with ThreadPoolExecutor(max_workers=args.reducers) as ex:
        futures = [ex.submit(reduce_partition, (k, r, parts))
                   for (k, r), parts in shuffle.items()]
        for fut in futures:
            k, r, counts = fut.result()
            overlap = reduced[k].keys() & counts.keys()
            if overlap:
                raise RuntimeError(f"пересечение ключей между редьюсерами k={k}")
            reduced[k].update(counts)
            log(f"  редьюсер {r} (k={k}): {len(counts)} ключей")

    log("")
    log("КОНТРОЛЬ РАЗБОРА CSV (сумма по всем частям):")
    log(f"  строк {totals['rows']}, битых {totals['bad_rows']}, "
        f"вакансий варианта {totals['matched']}, с навыками {totals['with_skills']}")
    log("")
    log("ЧИСЛО КЛЮЧЕЙ И СВЕРКА С C(n,k) ПО ГИСТОГРАММЕ:")
    ok_comb = True
    for k in range(1, MAX_K + 1):
        exp = sum(comb(n, k) * v for n, v in hist.items() if n >= k)
        act = sum(reduced[k].values())
        ok_comb &= exp == act
        log(f"  k={k}: уникальных {len(reduced[k])}, вхождений {act}, ожидается {exp}")
    log(f"  совпадение с C(n,k): {'ДА' if ok_comb else 'НЕТ'}")

    out_dir = Path(settings.output_dir) / "k8s_mr"
    out_dir.mkdir(parents=True, exist_ok=True)
    log("")
    log(f"ТОП-{args.top}:")
    for k in range(1, MAX_K + 1):
        items = sorted_items(reduced[k])
        body = io.StringIO(newline="")
        w = csv.writer(body)
        w.writerow(K_COLUMNS[k] + ["count"])
        for combo, cnt in items:
            w.writerow([*combo, cnt])
        data = body.getvalue().encode("utf-8")
        path = out_dir / f"skills_k{k}.csv"
        path.write_bytes(data)
        client.put_object(Bucket=bucket, Key=f"{args.out_prefix}/skills_k{k}.csv",
                          Body=data, ContentType="text/csv")
        log(f"  k={k}:")
        for combo, cnt in items[: args.top]:
            log(f"    {' + '.join(combo):<60} {cnt:>6}")
        log(f"  [OK] s3://{bucket}/{args.out_prefix}/skills_k{k}.csv")

    log("")
    log("=" * 72)
    log("СВЕРКА С ЭТАЛОНОМ ДЗ №3")
    log("=" * 72)
    all_ok = True
    ref_dir = Path(args.reference_dir)
    for k in range(1, MAX_K + 1):
        ref_path = ref_dir / f"skills_k{k}.csv"
        if not ref_path.is_file():
            log(f"  k={k}: эталон {ref_path} не найден — пропущено")
            continue
        ref = {tuple(r[:-1]): int(r[-1]) for r in parse_csv(ref_path.read_text(encoding="utf-8"))}
        got = reduced[k]
        only_ref = ref.keys() - got.keys()
        only_got = got.keys() - ref.keys()
        diff = [key for key in ref.keys() & got.keys() if ref[key] != got[key]]
        top_ref = sorted_items(ref)[: args.top]
        top_got = sorted_items(got)[: args.top]
        ok = not only_ref and not only_got and not diff and top_ref == top_got
        all_ok &= ok
        log(f"  k={k}: эталон {len(ref)} ключей, кластер {len(got)}; "
            f"только в эталоне {len(only_ref)}, только в кластере {len(only_got)}, "
            f"разные частоты {len(diff)}; топ-{args.top} совпал: {'ДА' if top_ref == top_got else 'НЕТ'}")
        log(f"  ВЕРДИКТ k={k}: {'СОВПАЛО' if ok else 'РАСХОЖДЕНИЕ'}")

    peak.stop()
    log("")
    mem = report_peak(peak.peak, log=log)
    log(f"  максимальный P среди map-подов: {max(peaks) if peaks else 0} MiB")
    log(f"ВРЕМЯ REDUCE: {time.perf_counter() - t0:.2f} с")
    log(f"ИТОГ: {'ВСЁ СОВПАЛО С ДЗ №3' if all_ok and ok_comb else 'ЕСТЬ РАСХОЖДЕНИЯ'}")
    return 0 if (all_ok and ok_comb) else 1


if __name__ == "__main__":
    raise SystemExit(main())