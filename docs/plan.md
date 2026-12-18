# Шаг 1. Кластер (10 минут)

```powershell
minikube start --driver=docker --cpus=2 --memory=2800 --addons=metrics-server
kubectl create namespace lab5
kubectl create namespace storage
kubectl create namespace lab5-quota
kubectl config set-context --current --namespace=lab5
kubectl get nodes
kubectl describe node minikube | Select-String -Context 0,10 "Allocatable"
```

Выпиши из последней команды два числа: `cpu` (будет `2`) и `memory` (примерно `2700Mi`), а также блок `Allocated resources` внизу — сколько уже занято запросами. Это понадобится в шаге 7 для арифметики вытеснения.

🔁 Напоминание, которое будет повторяться: **request — бронь места для планировщика, limit — стена, за которой убивают.** Память несжимаема (превысил → OOMKilled), процессор сжимаем (превысил → просто медленнее).

---

# Шаг 2. Файлы проекта

Создай дерево:

```
dataeng-lab5/
├── Dockerfile  requirements.txt  .dockerignore  .gitignore
├── src/common/        (копия из ДЗ №3 + новый mempeak.py)
├── src/mapreduce/     (reader.py, mapper.py, reducer.py, __init__.py из ДЗ №3 + 2 новых)
├── reference/         (эталонные CSV из ДЗ №3)
├── k8s/               (манифесты)
├── scripts/           (setup_storage.py, upload_dataset.py, collect_logs.ps1)
└── logs/  screenshots/
```

Сначала переносим готовый код и эталоны (поправь путь к ДЗ №3, если он другой):

```powershell
$lab3 = "D:\VSCode-projects\data-eng\dataeng_lab3"
New-Item -ItemType Directory -Force src\mapreduce, reference, k8s, scripts, logs, screenshots | Out-Null
Copy-Item "$lab3\src\common" -Destination "src\" -Recurse -Force
Copy-Item "$lab3\src\mapreduce\reader.py","$lab3\src\mapreduce\mapper.py","$lab3\src\mapreduce\reducer.py","$lab3\src\mapreduce\__init__.py" -Destination "src\mapreduce\"
Copy-Item "$lab3\data\results\mr\skills_k1.csv","$lab3\data\results\mr\skills_k2.csv","$lab3\data\results\mr\skills_k3.csv" -Destination "reference\"
Remove-Item src\common\duckdb.py -ErrorAction SilentlyContinue
```

**Логику `mapper.py`, `reader.py`, `reducer.py`, `variant.py` мы не меняем ни на строчку.** Это и есть гарантия, что топ-10 совпадёт: считается тем же кодом, просто в других процессах.

### 2.1. `requirements.txt`

```
boto3>=1.35,<2.0
```

### 2.2. `Dockerfile`

```dockerfile
FROM python:3.14-slim

# PYTHONUNBUFFERED — иначе kubectl logs будет пустым до самого конца,
# а при OOMKilled мы не увидим вообще ничего.
# PYTHONUTF8 — в данных кириллица, в slim-образе локаль POSIX.
ENV PYTHONUNBUFFERED=1 \
    PYTHONUTF8=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY src/ ./src/
COPY reference/ ./reference/

ENTRYPOINT ["python"]
```

### 2.3. `.dockerignore` и `.gitignore`

```
# .dockerignore
.git
data
logs
screenshots
k8s
scripts
**/__pycache__
```

```
# .gitignore
data/
**/__pycache__/
*.pyc
configs/pipeline.env
```

Датасет (808 МБ) в git не попадает, а вот `reference/*.csv` (22 КБ + 372 КБ + 2,5 МБ) — попадают обязательно, они доказывают совпадение.

### 2.4. `src/common/mempeak.py` — замер пика без внешних библиотек

```python
"""Замер пика памяти внутри контейнера. Только стандартная библиотека.

Три независимые оценки:
  * cgroup peak   — пик глазами ядра (именно с ним сравнивается OOM-killer);
  * sampled       — максимум мгновенных значений memory.current (шаг 50 мс);
  * process rss   — resource.getrusage(RUSAGE_SELF).ru_maxrss.

В cgroup v2 пик доступен с Linux 5.19 (memory.peak), в v1 — memory.max_usage_in_bytes.
"""

from __future__ import annotations

import threading
from pathlib import Path

try:
    import resource  # только Linux/macOS; на Windows модуля нет
except ImportError:
    resource = None

_CG_CURRENT = ("/sys/fs/cgroup/memory.current",
               "/sys/fs/cgroup/memory/memory.usage_in_bytes")
_CG_PEAK = ("/sys/fs/cgroup/memory.peak",
            "/sys/fs/cgroup/memory/memory.max_usage_in_bytes")


def _read_int(paths) -> int | None:
    for p in paths:
        try:
            return int(Path(p).read_text().strip())
        except (OSError, ValueError):
            continue
    return None


class PeakMemory(threading.Thread):
    """Фоновый сэмплер memory.current, помнит максимум."""

    def __init__(self, interval: float = 0.05):
        super().__init__(daemon=True)
        self.interval = interval
        self.peak = 0
        self._done = threading.Event()

    def run(self):
        while not self._done.is_set():
            cur = _read_int(_CG_CURRENT)
            if cur:
                self.peak = max(self.peak, cur)
            self._done.wait(self.interval)

    def stop(self):
        self._done.set()
        self.join(timeout=2)


def suggest_limits(p_mib: float) -> tuple[int, int]:
    """limit = ceil(1.25*P до 64Mi), request = ceil(0.7*P до 32Mi)."""
    limit = int(-(-p_mib * 1.25 // 64) * 64)
    request = int(-(-p_mib * 0.7 // 32) * 32)
    return max(limit, 64), max(request, 32)


def report_peak(sampled_bytes: int = 0, log=print) -> dict:
    out = {}
    cg = _read_int(_CG_PEAK)
    if cg is not None:
        out["cgroup_peak_mib"] = round(cg / 2**20, 1)
    if sampled_bytes:
        out["sampled_mib"] = round(sampled_bytes / 2**20, 1)
    if resource is not None:
        out["rss_mib"] = round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 1)
    p = max(out.values()) if out else 0.0
    out["P_mib"] = round(p, 1)
    log("  ЗАМЕР ПАМЯТИ:")
    for k, v in out.items():
        log(f"    {k:<18} {v}")
    limit, request = suggest_limits(p)
    log(f"  ФОРМУЛА: limit=ceil(1.25*P до 64Mi)={limit}Mi, "
        f"request=ceil(0.7*P до 32Mi)={request}Mi")
    out["suggested_limit_mi"] = limit
    out["suggested_request_mi"] = request
    return out
```

### 2.5. `src/mapreduce/k8s_map.py` — один под считает один чанк

```python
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
```

### 2.6. `src/mapreduce/k8s_reduce.py` — сборка, топ-10, сверка с ДЗ №3

```python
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
```

### 2.7. `scripts/setup_storage.py` и `scripts/upload_dataset.py`

Запускаются **с твоего ноутбука** через port-forward, поэтому endpoint по умолчанию localhost.

```python
"""scripts/setup_storage.py — создать бакет и показать список."""
import os
import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

ENDPOINT = os.environ.get("S3_ENDPOINT", "http://localhost:9000")
BUCKET = os.environ.get("S3_BUCKET", "hh-lake")
s3 = boto3.client("s3", endpoint_url=ENDPOINT,
                  aws_access_key_id=os.environ.get("S3_ACCESS_KEY", "rustfsadmin"),
                  aws_secret_access_key=os.environ.get("S3_SECRET_KEY", "rustfsadmin"),
                  region_name="us-east-1",
                  config=Config(signature_version="s3v4", s3={"addressing_style": "path"}))
try:
    s3.head_bucket(Bucket=BUCKET)
    print(f"бакет {BUCKET} уже есть")
except ClientError:
    s3.create_bucket(Bucket=BUCKET)
    print(f"бакет {BUCKET} создан")
print("бакеты:", [b["Name"] for b in s3.list_buckets()["Buckets"]])
```

```python
"""scripts/upload_dataset.py — загрузить CSV в RustFS внутри кластера и сверить размер.

    python scripts/upload_dataset.py --file D:\...\it_vacancies_2024.csv
    python scripts/upload_dataset.py --file ... --verify
"""
import argparse
import os
import time
from pathlib import Path

import boto3
from boto3.s3.transfer import TransferConfig
from botocore.config import Config

MB = 1024 * 1024
p = argparse.ArgumentParser()
p.add_argument("--file", required=True)
p.add_argument("--key", default="raw/it_vacancies_2024.csv")
p.add_argument("--verify", action="store_true")
a = p.parse_args()

bucket = os.environ.get("S3_BUCKET", "hh-lake")
s3 = boto3.client("s3", endpoint_url=os.environ.get("S3_ENDPOINT", "http://localhost:9000"),
                  aws_access_key_id=os.environ.get("S3_ACCESS_KEY", "rustfsadmin"),
                  aws_secret_access_key=os.environ.get("S3_SECRET_KEY", "rustfsadmin"),
                  region_name="us-east-1",
                  config=Config(signature_version="s3v4", s3={"addressing_style": "path"},
                                retries={"max_attempts": 5, "mode": "standard"},
                                connect_timeout=10, read_timeout=300))
local = Path(a.file)
size = local.stat().st_size
print(f"локальный файл: {local} ({size} байт)")
if not a.verify:
    t0 = time.perf_counter()
    s3.upload_file(str(local), bucket, a.key,
                   Config=TransferConfig(multipart_threshold=32 * MB, multipart_chunksize=32 * MB,
                                         max_concurrency=2))
    print(f"загружено за {time.perf_counter() - t0:.1f} с")
head = s3.head_object(Bucket=bucket, Key=a.key)
print(f"в хранилище: s3://{bucket}/{a.key} ({head['ContentLength']} байт), ETag={head['ETag']}")
print("РАЗМЕР СОВПАЛ" if head["ContentLength"] == size else "РАЗМЕР НЕ СОВПАЛ")
raise SystemExit(0 if head["ContentLength"] == size else 1)
```

---

# Шаг 3. Манифесты

### `k8s/10-rustfs.yaml` — хранилище внутри кластера

```yaml
apiVersion: v1
kind: Secret
metadata: {name: rustfs-creds, namespace: storage}
stringData:
  RUSTFS_ACCESS_KEY: rustfsadmin
  RUSTFS_SECRET_KEY: rustfsadmin
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: rustfs-data, namespace: storage}
spec:
  accessModes: [ReadWriteOnce]
  storageClassName: standard          # стандартный StorageClass minikube
  resources: {requests: {storage: 5Gi}}
---
apiVersion: apps/v1
kind: Deployment
metadata: {name: rustfs, namespace: storage}
spec:
  replicas: 1
  selector: {matchLabels: {app: rustfs}}
  template:
    metadata: {labels: {app: rustfs}}
    spec:
      securityContext: {fsGroup: 10001}
      # Контейнер RustFS работает от uid 10001, а том создаётся от root.
      # Без этого init-контейнера будет permission denied.
      initContainers:
        - name: fix-perms
          image: busybox:1.36
          command: ["sh", "-c", "mkdir -p /data && chown -R 10001:10001 /data"]
          securityContext: {runAsUser: 0}
          volumeMounts: [{name: data, mountPath: /data}]
      containers:
        - name: rustfs
          image: rustfs/rustfs:latest
          imagePullPolicy: IfNotPresent
          ports: [{containerPort: 9000}, {containerPort: 9001}]
          envFrom: [{secretRef: {name: rustfs-creds}}]
          env:
            - {name: RUSTFS_VOLUMES, value: "/data"}          # SNSD: один диск
            - {name: RUSTFS_ADDRESS, value: ":9000"}
            - {name: RUSTFS_CONSOLE_ENABLE, value: "true"}
            - {name: RUSTFS_CONSOLE_ADDRESS, value: ":9001"}
            - {name: RUSTFS_OBS_LOGGER_LEVEL, value: "error"}
          # Для SNSD достаточно /health; /health/ready требует кворума,
          # которого в однодисковом режиме может не быть — не рискуем.
          livenessProbe:
            httpGet: {path: /health, port: 9000}
            initialDelaySeconds: 30
            periodSeconds: 10
          readinessProbe:
            httpGet: {path: /health, port: 9000}
            initialDelaySeconds: 10
            periodSeconds: 5
          resources:
            requests: {cpu: 100m, memory: 256Mi}
            limits: {cpu: "1", memory: 768Mi}
          volumeMounts: [{name: data, mountPath: /data}]
      volumes:
        - name: data
          persistentVolumeClaim: {claimName: rustfs-data}
---
apiVersion: v1
kind: Service
metadata: {name: rustfs, namespace: storage}
spec:
  selector: {app: rustfs}
  ports:
    - {name: s3, port: 9000, targetPort: 9000}
    - {name: console, port: 9001, targetPort: 9001}
```

### `k8s/20-config.yaml` — конфигурация пайплайна для подов

```yaml
apiVersion: v1
kind: ConfigMap
metadata: {name: pipeline-config, namespace: lab5}
data:
  S3_ENDPOINT: "http://rustfs.storage.svc.cluster.local:9000"   # DNS внутри кластера!
  S3_BUCKET: "hh-lake"
  S3_REGION: "us-east-1"
  S3_PREFIX_RESULTS: "results/"
  INPUT_OBJECT: "raw/it_vacancies_2024.csv"
  CHUNK_SIZE_MB: "64"
  REDUCERS: "4"
  WORKERS: "1"
  OUTPUT_DIR: "/app/data/results"
  REPORT_DIR: "/app/reports/output"
---
apiVersion: v1
kind: Secret
metadata: {name: rustfs-creds, namespace: lab5}
stringData:
  S3_ACCESS_KEY: rustfsadmin
  S3_SECRET_KEY: rustfsadmin
```

Secret и ConfigMap живут **в своём namespace**, поэтому ключи дублируются в `storage` и в `lab5` — это не копипаста по недосмотру, это правило изоляции пространств имён. Обязательно напиши это в отчёте, такие мелочи показывают понимание.

### `k8s/30-job-oom.yaml` — специально убиваем по памяти

```yaml
apiVersion: batch/v1
kind: Job
metadata: {name: mr-oom, namespace: lab5}
spec:
  backoffLimit: 0            # не перезапускать: нам нужен один убитый под для скриншота
  template:
    spec:
      restartPolicy: Never
      containers:
        - name: mapper
          image: dataeng-mr:v1
          imagePullPolicy: IfNotPresent
          args: ["src/mapreduce/k8s_map.py", "--index", "0"]
          envFrom:
            - configMapRef: {name: pipeline-config}
            - secretRef: {name: rustfs-creds}
          resources:
            requests: {cpu: 200m, memory: 96Mi}
            limits: {cpu: 500m, memory: 96Mi}   # ← заведомо мало: чанк 64 МБ + Python
```

### `k8s/31-job-measure.yaml` — то же, но с щедрым лимитом и замером

Тот же файл, но: `name: mr-measure`, `requests: {cpu: 200m, memory: 256Mi}`, `limits: {cpu: "1", memory: 1Gi}`.

### `k8s/32-job-map.yaml` — 13 параллельных частей

```yaml
apiVersion: batch/v1
kind: Job
metadata: {name: mr-map, namespace: lab5}
spec:
  completionMode: Indexed    # Kubernetes раздаёт номерки JOB_COMPLETION_INDEX
  completions: 13            # 847 619 384 Б / 64 МиБ = 13 частей
  parallelism: 3             # по 2 ГБ RAM на узел: больше 3 подов не влезет
  backoffLimit: 2
  template:
    spec:
      restartPolicy: Never
      containers:
        - name: mapper
          image: dataeng-mr:v1
          imagePullPolicy: IfNotPresent
          args: ["src/mapreduce/k8s_map.py"]     # индекс берётся из окружения
          envFrom:
            - configMapRef: {name: pipeline-config}
            - secretRef: {name: rustfs-creds}
          resources:
            requests: {cpu: 300m, memory: 192Mi}   # ← ПОДСТАВЬ из замера
            limits: {cpu: "1", memory: 256Mi}      # ← ПОДСТАВЬ из замера
```

### `k8s/33-job-reduce.yaml`

```yaml
apiVersion: batch/v1
kind: Job
metadata: {name: mr-reduce, namespace: lab5}
spec:
  backoffLimit: 0
  template:
    spec:
      restartPolicy: Never
      containers:
        - name: reducer
          image: dataeng-mr:v1
          imagePullPolicy: IfNotPresent
          args: ["src/mapreduce/k8s_reduce.py", "--top", "10"]
          envFrom:
            - configMapRef: {name: pipeline-config}
            - secretRef: {name: rustfs-creds}
          resources:
            requests: {cpu: 200m, memory: 256Mi}
            limits: {cpu: "1", memory: 768Mi}
```

### `k8s/40-job-bigcpu.yaml` — ожидание при нехватке CPU

Тот же шаблон, что `31-job-measure`, но `name: mr-bigcpu` и `resources: {requests: {cpu: "4", memory: 128Mi}, limits: {cpu: "4", memory: 256Mi}}`. На узле 2 ядра → под永远 Pending.

### `k8s/50-priority.yaml` — приоритеты, наполнители, важная задача

```yaml
apiVersion: scheduling.k8s.io/v1
kind: PriorityClass
metadata: {name: batch-low}
value: 100
globalDefault: false
description: "Фоновые задачи, можно вытеснить"
---
apiVersion: scheduling.k8s.io/v1
kind: PriorityClass
metadata: {name: batch-high}
value: 10000
globalDefault: false
description: "Срочная задача, вытесняет фоновые"
---
apiVersion: apps/v1
kind: Deployment
metadata: {name: filler, namespace: lab5}
spec:
  replicas: 3
  selector: {matchLabels: {app: filler}}
  template:
    metadata: {labels: {app: filler}}
    spec:
      priorityClassName: batch-low
      terminationGracePeriodSeconds: 1
      containers:
        - name: pause
          image: registry.k8s.io/pause:3.9
          resources:
            requests: {cpu: 500m, memory: 16Mi}
            limits: {cpu: 500m, memory: 32Mi}
---
apiVersion: batch/v1
kind: Job
metadata: {name: mr-high, namespace: lab5}
spec:
  backoffLimit: 0
  template:
    spec:
      restartPolicy: Never
      priorityClassName: batch-high
      containers:
        - name: mapper
          image: dataeng-mr:v1
          imagePullPolicy: IfNotPresent
          args: ["src/mapreduce/k8s_map.py", "--index", "1"]
          envFrom:
            - configMapRef: {name: pipeline-config}
            - secretRef: {name: rustfs-creds}
          resources:
            requests: {cpu: "1", memory: 192Mi}
            limits: {cpu: "1", memory: 256Mi}
```

### `k8s/60-quota.yaml` — бюджет отдела и три его нарушения

```yaml
apiVersion: v1
kind: ResourceQuota
metadata: {name: lab5-budget, namespace: lab5-quota}
spec:
  hard:
    requests.cpu: "1"
    limits.cpu: "2"
    requests.memory: 1Gi
    limits.memory: 2Gi
    pods: "4"
    count/jobs.batch: "2"
---
apiVersion: batch/v1
kind: Job
metadata: {name: quota-toobig, namespace: lab5-quota}
spec:
  backoffLimit: 0
  template:
    spec:
      restartPolicy: Never
      containers:
        - name: c
          image: dataeng-mr:v1
          imagePullPolicy: IfNotPresent
          args: ["-c", "print('не должно запуститься')"]
          resources:
            requests: {cpu: 500m, memory: 4Gi}
            limits: {cpu: "1", memory: 4Gi}
---
apiVersion: batch/v1
kind: Job
metadata: {name: quota-parallel, namespace: lab5-quota}
spec:
  completions: 4
  parallelism: 4
  backoffLimit: 0
  template:
    spec:
      restartPolicy: Never
      containers:
        - name: c
          image: dataeng-mr:v1
          imagePullPolicy: IfNotPresent
          args: ["-c", "import time; print('pod running', flush=True); time.sleep(180)"]
          resources:
            requests: {cpu: 400m, memory: 256Mi}
            limits: {cpu: 500m, memory: 512Mi}
---
apiVersion: v1
kind: Pod
metadata: {name: quota-noresources, namespace: lab5-quota}
spec:
  restartPolicy: Never
  containers:
    - name: c
      image: dataeng-mr:v1
      imagePullPolicy: IfNotPresent
      args: ["-c", "print('без requests/limits')"]
```

---

# Шаг 4. Прогон: OOMKilled → пик → лимит (главные баллы)

```powershell
docker build -t dataeng-mr:v1 .
minikube image load dataeng-mr:v1
kubectl apply -f k8s/10-rustfs.yaml
kubectl -n storage get pods,pvc,svc -w      # ждём Running 1/1, Ctrl+C
```

Дождись Running и **сделай скриншот** `kubectl -n storage get pods,pvc,svc`. Если под в `CrashLoopBackOff` — сразу `kubectl -n storage logs deploy/rustfs` и `kubectl -n storage describe pod -l app=rustfs`; 90% проблем тут — права на том (init-контейнер) или мало памяти.

Заливаем данные (в отдельном окне держим port-forward):

```powershell
# окно 1
kubectl -n storage port-forward svc/rustfs 9000:9000 9001:9001
# окно 2
python scripts/setup_storage.py
python scripts/upload_dataset.py --file "D:\VSCode-projects\data-eng\dataeng-lab3\data\raw\it_vacancies_2024.csv"
```

Ждём `РАЗМЕР СОВПАЛ` и число **847 619 384** — то же, что в твоём отчёте по ДЗ №2. Скриншот.

Теперь память:

```powershell
kubectl apply -f k8s/20-config.yaml
kubectl apply -f k8s/30-job-oom.yaml
kubectl -n lab5 get pods -w                # увидишь OOMKilled
kubectl -n lab5 describe pod -l job-name=mr-oom | Select-String -Context 2,8 "Last State"
kubectl -n lab5 logs -l job-name=mr-oom --tail=50
```

Что снимаем на скриншот: `Reason: OOMKilled`, `Exit Code: 137`. И отметь в отчёте: **в логах нет traceback** — процесс убит ядром снаружи, Python не успел ничего сказать. 137 = 128 + 9 (SIGKILL).

```powershell
kubectl apply -f k8s/31-job-measure.yaml
kubectl -n lab5 wait --for=condition=complete job/mr-measure --timeout=600s
kubectl -n lab5 logs job/mr-measure | Tee-Object logs/03_measure.txt
```

В логе будет блок:

```
  ЗАМЕР ПАМЯТИ:
    cgroup_peak_mib    ...
    sampled_mib        ...
    rss_mib            ...
    P_mib              ...
  ФОРМУЛА: limit=ceil(1.25*P до 64Mi)=...Mi, request=ceil(0.7*P до 32Mi)=...Mi
```

**Вот это и есть «предел, связанный с пиком из отчёта».** Программа сама печатает и пик, и формулу, и результат — отчёт физически не может противоречить журналам. Подставь полученные числа в `k8s/32-job-map.yaml` (я поставила 256Mi/192Mi как заглушку — ориентировочно пик будет 130–200 MiB, потому что 64 МБ данных + ~50 МБ Python с boto3 + словари частот).

🔁 Напоминание: **request** — бронь для планировщика (влияет на «пустят ли на узел»), **limit** — стена cgroup (влияет на «убьют ли»). Поэтому request ставим по типичному потреблению (0,7·P), а limit — по пику с запасом (1,25·P). Запас 1,25 не с потолка: в твоём `profiling_runs.csv` пики MapReduce гуляли 567,3 / 574,2 / 597,8 MiB — вот он, реальный разброс.

---

# Шаг 5. Параллельный расчёт и совпадение топ-10

```powershell
kubectl apply -f k8s/32-job-map.yaml
kubectl -n lab5 get pods -l job-name=mr-map -w
kubectl -n lab5 wait --for=condition=complete job/mr-map --timeout=1800s
kubectl apply -f k8s/33-job-reduce.yaml
kubectl -n lab5 wait --for=condition=complete job/mr-reduce --timeout=900s
kubectl -n lab5 logs job/mr-reduce | Tee-Object logs/05_reduce.txt
```

Ожидаемый финал в логе (это твои числа из ДЗ №3, они должны получиться один в один):

```
КОНТРОЛЬ РАЗБОРА CSV: строк 229388, вакансий варианта 4176, с навыками 3093
ЧИСЛО КЛЮЧЕЙ: k=1: 1138, k=2: 14089, k=3: 73431; совпадение с C(n,k): ДА
ТОП-10 k=2:
  android + kotlin        791
  java + kotlin           725
  ios + swift             561
  android sdk + kotlin    517
  android + android sdk   460
  android + java          423
  android + git           372
  git + kotlin            357
  android sdk + java      335
  dart + flutter          289
СВЕРКА: только в эталоне 0, только в кластере 0, разные частоты 0
ИТОГ: ВСЁ СОВПАЛО С ДЗ №3
```

Скриншот этого лога — самый ценный в отчёте. Он закрывает критерий «совпадение топ-10 пар навыков с ДЗ 3», причём у тебя совпадают не 10 строк, а **все 14 089 пар**.

---

# Шаг 6. Три эксперимента про планировщик (по 5 минут)

**6.1. Нехватка процессора → ожидание.**

```powershell
kubectl apply -f k8s/40-job-bigcpu.yaml
kubectl -n lab5 get pods -l job-name=mr-bigcpu          # Pending
kubectl -n lab5 describe pod -l job-name=mr-bigcpu | Select-String -Context 0,5 "Events"
kubectl -n lab5 get pods -l job-name=mr-bigcpu -o wide | Tee-Object logs/06_pending.txt
```

В событиях: `0/1 nodes are available: 1 Insufficient cpu`. Вывод для отчёта: **программа даже не начала исполняться — это отказ планировщика, а не ошибка кода.** Потом удали: `kubectl delete -f k8s/40-job-bigcpu.yaml`.

**6.2. Вытеснение.** Сначала посмотри `kubectl describe node minikube | Select-String -Context 0,12 "Allocated resources"` — сколько CPU уже забронировано. При 2 ядрах и ~200–300m системных запросов свободно ~1700m. Три наполнителя по 500m займут 1500m. Если у тебя свободно меньше — уменьши `replicas` до 2, а `requests.cpu` наполнителя подними до 700m; правило простое: **забронировать почти всё, чтобы для важной задачи не осталось места.**

```powershell
kubectl apply -f k8s/50-priority.yaml
kubectl -n lab5 get pods -o custom-columns=NAME:.metadata.name,PRIO:.spec.priority,STATUS:.status.phase
kubectl -n lab5 get events --field-selector reason=Preempted --sort-by=.lastTimestamp | Tee-Object logs/07_preempted.txt
kubectl -n lab5 get events --sort-by=.lastTimestamp | Select-Object -Last 25 | Tee-Object logs/07_events.txt
```

Увидишь: наполнители исчезают, `mr-high` переезжает на узел и считается. Тонкость для отчёта: **Deployment немедленно создаёт замену вытесненному поду, и она встаёт в Pending** — планировщик решает «кому жить сейчас», контроллер решает «сколько экземпляров должно существовать». И ещё: preemption (по приоритету, решение планировщика) ≠ eviction (по нехватке памяти на узле, решение kubelet).

После скриншотов: `kubectl delete -f k8s/50-priority.yaml`.

**6.3. Квота.**

```powershell
kubectl apply -f k8s/60-quota.yaml
kubectl -n lab5-quota describe job quota-toobig | Select-String -Context 0,6 "Events"
kubectl -n lab5-quota describe job quota-parallel | Select-String -Context 0,8 "Events"
kubectl -n lab5-quota get pods
kubectl -n lab5-quota describe resourcequota lab5-budget | Tee-Object logs/08_quota.txt
kubectl -n lab5-quota get events --sort-by=.lastTimestamp | Tee-Object logs/08_quota_events.txt
```

Три разных эффекта, три скриншота:
1. `quota-toobig` → `exceeded quota` (просит 4Gi при бюджете 2Gi на весь отдел);
2. `quota-parallel` → часть подов создана, остальные `exceeded quota` (4×400m = 1600m при бюджете requests.cpu = 1);
3. `quota-noresources` → `must specify requests.cpu` — **если в namespace есть квота на CPU/память, каждый под обязан указать requests и limits**, заявку «дайте сколько-нибудь» не примут.

---

# Шаг 7. Журналы и отчёт

`scripts/collect_logs.ps1`:

```powershell
New-Item -ItemType Directory -Force logs | Out-Null
function Save($name, $cmd) { "### $cmd" | Out-File "logs/$name.txt" -Encoding utf8; Invoke-Expression $cmd | Out-File "logs/$name.txt" -Append -Encoding utf8 }
Save "01_nodes"      "kubectl get nodes -o wide"
Save "01_node_desc"  "kubectl describe node minikube"
Save "02_storage"    "kubectl -n storage get pods,pvc,svc -o wide"
Save "02_rustfs_log" "kubectl -n storage logs deploy/rustfs --tail=100"
Save "04_oom"        "kubectl -n lab5 describe pod -l job-name=mr-oom"
Save "04_oom_log"    "kubectl -n lab5 logs -l job-name=mr-oom --tail=100"
Save "05_map_pods"   "kubectl -n lab5 get pods -l job-name=mr-map -o wide"
Save "05_map_desc"   "kubectl -n lab5 describe job mr-map"
Save "05_reduce_log" "kubectl -n lab5 logs job/mr-reduce"
Save "09_all_pods"   "kubectl get pods -A -o wide"
Save "09_events"     "kubectl get events -A --sort-by=.lastTimestamp"
Save "09_top"        "kubectl top pods -A"
foreach ($p in (kubectl -n lab5 get pods -l job-name=mr-map -o name)) {
  $n = $p.Split("/")[1]
  kubectl -n lab5 logs $p | Out-File "logs/map_$n.txt" -Encoding utf8
}
Write-Host "журналы в logs/"
```

Запусти в конце — получишь весь пакет «журналы запусков», который требует задание.

**Структура PDF** (ровно по блокам критериев, чтобы преподаватель ставил галочки не думая): цель → параметры стенда (7,8 ГиБ хост, Docker VM 3817 МиБ, minikube 2 CPU / 2800 Mi, Python 3.14.4, образ `python:3.14-slim`) → развёртывание кластера → Dockerfile и Job → **OOMKilled: 96Mi, exit 137** → **замер пика и формула limit=ceil(1,25·P), request=ceil(0,7·P)** → RustFS в кластере (PVC, Service, DNS-имя, обоснование SNSD со ссылкой на k=2 из ДЗ №2) → 13 параллельных частей + сверка всех 14 089 пар → Pending по CPU → вытеснение → квота → ответы YARN/Mesos/K8s → выводы.

Для раздела сравнения — пять готовых тезисов (сверь с методичкой, если там конкретные вопросы):

1. ResourceManager YARN ≈ связка kube-scheduler + controller-manager; NodeManager ≈ kubelet; контейнер YARN ≈ pod.
2. ApplicationMaster YARN ≈ контроллер Job (а для Spark on K8s — driver pod): в Kubernetes нет отдельного «мастера приложения», его роль размазана по контроллерам и операторам.
3. Очереди Capacity/Fair Scheduler YARN ≈ namespace + ResourceQuota + LimitRange; приоритеты очередей ≈ PriorityClass.
4. Mesos — **двухуровневое** планирование: master рассылает offers, framework принимает или отклоняет. Kubernetes — одноуровневое: pod сам объявляет requests, планировщик подбирает узел. Mesos agent ≈ kubelet, framework ≈ контроллер/оператор.
5. Локальность данных: YARN знает, где блоки HDFS, и ставит map рядом с данными; Kubernetes про объекты в S3 ничего не знает. В архитектуре «storage отдельно, compute отдельно» (наш RustFS + Range-GET) локальность не нужна — платим сетью за независимое масштабирование. И отказоустойчивость: Job умеет перезапустить под, но **что именно пересчитать** — знает только программа, поэтому наш маппер без состояния и идемпотентен.

---

## Если что-то забуксует — быстрая диагностика

| Симптом | Причина | Лечение |
|---|---|---|
| `ErrImagePull` / `ImagePullBackOff` | образ не загружен в minikube или тег `latest` | `minikube image load dataeng-mr:v1`, тег `v1`, `imagePullPolicy: IfNotPresent` |
| под RustFS `CrashLoopBackOff`, permission denied | том от root, а RustFS от uid 10001 | init-контейнер `chown` (он уже в манифесте) |
| map-поды `Error` с connection refused | в ConfigMap остался `localhost` | endpoint должен быть `http://rustfs.storage.svc.cluster.local:9000` |
| port-forward не поднимается | занят порт 9000 старым контейнером | `docker stop rustfs` |
| поды Pending, а CPU свободен | не хватает **памяти** по requests | уменьши `parallelism` до 2 или requests |
| `must specify requests.cpu` | квота требует явных ресурсов | добавь requests/limits (это и есть демонстрация 6.3) |

---

Начинай с шага 1 и шага 4 — это самые дорогие по баллам места. Как получишь лог `mr-measure` с блоком «ЗАМЕР ПАМЯТИ», пришли мне его целиком: я подставлю твои числа в манифесты, проверю арифметику лимита и сразу напишу тебе текст раздела отчёта про память с формулами и таблицей — чтобы он слово в слово соответствовал журналам (за расхождение отчёта и журналов в критериях стоит 0–2 балла, нам это не нужно).

И если на этапе сборки образа Python 3.14 в slim-образе закапризничает с boto3 — скажи, поменяем базовый образ на `python:3.12-slim`: результат подсчёта от версии не зависит (`csv`, `itertools.combinations`, `zlib.crc32` работают одинаково), а сверка с эталоном это докажет численно.