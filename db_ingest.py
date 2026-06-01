import argparse
import boto3
import json
import re
import libsql_experimental as libsql
from pathlib import Path
from tqdm import tqdm
from concurrent.futures import ThreadPoolExecutor, as_completed
from threading import Lock

# ── 설정 ──────────────────────────────────────────────────────────────────────
ACCOUNT_ID    = ""
R2_ACCESS_KEY = ""
R2_SECRET_KEY = ""
BUCKET        = ""

TURSO_URL   = ""
TURSO_TOKEN = ""

BATCH_SIZE  = 100
MAX_WORKERS = 20
CACHE_FILE  = "ingested_ids.txt"
# ──────────────────────────────────────────────────────────────────────────────

r2 = boto3.client(
    "s3",
    endpoint_url=f"https://{ACCOUNT_ID}.r2.cloudflarestorage.com",
    aws_access_key_id=R2_ACCESS_KEY,
    aws_secret_access_key=R2_SECRET_KEY,
    region_name="auto",
)


# ── Turso 연결 ─────────────────────────────────────────────────────────────────
def get_connection():
    conn = libsql.connect(database=TURSO_URL, auth_token=TURSO_TOKEN)
    return conn, conn.cursor()


conn, cur = get_connection()
db_lock = Lock()


# ── 캐시 관리 ──────────────────────────────────────────────────────────────────
def load_cache() -> set:
    path = Path(CACHE_FILE)
    if path.exists():
        with open(path) as f:
            return set(int(line.strip()) for line in f if line.strip())
    return set()


def save_cache(ids: set):
    with open(CACHE_FILE, "w") as f:
        for id_ in sorted(ids):
            f.write(f"{id_}\n")


def append_to_cache(new_ids: list):
    with open(CACHE_FILE, "a") as f:
        for id_ in new_ids:
            f.write(f"{id_}\n")


def build_cache_from_db() -> set:
    print("DB에서 image_id 전체 조회 중...")
    cur.execute("SELECT image_id FROM images")
    ids = set(row[0] for row in cur.fetchall())
    save_cache(ids)
    print(f"캐시 파일 생성 완료: {len(ids)}개")
    return ids


# ── 헬퍼 ───────────────────────────────────────────────────────────────────────
CLOTHING_TYPES = ["아우터", "상의", "하의", "원피스"]


def is_empty(obj):
    return not obj or obj == {}


def parse_polygon(poly: dict):
    nums = [int(re.search(r"\d+", k).group()) for k in poly.keys()]
    max_seq = max(nums) if nums else 0
    points = []
    for i in range(1, max_seq + 1):
        x = poly.get(f"X좌표{i}")
        y = poly.get(f"Y좌표{i}")
        if x is not None and y is not None:
            points.append((i, x, y))
    return points


def make_image_path(category: str, image_id: int) -> str:
    return f"image/{category}/{image_id}.jpg"


# ── R2 전체 labeling 키 수집 ───────────────────────────────────────────────────
def get_json_keys() -> list:
    keys = []
    paginator = r2.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=BUCKET, Prefix="labeling/"):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith(".json"):
                keys.append(obj["Key"])
    return keys


# ── R2 단일 JSON 읽기 (병렬용) ─────────────────────────────────────────────────
def fetch_json(key: str) -> dict:
    response = r2.get_object(Bucket=BUCKET, Key=key)
    data = json.loads(response["Body"].read().decode("utf-8"))
    data["_key"] = key
    return data


# ── 단일 JSON 적재 ─────────────────────────────────────────────────────────────
def ingest(data: dict):
    img_info = data["이미지 정보"]
    ds_info  = data["데이터셋 정보"]
    detail   = ds_info["데이터셋 상세설명"]
    image_id = img_info["이미지 식별자"]

    label_key  = data.get("_key", "")
    parts      = label_key.split("/")
    category   = parts[1] if len(parts) >= 3 else ""
    image_path = make_image_path(category, image_id)

    cur.execute("""
        INSERT OR IGNORE INTO images (image_id, image_path, label_path, created_at)
        VALUES (?, ?, ?, ?)
    """, (image_id, image_path, label_key, ds_info.get("파일 생성일자")))

    for s in detail["라벨링"].get("스타일", []):
        if is_empty(s):
            continue
        cur.execute("""
            INSERT OR IGNORE INTO styles (image_id, style, sub_style)
            VALUES (?, ?, ?)
        """, (image_id, s.get("스타일"), s.get("서브스타일")))

    for ctype in CLOTHING_TYPES:
        label_list = detail["라벨링"].get(ctype, [{}])
        rect_list  = detail["렉트좌표"].get(ctype, [{}])
        poly_list  = detail["폴리곤좌표"].get(ctype, [{}])

        for idx, label in enumerate(label_list):
            if is_empty(label):
                continue

            cur.execute("""
                INSERT OR IGNORE INTO clothing_items
                  (image_id, clothing_type, category, color, sub_color,
                   neckline, fit, sleeve_length, length)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                image_id, ctype,
                label.get("카테고리"),
                label.get("색상"),
                label.get("서브색상"),
                label.get("넥라인"),
                label.get("핏"),
                label.get("소매기장"),
                label.get("기장"),
            ))
            item_id = cur.lastrowid

            rect = rect_list[idx] if idx < len(rect_list) else {}
            if not is_empty(rect):
                cur.execute("""
                    INSERT OR IGNORE INTO bounding_boxes (item_id, x, y, width, height)
                    VALUES (?, ?, ?, ?, ?)
                """, (item_id, rect.get("X좌표"), rect.get("Y좌표"),
                      rect.get("가로"), rect.get("세로")))

            poly = poly_list[idx] if idx < len(poly_list) else {}
            if not is_empty(poly):
                points = parse_polygon(poly)
                cur.executemany("""
                    INSERT OR IGNORE INTO segmentation_points (item_id, seq, x, y)
                    VALUES (?, ?, ?, ?)
                """, [(item_id, seq, x, y) for seq, x, y in points])

            for material in label.get("소재", []):
                cur.execute("""
                    INSERT OR IGNORE INTO item_materials (item_id, material)
                    VALUES (?, ?)
                """, (item_id, material))

            for print_ in label.get("프린트", []):
                cur.execute("""
                    INSERT OR IGNORE INTO item_prints (item_id, print)
                    VALUES (?, ?)
                """, (item_id, print_))

            for detail_ in label.get("디테일", []):
                cur.execute("""
                    INSERT OR IGNORE INTO item_details (item_id, detail)
                    VALUES (?, ?)
                """, (item_id, detail_))


# ── 실행 ───────────────────────────────────────────────────────────────────────
def run(refresh: bool = False):
    global conn, cur

    if refresh or not Path(CACHE_FILE).exists():
        ingested_ids = build_cache_from_db()
    else:
        ingested_ids = load_cache()
        print(f"캐시에서 {len(ingested_ids)}개 로드")

    print("R2 labeling/ 전체 키 수집 중...")
    all_keys = get_json_keys()

    keys = []
    for k in all_keys:
        try:
            image_id = int(k.split("/")[-1].replace(".json", ""))
            if image_id not in ingested_ids:
                keys.append(k)
        except ValueError:
            print(f"[WARN] image_id 파싱 실패, 스킵: {k}")

    print(f"적재할 {len(keys)}개 파일 발견 (전체 {len(all_keys)}개 중 {len(all_keys) - len(keys)}개 스킵)\n")

    if not keys:
        print("새로운 파일이 없습니다.")
        conn.close()
        return

    errors    = []
    batch     = 0
    batch_ids = []
    pbar      = tqdm(total=len(keys), desc="적재 중", unit="file")

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = {executor.submit(fetch_json, key): key for key in keys}

        for future in as_completed(futures):
            key = futures[future]
            try:
                data = future.result()
                image_id = data["이미지 정보"]["이미지 식별자"]

                with db_lock:
                    ingest(data)
                    ingested_ids.add(image_id)
                    batch_ids.append(image_id)
                    batch += 1

                    if batch % BATCH_SIZE == 0:
                        conn.commit()
                        append_to_cache(batch_ids)
                        batch_ids.clear()

            except Exception as e:
                if "stream not found" in str(e):
                    print("\n연결 끊김 감지, 재연결 중...")
                    with db_lock:
                        try:
                            conn.commit()
                        except Exception:
                            pass
                        conn, cur = get_connection()
                    print("재연결 완료")
                errors.append((key, str(e)))
            finally:
                pbar.update(1)

    pbar.close()

    with db_lock:
        conn.commit()
        if batch_ids:
            append_to_cache(batch_ids)

    print(f"\n완료: 성공 {batch}개 / 실패 {len(errors)}개")
    if errors:
        print("\n실패 목록:")
        for key, err in errors:
            print(f"  {key}: {err}")

    conn.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="R2 라벨링 데이터 → Turso DB 적재")
    parser.add_argument(
        "--refresh",
        action="store_true",
        help=f"'{CACHE_FILE}' 무시하고 DB에서 image_id 재조회 후 캐시 재생성",
    )
    args = parser.parse_args()
    run(refresh=args.refresh)
