import boto3
import json
import os
import time
from botocore.config import Config
from concurrent.futures import ThreadPoolExecutor, as_completed

# ── 설정 ──────────────────────────────────────────────────────────────────────
ACCOUNT_ID  = ""
ACCESS_KEY  = ""
SECRET_KEY  = ""
BUCKET      = ""

IMAGE_DIR = ""  # 로컬 이미지 디렉토리 경로
LABEL_DIR = ""  # 로컬 라벨링 JSON 디렉토리 경로

MAX_WORKERS = 16

CATEGORY_MAP = {
    "기타":            "etc",
    "레트로":          "retro",
    "로맨틱":          "romantic",
    "리조트":          "resort",
    "매니시":          "mannish",
    "모던":            "modern",
    "밀리터리":        "military",
    "섹시":            "sexy",
    "소피스트케티이드": "sophisticated",
    "스트리트":        "street",
    "스포티":          "sporty",
    "아방가르드":      "avant_garde",
    "오리엔탈":        "oriental",
    "웨스턴":          "western",
    "젠더리스":        "genderless",
    "컨트리":          "country",
    "클래식":          "classic",
    "키치":            "kitsch",
    "톰보이":          "tomboy",
    "펑크":            "punk",
    "페미닌":          "feminine",
    "프레피":          "preppy",
    "히피":            "hippie",
    "힙합":            "hiphop",
}
# ──────────────────────────────────────────────────────────────────────────────

s3 = boto3.client(
    service_name="s3",
    endpoint_url=f"https://{ACCOUNT_ID}.r2.cloudflarestorage.com",
    aws_access_key_id=ACCESS_KEY,
    aws_secret_access_key=SECRET_KEY,
    config=Config(signature_version="s3v4", max_pool_connections=MAX_WORKERS),
    region_name="auto",
)


def extract_category(json_path: str) -> str | None:
    with open(json_path, encoding="utf-8") as f:
        data = json.load(f)
    styles = (
        data.get("데이터셋 정보", {})
            .get("데이터셋 상세설명", {})
            .get("라벨링", {})
            .get("스타일", [])
    )
    if styles and styles[0].get("스타일"):
        return styles[0]["스타일"]
    return None


def key_exists(bucket: str, key: str) -> bool:
    try:
        s3.head_object(Bucket=bucket, Key=key)
        return True
    except Exception:
        return False


def upload_with_retry(local_path: str, bucket: str, r2_key: str, retries: int = 3, delay: int = 5) -> bool:
    for attempt in range(retries):
        try:
            s3.upload_file(local_path, bucket, r2_key)
            return True
        except Exception as e:
            print(f"  [WARN] 시도 {attempt + 1}/{retries} 실패: {e}")
            if attempt < retries - 1:
                time.sleep(delay)
    return False


def process_file(args: tuple) -> tuple:
    local_path, bucket, r2_key = args
    if key_exists(bucket, r2_key):
        return "skipped", r2_key
    result = upload_with_retry(local_path, bucket, r2_key)
    return ("success" if result else "failed"), r2_key


def build_tasks(image_dir: str, label_dir: str, bucket: str) -> list:
    tasks = []
    json_files = [f for f in os.listdir(label_dir) if f.lower().endswith(".json")]

    for json_file in json_files:
        json_path = os.path.join(label_dir, json_file)
        stem = os.path.splitext(json_file)[0]

        ko_category = extract_category(json_path)
        if ko_category is None:
            print(f"[SKIP] 스타일 필드 없음: {json_file}")
            continue

        en_category = CATEGORY_MAP.get(ko_category)
        if en_category is None:
            print(f"[SKIP] 매핑 없는 카테고리 '{ko_category}': {json_file}")
            continue

        img_path = None
        img_file = None
        for ext in (".jpg", ".jpeg", ".png"):
            candidate = os.path.join(image_dir, stem + ext)
            if os.path.exists(candidate):
                img_path = candidate
                img_file = stem + ext
                break

        if img_path is None:
            print(f"[SKIP] 매칭 이미지 없음: {stem}")
            continue

        tasks.append((img_path,  bucket, f"image/{en_category}/{img_file}"))
        tasks.append((json_path, bucket, f"labeling/{en_category}/{json_file}"))

    return tasks


def upload_paired(image_dir: str, label_dir: str, bucket: str):
    tasks = build_tasks(image_dir, label_dir, bucket)
    if not tasks:
        print("업로드할 파일이 없습니다.")
        return

    pair_count = len(tasks) // 2
    print(f"총 업로드 대상: {len(tasks)}개 (이미지 {pair_count}개 + 라벨링 {pair_count}개)\n")

    processed = skipped = success = failed = 0

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = {executor.submit(process_file, task): task for task in tasks}
        for future in as_completed(futures):
            status, r2_key = future.result()
            processed += 1
            pct = f"{processed / len(tasks) * 100:.1f}%"

            if status == "skipped":
                print(f"[SKIP]   {r2_key} | {pct}")
                skipped += 1
            elif status == "success":
                print(f"[OK]     {r2_key} | {pct}")
                success += 1
            else:
                print(f"[FAIL]   {r2_key} | {pct}")
                failed += 1

    print(f"\n{'=' * 55}")
    print(f"총 {len(tasks)}개 | 스킵 {skipped} | 성공 {success} | 실패 {failed}")
    print(f"{'=' * 55}")


if __name__ == "__main__":
    upload_paired(IMAGE_DIR, LABEL_DIR, BUCKET)
