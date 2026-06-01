# K-Fashion 데이터 파이프라인

이미지 + 라벨링 JSON 파일을 Cloudflare R2에 적재하고, R2의 라벨링 데이터를 RDB(Turso)에 INSERT하는 MLOps 자동화 스크립트입니다.

> **R2 및 Turso 연결 정보(credentials)는 팀 Notion에 기재되어 있습니다.**

---

## 파이프라인 구조

```
┌─────────────────────────────────────────┐
│             로컬 파일 시스템              │
│                                         │
│   IMAGE_DIR/         LABEL_DIR/         │
│   ├ 1347149.jpg      ├ 1347149.json     │
│   ├ 9820034.jpg      ├ 9820034.json     │
│   └ ...              └ ...              │
└──────────────────┬──────────────────────┘
                   │
                   │  ① r2_upload.py
                   │  ┌───────────────────────────────┐
                   │  │ 1. LABEL_DIR JSON 순회        │
                   │  │ 2. 스타일[0].스타일 추출       │
                   │  │ 3. 한→영 카테고리 매핑         │
                   │  │ 4. 이미지 파일 매칭 확인       │
                   │  │ 5. 병렬 업로드 (중복 스킵)     │
                   │  └───────────────────────────────┘
                   ▼
┌─────────────────────────────────────────┐
│            Cloudflare R2                │
│                                         │
│  image/                                 │
│  ├── hiphop/   ├── street/   └── ...   │
│                                         │
│  labeling/                              │
│  ├── hiphop/   ├── street/   └── ...   │
└──────────────────┬──────────────────────┘
                   │
                   │  ② db_ingest.py
                   │  ┌───────────────────────────────────┐
                   │  │ 1. ingested_ids.txt 캐시 로드     │
                   │  │    (없으면 DB 조회 후 파일 생성)   │
                   │  │ 2. labeling/ 전체 키 수집          │
                   │  │ 3. 미처리 키 필터링               │
                   │  │ 4. JSON 병렬 다운로드             │
                   │  │ 5. DB INSERT + 캐시 append        │
                   │  └───────────────────────────────────┘
                   ▼
┌─────────────────────────────────────────┐
│               Turso DB                  │
│                                         │
│  images                                 │
│  ├── styles                             │
│  └── clothing_items                     │
│        ├── bounding_boxes               │
│        ├── segmentation_points          │
│        ├── item_materials               │
│        ├── item_prints                  │
│        └── item_details                 │
└─────────────────────────────────────────┘
```

---

## 파일 구성

| 파일 | 역할 |
|---|---|
| `r2_upload.py` | 로컬 이미지 + 라벨링 파일 → Cloudflare R2 업로드 |
| `db_ingest.py` | R2 라벨링 JSON → Turso DB INSERT |
| `schema.sql` | DB 테이블 스키마 정의 |

---

## 환경 설정

### 1. Python 버전 확인

Python **3.9** 이상이 필요합니다.

```bash
python3 --version
```

### 2. 가상환경(venv) 생성 및 활성화

```bash
# 프로젝트 디렉토리로 이동
cd /path/to/project

# 가상환경 생성
python3 -m venv venv

# 활성화 (macOS / Linux)
source venv/bin/activate

# 활성화 (Windows)
venv\Scripts\activate
```

가상환경이 활성화되면 터미널 프롬프트 앞에 `(venv)` 가 표시됩니다.

### 3. 의존 라이브러리 설치

```bash
pip install boto3 libsql-experimental tqdm
```

| 라이브러리 | 용도 |
|---|---|
| `boto3` | Cloudflare R2(S3 호환) 연결 |
| `libsql-experimental` | Turso DB 연결 |
| `tqdm` | 진행률 표시 (`db_ingest.py`) |

### 4. 가상환경 비활성화

작업 종료 후 가상환경을 비활성화하려면:

```bash
deactivate
```

---

## r2_upload.py

### 개요

로컬의 이미지 디렉토리와 라벨링 JSON 디렉토리를 입력받아, JSON에서 카테고리를 자동으로 추출한 뒤 R2의 올바른 prefix에 업로드합니다.

- 중복 파일은 자동 스킵 (`HEAD` 요청으로 존재 여부 확인)
- 업로드 실패 시 최대 3회 재시도
- `MAX_WORKERS` 스레드로 병렬 업로드

### 설정

```python
# r2_upload.py 상단 설정 섹션
ACCOUNT_ID  = ""   # R2 Account ID
ACCESS_KEY  = ""   # R2 Access Key
SECRET_KEY  = ""   # R2 Secret Key
BUCKET      = ""   # R2 버킷 이름

IMAGE_DIR = ""     # 로컬 이미지 디렉토리 경로
LABEL_DIR = ""     # 로컬 라벨링 JSON 디렉토리 경로
```

### R2 업로드 경로 규칙

라벨링 JSON 내 `데이터셋 정보.데이터셋 상세설명.라벨링.스타일[0].스타일` 값을 카테고리로 사용합니다.

```
image/{en_category}/{파일명.jpg}
labeling/{en_category}/{파일명.json}
```

예시: 스타일이 `"힙합"`인 경우
```
image/hiphop/1347149.jpg
labeling/hiphop/1347149.json
```

### 카테고리 매핑 (한→영)

| 한국어 | 영어 |
|---|---|
| 기타 | etc |
| 레트로 | retro |
| 로맨틱 | romantic |
| 리조트 | resort |
| 매니시 | mannish |
| 모던 | modern |
| 밀리터리 | military |
| 섹시 | sexy |
| 소피스트케티이드 | sophisticated |
| 스트리트 | street |
| 스포티 | sporty |
| 아방가르드 | avant_garde |
| 오리엔탈 | oriental |
| 웨스턴 | western |
| 젠더리스 | genderless |
| 컨트리 | country |
| 클래식 | classic |
| 키치 | kitsch |
| 톰보이 | tomboy |
| 펑크 | punk |
| 페미닌 | feminine |
| 프레피 | preppy |
| 히피 | hippie |
| 힙합 | hiphop |

### 스킵 조건

- JSON에 `스타일` 필드가 없는 경우
- `CATEGORY_MAP`에 없는 카테고리인 경우
- 같은 stem의 이미지 파일이 `IMAGE_DIR`에 없는 경우

### 실행

```bash
python r2_upload.py
```

---

## db_ingest.py

### 개요

R2의 `labeling/` prefix 전체를 스캔하여 DB에 아직 적재되지 않은 JSON만 읽어 Turso DB에 INSERT합니다. 카테고리 제한 없이 `labeling/` 하위 전체를 처리합니다.

- `MAX_WORKERS` 스레드로 R2 JSON 병렬 다운로드
- DB INSERT는 순차 처리 (Lock으로 보호)
- `BATCH_SIZE`마다 커밋 + 캐시 파일 동기화
- Turso 연결 끊김 시 자동 재연결

### 설정

```python
# db_ingest.py 상단 설정 섹션
ACCOUNT_ID    = ""   # R2 Account ID
R2_ACCESS_KEY = ""   # R2 Access Key
R2_SECRET_KEY = ""   # R2 Secret Key
BUCKET        = ""   # R2 버킷 이름

TURSO_URL   = ""     # Turso DB URL
TURSO_TOKEN = ""     # Turso Auth Token
```

### image_id 캐시 (`ingested_ids.txt`)

매 실행마다 DB 전체를 조회하는 비용을 줄이기 위해 적재 완료된 `image_id` 목록을 로컬 파일에 캐싱합니다.

```
실행 시작
  ├── ingested_ids.txt 있음 → 파일에서 로드 (빠름)
  └── 없음 → DB 전체 조회 후 파일 생성

적재 성공 시 → BATCH_SIZE마다 파일에 append
```

캐시가 DB와 어긋났다고 판단될 경우 `--refresh` 플래그로 재동기화합니다.

### 실행

```bash
# 일반 실행 (캐시 사용)
python db_ingest.py

# 캐시 무시하고 DB에서 재조회
python db_ingest.py --refresh
```

### DB 테이블 구조

`schema.sql` 참고. 주요 테이블:

| 테이블 | 내용 |
|---|---|
| `images` | 이미지 메타 정보 (image_id, 경로) |
| `styles` | 스타일 / 서브스타일 |
| `clothing_items` | 의류 항목 (타입, 색상, 핏 등) |
| `bounding_boxes` | 렉트 좌표 |
| `segmentation_points` | 폴리곤 좌표 포인트 |
| `item_materials` | 소재 |
| `item_prints` | 프린트 |
| `item_details` | 디테일 |

---

## 파이프라인 실행 순서

```
1. r2_upload.py 실행  →  로컬 데이터를 R2에 적재
2. db_ingest.py 실행  →  R2 신규 라벨링을 DB에 INSERT
```
