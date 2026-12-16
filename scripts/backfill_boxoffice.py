# scripts/backfill_boxoffice.py
import os
import json
try:
    from .movie_records import load_movie_records, movie_info, audience, preserve_enhanced_fields, update_audience_files
except ImportError:
    from movie_records import load_movie_records, movie_info, audience, preserve_enhanced_fields, update_audience_files
import time
import glob
import argparse
import sys
import requests
from datetime import datetime, timedelta, timezone
KST = timezone(timedelta(hours=9))
from urllib.parse import urlencode
from pathlib import Path

# 인코딩 설정
if hasattr(sys.stdout, 'reconfigure'):
    sys.stdout.reconfigure(encoding='utf-8')

CURRENT_DIR = os.path.dirname(os.path.abspath(__file__))
if CURRENT_DIR not in sys.path:
    sys.path.append(CURRENT_DIR)

try:
    from kofic_api import API_KEYS  # kofic_api.py에서 키 가져오기
except ImportError:
    print("[Error] kofic_api.py를 찾을 수 없습니다.")
    exit(1)

HERE = Path(__file__).resolve()
ROOT = HERE.parents[1]
DETAIL_DIR = ROOT / "docs" / "data" / "movies"
BOXOFFICE_URL = "https://www.kobis.or.kr/kobisopenapi/webservice/rest/boxoffice/searchDailyBoxOfficeList.json"

CURRENT_KEY_INDEX = 0

def get_next_key_session():
    global CURRENT_KEY_INDEX
    if not API_KEYS or API_KEYS == ["DUMMY_KEY"]: return None, None
    CURRENT_KEY_INDEX = (CURRENT_KEY_INDEX + 1) % len(API_KEYS)
    api_key = API_KEYS[CURRENT_KEY_INDEX]
    session = requests.Session()
    return session, api_key

def fetch_boxoffice_by_date(target_dt, session, api_key, filters=None):
    global CURRENT_KEY_INDEX
    
    # 키 로테이션 로직
    max_retries = len(API_KEYS) + 1
    for _ in range(max_retries):
        try:
            params = {
                "key": api_key,
                "targetDt": target_dt,
                "itemPerPage": 10,
                **(filters or {}),
            }
            r = session.get(BOXOFFICE_URL, params=params, timeout=5)
            r.raise_for_status()
            data = r.json()
            
            # 에러 체크
            if "faultInfo" in data or "faultResult" in data:
                print(f"{target_dt}: API 오류, 재시도합니다.")
                session, api_key = get_next_key_session()
                continue
                
            rows = data.get("boxOfficeResult", {}).get("dailyBoxOfficeList")
            if not isinstance(rows, list):
                raise ValueError("박스오피스 목록 누락")
            return data, session, api_key
            
        except Exception as e:
            print(f"{target_dt}: {type(e).__name__}, 재시도합니다.")
            time.sleep(1)
            session, api_key = get_next_key_session()
            
    raise RuntimeError(f"{target_dt}: 박스오피스 조회 실패")

CACHE_DIR = ROOT / "data-cache" / "daily-boxoffice"

def run_backfill(start_date_str, days_count, domestic_split=False, refresh=False):
    current_date = datetime.strptime(start_date_str, "%Y%m%d")
    if current_date.date() >= datetime.now(KST).date():
        raise ValueError("시작 날짜는 한국시간 어제까지 지정하세요.")
    if days_count <= 0:
        raise ValueError("days는 1 이상이어야 합니다.")
    # 1. 파일 경로 캐싱 (영화코드 -> 파일경로)
    print("[Step 1] 로컬 영화 데이터 매핑 중...")
    records, audit = load_movie_records(DETAIL_DIR)
    missing_korean = {film["movieCd"] for film in records
                      if (film.get("nations") or [{}])[0].get("nationNm") in {"한국","대한민국"}
                      and film.get("openDt") and audience(film.get("audiAcc")) is None}
    recovered = set()
    movie_path_map = {code: [DETAIL_DIR / p for p in entry["sources"]]
                      for code, entry in audit["records"].items()}
    print(f" -> 총 {len(movie_path_map)}개의 영화 파일 매핑 완료.")

    # 2. 날짜 순회 (과거로 이동)
    session, api_key = get_next_key_session()
    
    print(f"[Step 2] API 박스오피스 조회 시작 ({start_date_str} 부터 {days_count}일간 과거로)")
    
    updated_movies = set()
    total_updates = 0
    
    filters = [{}]
    if domestic_split:
        filters.extend([{"repNationCd": "K", "multiMovieYn": kind} for kind in ("Y", "N")])
    hits = fetched = incomplete = 0
    years, dirty = {}, set()
    for i in range(days_count):
        target_dt = current_date.strftime("%Y%m%d")
        path = CACHE_DIR / (target_dt[:4] + ".json")
        if path not in years:
            years[path] = json.loads(path.read_text("utf-8")) if path.exists() else {}
        cache = years[path]
        for partition in filters:
            key = target_dt + "-" + partition.get("multiMovieYn", "all")
            # 전체, 한국 다양성(Y), 한국 상업(N)을 분리한다.
            if key in cache and not refresh:
                hits += 1
                pairs = cache[key]
            else:
                data, session, api_key = fetch_boxoffice_by_date(target_dt, session, api_key, partition)
                fetched += 1
                rows = data["boxOfficeResult"]["dailyBoxOfficeList"]
                pairs = []
                for row in rows:
                    code = str(row.get("movieCd") or "").strip()
                    value = audience(row.get("audiAcc"))
                    if code and value:
                        pairs.append([code, value])
                # 빈 응답과 불완전한 응답은 다음 실행에서 다시 확인한다.
                if pairs and len(pairs) == len(rows):
                    cache[key] = pairs
                    dirty.add(path)
                else:
                    incomplete += 1
                    if key in cache:
                        pairs.extend(cache[key])
            for movie_cd, audi_acc in pairs:
                if movie_cd not in movie_path_map:
                    continue
                changed = update_audience_files(movie_path_map[movie_cd], audi_acc)
                if changed and movie_cd in missing_korean:
                    recovered.add(movie_cd)
                if changed and movie_cd not in updated_movies:
                    updated_movies.add(movie_cd)
                    total_updates += 1
                    print(f" -> Updated {movie_cd}: {changed} local copies [{target_dt}]")
        current_date -= timedelta(days=1)
        if i % 10 == 0:
            print(f" ... {target_dt} 완료 (누적 업데이트: {total_updates}건)")

    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    for path in dirty:
        path.write_text(json.dumps(years[path], sort_keys=True, separators=(",\n", ":")) + "\n", encoding="utf-8")
    print(f"저장 결과 재사용 {hits}건 / API 조회 {fetched}건(재시도 제외) / 빈 응답·불완전 {incomplete}건")
    print(f"개봉일 기록이 있는 국내 영화 중 신규 양의 관객 복구: {len(recovered)} / {len(missing_korean)}편")
    print(f"=== 최종 완료: 총 {total_updates}건의 관객수 업데이트 ===")

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    # 기본값: 어제부터 시작해서 365일(1년)치 조회
    yesterday = (datetime.now(KST) - timedelta(days=1)).strftime("%Y%m%d")
    parser.add_argument("--start-date", type=str, default=yesterday)
    parser.add_argument("--days", type=int, default=365) 
    
    parser.add_argument("--domestic-split", action="store_true", help="전체 외에 한국 다양성·상업 영화 순위를 추가 조회")
    parser.add_argument("--refresh", action="store_true", help="이전 조회 결과도 다시 요청")
    args = parser.parse_args()
    
    if not API_KEYS or API_KEYS == ["DUMMY_KEY"]:
        print("[Error] API 키가 없습니다.")
        exit(1)
        
    run_backfill(args.start_date, args.days, args.domestic_split, args.refresh)
