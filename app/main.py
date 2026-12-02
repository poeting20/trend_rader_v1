"""TREND RADAR KOREA - 한국 실시간 트렌드 통합 대시보드 TOP 30 (Python 3.8+)"""
import asyncio
import json
import math
import os
import re
import time
import xml.etree.ElementTree as ET
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime

import httpx
from fastapi import FastAPI
from fastapi.responses import HTMLResponse

# ───────── 설정: 키는 전부 환경변수로만 ─────────
YOUTUBE_KEY = os.getenv("YOUTUBE_API_KEY")
GEMINI_KEY = os.getenv("GEMINI_API_KEY")
NAVER_ID = os.getenv("NAVER_CLIENT_ID")
NAVER_SECRET = os.getenv("NAVER_CLIENT_SECRET")
GEMINI_MODEL = os.getenv("GEMINI_MODEL", "gemini-3.5-flash-lite")

NAVER_URL = "https://naverapihub.apigw.ntruss.com/search/v1/news"

CACHE_TTL = 600          # 정상 데이터 캐시 10분
FAIL_TTL = 60            # 실패 결과 캐시 1분
REFRESH_COOLDOWN = 60    # 강제 새로고침 최소 간격
TOP_N = 30               # 출력 순위 개수
N_TREND = 8              # Google 급상승어 중 반드시 포함할 개수
WEIGHTS = {"google": 0.3, "naver": 0.3, "youtube": 0.2, "news": 0.2}
# 채널별 "이 정도면 만점" 최소 기준값 (작은 숫자가 100점으로 부풀려지는 것 방지)
FLOORS = {"google": 2000, "naver": 300, "youtube": 1_000_000, "news": 50}
NEWS_TOPICS = ["", "NATION", "BUSINESS", "TECHNOLOGY", "ENTERTAINMENT", "SPORTS", "WORLD"]
KST = timezone(timedelta(hours=9))

# 모든 수집이 실패했을 때만 쓰는 화면 확인용 샘플 (실제 데이터 아님)
SAMPLE = {
    "예시 키워드 A": {"google": 8200, "naver": 450, "youtube": None, "news": 60},
    "예시 키워드 B": {"google": 4100, "naver": 300, "youtube": 520000, "news": 80},
    "예시 키워드 C": {"google": 6000, "naver": None, "youtube": 150000, "news": 30},
    "예시 키워드 D": {"google": 1500, "naver": 600, "youtube": 880000, "news": None},
}

_client = None
_cache = {}
_build_lock = asyncio.Lock()
_last_refresh = 0.0


def client():
    global _client
    if _client is None or _client.is_closed:
        _client = httpx.AsyncClient(
            timeout=10, follow_redirects=True,
            headers={"User-Agent": "Mozilla/5.0 (TrendRadarKorea)"})
    return _client


@asynccontextmanager
async def lifespan(_app):
    yield
    if _client is not None:
        await _client.aclose()


app = FastAPI(title="TREND RADAR KOREA", lifespan=lifespan)


# ───────── 유틸 ─────────
def cache_get(key):
    hit = _cache.get(key)
    return hit[1] if hit and time.time() < hit[0] else None


def cache_set(key, value, ttl=CACHE_TTL):
    _cache[key] = (time.time() + ttl, value)
    return value


def err_msg(e):
    """에러 메시지에서 API 키를 가립니다."""
    if isinstance(e, httpx.HTTPStatusError):
        msg = "HTTP %d: %s" % (e.response.status_code, e.response.text[:120])
    else:
        msg = "%s: %s" % (type(e).__name__, e)
    return re.sub(r"key=[^&\s\"']+", "key=***", msg)[:160]


def norm(s):
    return re.sub(r"\s+", "", s or "").lower()


def matches(kw, text):
    """공백 무시 포함 검사 + 여러 단어면 모든 단어 포함 시 매칭"""
    k, t = norm(kw), norm(text)
    if not k or not t:
        return False
    if k in t:
        return True
    toks = [norm(x) for x in kw.split() if norm(x)]
    return len(toks) > 1 and all(x in t for x in toks)


def same_topic(a, b):
    return matches(a, b) or matches(b, a)


def parse_traffic(s):
    s = (s or "").replace(",", "").strip()
    m = re.search(r"(\d+(?:\.\d+)?)\s*([KkMm만천]?)", s)
    if not m:
        return 0
    mult = {"k": 1e3, "K": 1e3, "m": 1e6, "M": 1e6, "천": 1e3, "만": 1e4}.get(m.group(2), 1)
    return int(float(m.group(1)) * mult)


def parse_date(s):
    try:
        d = parsedate_to_datetime(s)
        return d if d.tzinfo else d.replace(tzinfo=timezone.utc)
    except Exception:
        return None


def daily_count(dates, n_items, cap):
    """최근 24시간 기사 수. cap건이 전부 24시간 안이면 잘린 것이므로 하루치로 환산"""
    now = datetime.now(timezone.utc)
    cutoff = now - timedelta(hours=24)
    count = sum(1 for d in dates if d >= cutoff)
    if n_items >= cap and dates and count == len(dates):
        span_h = max((now - min(dates)).total_seconds() / 3600, 0.5)
        count = int(count * 24 / span_h)
    return count


def parse_trends_xml(content):
    items = []
    for it in ET.fromstring(content).iter("item"):
        title = (it.findtext("title") or "").strip()
        traffic, news = "", []
        for el in it:
            tag = el.tag.split("}")[-1]
            if tag == "approx_traffic":
                traffic = el.text or ""
            elif tag == "news_item":
                for sub in el:
                    if sub.tag.split("}")[-1] == "news_item_title" and sub.text:
                        news.append(sub.text.strip())
        if title:
            items.append({"keyword": title, "traffic": parse_traffic(traffic), "news": news})
    return items


# ───────── 수집기 ─────────
async def fetch_google_trends():
    c = cache_get("google")
    if c is not None:
        return c, None
    try:
        r = await client().get("https://trends.google.com/trending/rss", params={"geo": "KR"})
        r.raise_for_status()
        items = parse_trends_xml(r.content)
        if not items:
            return [], "급상승어 0개"
        return cache_set("google", items), None
    except Exception as e:
        return [], err_msg(e)


async def fetch_youtube():
    """한국 인기 영상 최대 100개 (2페이지, 호출당 1 unit)"""
    if not YOUTUBE_KEY:
        return [], "YOUTUBE_API_KEY 없음"
    c = cache_get("youtube")
    if c is not None:
        return c, None
    videos, token, err = [], None, None
    try:
        for _ in range(2):
            params = {"part": "snippet,statistics", "chart": "mostPopular",
                      "regionCode": "KR", "maxResults": 50, "key": YOUTUBE_KEY}
            if token:
                params["pageToken"] = token
            r = await client().get("https://www.googleapis.com/youtube/v3/videos", params=params)
            r.raise_for_status()
            j = r.json()
            for v in j.get("items", []):
                sn = v.get("snippet", {})
                videos.append({
                    "title": sn.get("title", ""),
                    "tags": " ".join((sn.get("tags") or [])[:15]),
                    "views": int(v.get("statistics", {}).get("viewCount", 0)),
                })
            token = j.get("nextPageToken")
            if not token:
                break
    except Exception as e:
        err = err_msg(e)
    if not videos:
        return [], err or "영상 0개"
    return cache_set("youtube", videos), None


async def fetch_headlines():
    """Gemini 입력용 Google 뉴스 헤드라인"""
    c = cache_get("headlines")
    if c is not None:
        return c, None

    async def one(topic):
        url = "https://news.google.com/rss"
        if topic:
            url += "/headlines/section/topic/" + topic
        try:
            r = await client().get(url, params={"hl": "ko", "gl": "KR", "ceid": "KR:ko"})
            r.raise_for_status()
            return [(i.findtext("title") or "").rsplit(" - ", 1)[0].strip()
                    for i in ET.fromstring(r.content).iter("item")]
        except Exception:
            return []

    results = await asyncio.gather(*(one(t) for t in NEWS_TOPICS))
    headlines = list(dict.fromkeys(h for lst in results for h in lst if h))
    if not headlines:
        return [], "헤드라인 0개"
    return cache_set("headlines", headlines), None


async def extract_keywords(trends, videos, headlines):
    if not GEMINI_KEY:
        return [], "GEMINI_API_KEY 없음"
    c = cache_get("gemini")
    if c is not None:
        return c, None
    lines = (["[급상승] " + t["keyword"] for t in trends[:20]]
             + ["[영상] " + v["title"] for v in videos[:60]]
             + ["[뉴스] " + h for h in headlines[:200]])
    if not lines:
        return [], "입력 데이터 없음"
    prompt = (
        "다음은 지금 한국의 [급상승] 검색어, [영상] YouTube 인기 영상 제목, [뉴스] 헤드라인이다. "
        f"지금 한국에서 가장 화제인 핵심 키워드 {TOP_N}개를 화제성이 높은 순서로 뽑아라.\n"
        "- 인물명, 작품명, 기업명, 브랜드명, 사건명 같은 고유명사 위주, 1~3단어\n"
        "- 원문에 실제로 등장하는 표기 그대로 (검색 매칭에 쓰임)\n"
        "- [급상승]·[영상]·[뉴스] 중 두 곳 이상에 함께 나오는 키워드를 우선\n"
        "- [영상]에서 화제인 키워드(예능, 드라마, 가수, 게임 등)도 최소 8개 포함\n"
        "- 같은 대상을 다르게 쓴 표기는 하나만\n"
        "- 정부, 경찰, 오늘, 영상, 공식 같은 일반어는 제외\n"
        'JSON 문자열 배열만 출력: ["키워드1", "키워드2", ...]\n\n' + "\n".join(lines)
    )
    gen = {"responseMimeType": "application/json", "temperature": 0.3}
    try:
        r = await client().post(
            f"https://generativelanguage.googleapis.com/v1beta/models/{GEMINI_MODEL}:generateContent",
            headers={"x-goog-api-key": GEMINI_KEY},
            json={"contents": [{"parts": [{"text": prompt}]}], "generationConfig": gen},
            timeout=40)
        r.raise_for_status()
        text = r.json()["candidates"][0]["content"]["parts"][0]["text"]
        m = re.search(r"\[.*\]", text, re.S)
        parsed = json.loads(m.group(0) if m else text)
        if isinstance(parsed, dict):
            parsed = next((v for v in parsed.values() if isinstance(v, list)), [])
        kws = list(dict.fromkeys(str(k).strip() for k in parsed if str(k).strip()))
        if not kws:
            return [], "키워드 0개"
        return cache_set("gemini", kws), None
    except Exception as e:
        return [], err_msg(e)


async def fetch_naver_count(keyword, sem):
    """네이버 뉴스(NAVER API HUB): 최근 24시간 기사 수. 반환 (값 또는 None, 에러 또는 None)"""
    if not (NAVER_ID and NAVER_SECRET):
        return None, "NAVER 키 없음"
    key = "naver:" + keyword
    c = cache_get(key)
    if c is not None:
        return c, None
    async with sem:
        try:
            r = await client().get(
                NAVER_URL,
                params={"query": keyword, "display": 100, "sort": "date"},
                headers={"X-NCP-APIGW-API-KEY-ID": NAVER_ID,
                         "X-NCP-APIGW-API-KEY": NAVER_SECRET})
            r.raise_for_status()
            items = r.json().get("items", [])
            dates = [d for d in (parse_date(it.get("pubDate")) for it in items) if d]
            return cache_set(key, daily_count(dates, len(items), 100)), None
        except Exception as e:
            return None, err_msg(e)


async def fetch_news_count(keyword, sem):
    """Google 뉴스 RSS 검색: 최근 24시간 기사 수 (키 불필요)"""
    key = "gnews:" + keyword
    c = cache_get(key)
    if c is not None:
        return c, None
    async with sem:
        try:
            r = await client().get(
                "https://news.google.com/rss/search",
                params={"q": '"%s" when:1d' % keyword, "hl": "ko", "gl": "KR", "ceid": "KR:ko"})
            r.raise_for_status()
            items = list(ET.fromstring(r.content).iter("item"))
            dates = [d for d in (parse_date(i.findtext("pubDate")) for i in items) if d]
            return cache_set(key, daily_count(dates, len(items), 100)), None
        except Exception as e:
            return None, err_msg(e)


# ───────── 키워드 결합 / 채널 값 ─────────
def merge_keywords(gemini_kws, trends, n=TOP_N, n_trend=N_TREND):
    """급상승어 상위 n_trend개 → Gemini 키워드 → 남은 급상승어 순서로 n개 채움"""
    trend_kws = [t["keyword"] for t in trends]
    out = []
    for kw in trend_kws[:n_trend] + list(gemini_kws or []) + trend_kws[n_trend:]:
        if len(out) >= n:
            break
        if len(norm(kw)) >= 2 and not any(same_topic(kw, o) for o in out):
            out.append(kw)
    return out


def google_traffic(kw, trends):
    """급상승어와 직접 매칭되면 100%, 급상승어의 관련 기사 제목에만 나오면 50% 반영"""
    total = 0
    for t in trends:
        if same_topic(kw, t["keyword"]):
            total += t["traffic"]
        elif any(matches(kw, n) for n in t.get("news", [])):
            total += t["traffic"] // 2
    return total or None


def youtube_views(kw, videos):
    total = sum(v["views"] for v in videos if matches(kw, v["title"] + " " + v["tags"]))
    return total or None


# ───────── 점수 계산 ─────────
def compute_ranking(data, top_n=TOP_N):
    maxes = {}
    for ch in WEIGHTS:
        vals = [d[ch] for d in data.values() if d.get(ch)]
        maxes[ch] = math.log1p(max(max(vals), FLOORS[ch])) if vals else 0
    active = [ch for ch in WEIGHTS if maxes[ch] > 0]
    out = []
    for kw, d in data.items():
        scores = {ch: round(min(math.log1p(d[ch]) / maxes[ch], 1) * 100, 1)
                  for ch in active if d.get(ch)}
        if not scores:
            continue
        w = sum(WEIGHTS[ch] for ch in scores)
        base = sum(scores[ch] * WEIGHTS[ch] for ch in scores) / w
        coverage = len(scores) / len(active)
        out.append({"keyword": kw,
                    "index": round(base * (0.6 + 0.4 * coverage), 1),
                    "scores": scores,
                    "raw": {ch: d.get(ch) for ch in WEIGHTS}})
    out.sort(key=lambda x: x["index"], reverse=True)
    out = out[:top_n]
    for i, r in enumerate(out, 1):
        r["rank"] = i
    return out


def chip(label, state, detail):
    return {"label": label, "state": state, "detail": detail}


def per_keyword_chip(label, results, total):
    errs = [e for _, e in results if e]
    ok = total - len(errs)
    hits = sum(1 for v, _ in results if v)
    if ok == 0:
        return chip(label, "error", errs[0] if errs else "데이터 없음")
    if errs:
        return chip(label, "warn", "%d/%d개 수집 · 일부 실패: %s" % (ok, total, errs[0]))
    return chip(label, "ok", "%d/%d개 키워드에 기사 있음" % (hits, total))


# ───────── 순위 생성 ─────────
async def build_ranking():
    (trends, e_g), (videos, e_y), (headlines, e_h) = await asyncio.gather(
        fetch_google_trends(), fetch_youtube(), fetch_headlines())
    gem_kws, e_gem = await extract_keywords(trends, videos, headlines)
    keywords = merge_keywords(gem_kws, trends)

    status = {
        "google": chip("Google 트렌드", "error" if e_g else "ok", e_g or "%d개" % len(trends)),
        "youtube": chip("YouTube", "error" if e_y else "ok", e_y or "%d개 영상" % len(videos)),
        "gemini": chip("Gemini", "error" if e_gem else "ok",
                       e_gem or "%d개 추출" % len(gem_kws)),
    }
    now = datetime.now(KST).strftime("%Y-%m-%d %H:%M KST")
    base = {"updated": now, "top_n": TOP_N, "weights": WEIGHTS, "status": status,
            "keyword_source": "Gemini 추출 + 급상승어" if gem_kws else "Google 급상승어 (대체)"}

    if not keywords:
        status["naver"] = chip("네이버 뉴스", "error", "키워드 없음")
        status["news"] = chip("Google 뉴스", "error", e_h or "키워드 없음")
        return dict(base, data_type="sample", keyword_source="샘플",
                    ranking=compute_ranking(SAMPLE))

    sem_naver, sem_news = asyncio.Semaphore(4), asyncio.Semaphore(5)
    naver_res, news_res = await asyncio.gather(
        asyncio.gather(*[fetch_naver_count(k, sem_naver) for k in keywords]),
        asyncio.gather(*[fetch_news_count(k, sem_news) for k in keywords]))

    status["naver"] = per_keyword_chip("네이버 뉴스", naver_res, len(keywords))
    status["news"] = per_keyword_chip("Google 뉴스", news_res, len(keywords))

    data = {}
    for i, kw in enumerate(keywords):
        data[kw] = {
            "google": google_traffic(kw, trends),
            "naver": naver_res[i][0],
            "youtube": youtube_views(kw, videos),
            "news": news_res[i][0],
        }
    ranking = compute_ranking(data)
    if not ranking:
        return dict(base, data_type="sample", keyword_source="샘플",
                    ranking=compute_ranking(SAMPLE))
    return dict(base, data_type="live", ranking=ranking)


# ───────── API ─────────
@app.get("/api/ranking")
async def api_ranking(refresh: bool = False):
    global _last_refresh
    if refresh and time.time() - _last_refresh >= REFRESH_COOLDOWN:
        _last_refresh = time.time()
        _cache.clear()
    c = cache_get("ranking")
    if c is not None:
        return c
    async with _build_lock:
        c = cache_get("ranking")
        if c is not None:
            return c
        result = await build_ranking()
        ttl = CACHE_TTL if result["data_type"] == "live" else FAIL_TTL
        return cache_set("ranking", result, ttl)


@app.get("/api/health")
def health():
    now = time.time()
    return {
        "keys": {"YOUTUBE_API_KEY": bool(YOUTUBE_KEY), "GEMINI_API_KEY": bool(GEMINI_KEY),
                 "NAVER_CLIENT_ID/SECRET": bool(NAVER_ID and NAVER_SECRET)},
        "gemini_model": GEMINI_MODEL,
        "cache_keys": [k for k, (exp, _) in _cache.items() if ":" not in k and exp > now],
    }


@app.get("/", response_class=HTMLResponse)
def root():
    return DASHBOARD_HTML


DASHBOARD_HTML = r"""<!doctype html><html lang="ko"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>TREND RADAR KOREA</title>
<style>
body{margin:0;background:#0b1020;color:#e6e9f2;font-family:-apple-system,"Apple SD Gothic Neo","Malgun Gothic",sans-serif}
.wrap{max-width:1100px;margin:0 auto;padding:24px 16px}
.head{display:flex;align-items:center;gap:12px;flex-wrap:wrap}
h1{font-size:22px;margin:0}
.sub{color:#8b93a7;font-size:13px;margin-top:4px}
button{margin-left:auto;background:#3b5bfd;color:#fff;border:0;border-radius:8px;padding:8px 14px;cursor:pointer}
button:disabled{opacity:.5;cursor:default}
.chips{display:flex;flex-wrap:wrap;gap:8px;margin:16px 0}
.chip{padding:5px 10px;border-radius:999px;font-size:12px;background:#1a2035;border:1px solid #2a3150}
.chip.ok{border-color:#1f8a5b;color:#7ee2b0}
.chip.warn{border-color:#b38a2a;color:#ffd27a}
.chip.error{border-color:#b3424a;color:#ff9aa2}
.notice{display:none;background:#3a2a10;border:1px solid #b38a2a;color:#ffd27a;padding:10px;border-radius:8px;font-size:13px;margin-bottom:12px}
table{width:100%;border-collapse:collapse;font-size:14px}
th,td{padding:9px 8px;border-bottom:1px solid #1e2540;text-align:left;vertical-align:middle}
th{color:#8b93a7;font-weight:500;font-size:12px}
.rank{width:34px;font-weight:700;color:#8b93a7}
tr.top .rank{color:#ffd27a}
.idx{width:170px}
.num{font-size:12px;color:#b8c0d6;margin-bottom:3px}
.meter{height:8px;background:#1a2035;border-radius:4px;overflow:hidden}
.meter i{display:block;height:100%;background:linear-gradient(90deg,#3b5bfd,#8f5bff)}
.ch{display:inline-block;margin:2px 4px 2px 0;padding:2px 7px;border-radius:6px;font-size:11px;background:#141a2e;color:#4d5570}
.ch.on{color:#e6e9f2}
.ch.google.on{background:#1d3a6b}.ch.naver.on{background:#14532d}
.ch.youtube.on{background:#6b1d1d}.ch.news.on{background:#4a3a12}
@media(max-width:700px){.idx{width:80px}.raw{display:none}}
</style></head><body><div class="wrap">
<div class="head"><h1>📡 TREND RADAR KOREA · TOP 30</h1>
<button id="btn" onclick="load(true)">새로고침</button></div>
<div class="sub" id="meta">불러오는 중…</div>
<div class="chips" id="chips"></div>
<div class="notice" id="notice"></div>
<table><thead><tr><th>#</th><th>키워드</th><th class="idx">트렌드 지수</th><th>채널별 점수 · 원본값</th></tr></thead>
<tbody id="rows"></tbody></table>
</div>
<script>
const LABEL={google:"Google",naver:"네이버",youtube:"YouTube",news:"뉴스"};
const esc=s=>String(s).replace(/[&<>"']/g,c=>({"&":"&amp;","<​":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
function fmt(n){if(n==null)return"-";if(n>=1e8)return(n/1e8).toFixed(1)+"억";if(n>=1e4)return(n/1e4).toFixed(1)+"만";return n.toLocaleString("ko-KR")}
function raw(ch,v){if(v==null)return"-";if(ch==="google")return fmt(v)+"+ 검색";if(ch==="youtube")return fmt(v)+"회";return fmt(v)+"건/24h"}
async function load(refresh){
  const btn=document.getElementById("btn");btn.disabled=true;
  try{
    const r=await fetch("/api/ranking"+(refresh?"?refresh=1":""));
    const d=await r.json();
    document.getElementById("meta").textContent=`업데이트 ${d.updated} · 키워드: ${d.keyword_source} · ${d.ranking.length}개`;
    document.getElementById("chips").innerHTML=Object.values(d.status).map(s=>
      `<span class="chip ${s.state}" title="${esc(s.detail)}">${esc(s.label)} ${s.state==="ok"?"OK":s.state==="warn"?"일부":"오류"} · ${esc(s.detail).slice(0,60)}</span>`).join("");
    const nt=document.getElementById("notice");
    if(d.data_type==="sample"){nt.style.display="block";nt.textContent="⚠ 실제 데이터 수집에 실패해 화면 확인용 샘플을 표시 중입니다. 실제 순위가 아닙니다.";}
    else nt.style.display="none";
    document.getElementById("rows").innerHTML=d.ranking.map(x=>{
      const chs=Object.keys(LABEL).map(ch=>{const s=x.scores[ch];
        return `<span class="ch ${ch} ${s!=null?"on":""}">${LABEL[ch]} ${s!=null?s:"-"}<span class="raw"> · ${esc(raw(ch,x.raw[ch]))}</span></span>`}).join("");
      return `<tr class="${x.rank<=3?"top":""}"><td class="rank">${x.rank}</td><td><b>${esc(x.keyword)}</b></td>
        <td class="idx"><div class="num">${x.index}</div><div class="meter"><i style="width:${Math.min(x.index,100)}%"></i></div></td><td>${chs}</td></tr>`}).join("");
  }catch(e){document.getElementById("meta").textContent="불러오기 실패: "+e}
  finally{btn.disabled=false}
}
load(false);setInterval(()=>load(false),600000);
</script></body></html>"""
