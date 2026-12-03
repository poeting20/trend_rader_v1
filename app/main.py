"""TREND RADAR KOREA - 한국 실시간 트렌드 통합 대시보드 (Python 3.8+)"""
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

CACHE_TTL = 600          # 정상 데이터 캐시 10분
FAIL_TTL = 60            # 실패 결과 캐시 1분
REFRESH_COOLDOWN = 60    # 강제 새로고침 최소 간격
MAX_KEYWORDS = 12
WEIGHTS = {"google": 0.3, "naver": 0.3, "youtube": 0.2, "news": 0.2}
NEWS_TOPICS = ["", "NATION", "BUSINESS", "TECHNOLOGY", "ENTERTAINMENT", "SPORTS", "WORLD"]

# 모든 수집이 실패했을 때만 쓰는 화면 확인용 샘플 (실제 데이터 아님)
SAMPLE = {
    "예시 키워드 A": {"google": 8200, "naver": 45, "youtube": None, "news": 12},
    "예시 키워드 B": {"google": 4100, "naver": 30, "youtube": 520000, "news": 20},
    "예시 키워드 C": {"google": 6000, "naver": None, "youtube": 150000, "news": 8},
    "예시 키워드 D": {"google": 1500, "naver": 60, "youtube": 880000, "news": None},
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


def parse_traffic(s):
    s = (s or "").replace(",", "").strip()
    m = re.search(r"(\d+(?:\.\d+)?)\s*([KkMm만천]?)", s)
    if not m:
        return 0
    mult = {"k": 1e3, "K": 1e3, "m": 1e6, "M": 1e6, "천": 1e3, "만": 1e4}.get(m.group(2), 1)
    return int(float(m.group(1)) * mult)


def parse_trends_xml(content):
    items = []
    for it in ET.fromstring(content).iter("item"):
        title = (it.findtext("title") or "").strip()
        traffic = next((el.text for el in it if el.tag.endswith("approx_traffic")), "")
        if title:
            items.append({"keyword": title, "traffic": parse_traffic(traffic)})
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
    if not YOUTUBE_KEY:
        return [], "YOUTUBE_API_KEY 없음"
    c = cache_get("youtube")
    if c is not None:
        return c, None
    try:
        r = await client().get(
            "https://www.googleapis.com/youtube/v3/videos",
            params={"part": "snippet,statistics", "chart": "mostPopular",
                    "regionCode": "KR", "maxResults": 50, "key": YOUTUBE_KEY})
        r.raise_for_status()
        items = [{"title": v["snippet"]["title"],
                  "views": int(v.get("statistics", {}).get("viewCount", 0))}
                 for v in r.json().get("items", [])]
        return cache_set("youtube", items), None
    except Exception as e:
        return [], err_msg(e)


async def fetch_news():
    c = cache_get("news")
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
    return cache_set("news", headlines), None


async def fetch_naver_recent(keyword, sem):
    """반환: (최근 24시간 기사 수 또는 None, 에러 또는 None)"""
    if not (NAVER_ID and NAVER_SECRET):
        return None, "NAVER 키 없음"
    key = "naver:" + keyword
    c = cache_get(key)
    if c is not None:
        return c, None
    async with sem:
        try:
            r = await client().get(
    "https://naverapihub.apigw.ntruss.com/search/v1/news",
    params={"query": keyword, "display": 100, "sort": "date"},
    headers={
        "X-NCP-APIGW-API-KEY-ID": NAVER_ID,
        "X-NCP-APIGW-API-KEY": NAVER_SECRET,
    })
            r.raise_for_status()
            cutoff = datetime.now(timezone.utc) - timedelta(hours=24)
            count = 0
            for it in r.json().get("items", []):
                try:
                    if parsedate_to_datetime(it["pubDate"]) >= cutoff:
                        count += 1
                except Exception:
                    pass
            return cache_set(key, count), None
        except Exception as e:
            return None, err_msg(e)


# ───────── 키워드 추출 (Gemini) ─────────
def parse_keywords(text):
    text = re.sub(r"^```(?:json)?|```$", "", text.strip()).strip()
    parsed = json.loads(text)
    if isinstance(parsed, dict):  # {"keywords": [...]} 형태 대응
        parsed = next((v for v in parsed.values() if isinstance(v, list)), [])
    kws = [k.strip() for k in parsed if isinstance(k, str) and k.strip()]
    return list(dict.fromkeys(kws))[:MAX_KEYWORDS]


async def extract_keywords(trends, videos, headlines):
    if not GEMINI_KEY:
        return None, "GEMINI_API_KEY 없음"
    lines = ([t["keyword"] for t in trends[:20]]
             + [v["title"] for v in videos[:50]] + headlines[:150])
    if not lines:
        return None, "입력 데이터 없음"
    prompt = (
        "다음은 오늘 한국의 검색 급상승어, YouTube 인기 영상 제목, 뉴스 헤드라인이다. "
        "지금 한국에서 가장 화제인 핵심 이슈 키워드 %d개를 뽑아라.\n"
        "- 인물명, 작품명, 기업명, 사건명 같은 고유명사 위주, 1~3단어\n"
        "- 원문에 실제로 등장하는 표기 그대로 (검색 매칭에 쓰임)\n"
        "- 정부, 경찰, 오늘 같은 일반어는 제외\n"
        'JSON 문자열 배열만 출력: ["키워드1", "키워드2", ...]\n\n' % MAX_KEYWORDS
    ) + "\n".join(lines)
    gen = {"responseMimeType": "application/json", "temperature": 0.3}

    try:
        r = await client().post(
            "https://generativelanguage.googleapis.com/v1beta/models/%s:generateContent" % GEMINI_MODEL,
            headers={"x-goog-api-key": GEMINI_KEY},
            json={"contents": [{"parts": [{"text": prompt}]}], "generationConfig": gen},
            timeout=40)
        r.raise_for_status()
        data = r.json()
        cands = data.get("candidates") or []
        if not cands:
            return None, "응답 차단/없음: " + str(data.get("promptFeedback", ""))[:100]
        parts = cands[0].get("content", {}).get("parts", [])
        text = "".join(p.get("text", "") for p in parts if not p.get("thought"))
        kws = parse_keywords(text)
        return (kws, None) if kws else (None, "빈 결과")
    except Exception as e:
        return None, err_msg(e)


# ───────── 점수 계산 ─────────
# 채널별 "이 정도면 만점" 최소 기준값 (작은 숫자가 100점으로 부풀려지는 것 방지)
FLOORS = {"google": 2000, "naver": 30, "youtube": 1_000_000, "news": 5}


def compute_ranking(data):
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
    for i, r in enumerate(out, 1):
        r["rank"] = i
    return out

async def build_live():
    async with _build_lock:  # 동시 요청이 와도 수집은 한 번만
        c = cache_get("ranking")
        if c is not None:
            return c

        (trends, g_err), (videos, y_err), (heads, n_err) = await asyncio.gather(
            fetch_google_trends(), fetch_youtube(), fetch_news())

        kws, k_err = await extract_keywords(trends, videos, heads)
        method = "Gemini 추출"
        if not kws:  # Gemini 실패 시 Google 급상승어로 대체
            kws = [t["keyword"] for t in trends[:MAX_KEYWORDS]]
            method = "Google 급상승어 (대체)"

        status = {
            "google": {"ok": not g_err, "msg": g_err or "%d개" % len(trends)},
            "naver": {"ok": False, "msg": "대기"},
            "youtube": {"ok": not y_err, "msg": y_err or "%d개" % len(videos)},
            "news": {"ok": not n_err, "msg": n_err or "%d개" % len(heads)},
            "gemini": {"ok": not k_err, "msg": k_err or "OK"},
        }
        if not kws:
            status["naver"]["msg"] = "키워드 없음"
            return cache_set("ranking", {"data": None, "status": status}, FAIL_TTL)

        sem = asyncio.Semaphore(5)
        naver_res = await asyncio.gather(*(fetch_naver_recent(k, sem) for k in kws))
        n_ok = sum(1 for _, e in naver_res if e is None)
        n_errs = [e for _, e in naver_res if e]
        status["naver"] = {
            "ok": n_ok > 0,
            "msg": "%d/%d 성공" % (n_ok, len(kws)) if n_ok else (n_errs[0] if n_errs else "실패")}

        data = {}
        for kw, (nv, _) in zip(kws, naver_res):
            g = max((t["traffic"] for t in trends
                     if matches(kw, t["keyword"]) or matches(t["keyword"], kw)), default=0)
            y = sum(v["views"] for v in videos if matches(kw, v["title"]))
            n = sum(1 for h in heads if matches(kw, h))
            data[kw] = {"google": g or None, "naver": nv or None,
                        "youtube": y or None, "news": n or None}

        result = {"data": data, "status": status, "method": method,
                  "updated_at": int(time.time())}
        all_ok = all(s["ok"] for s in status.values())
        return cache_set("ranking", result, CACHE_TTL if all_ok else FAIL_TTL * 3)


# ───────── API ─────────
@app.get("/api/ranking")
async def ranking(refresh: bool = False):
    global _last_refresh
    if refresh and time.time() - _last_refresh > REFRESH_COOLDOWN:
        _last_refresh = time.time()
        _cache.clear()
    live = await build_live()
    if live.get("data"):
        items = compute_ranking(live["data"])
        if items:
            return {"data_type": "live", "method": live["method"],
                    "updated_at": live["updated_at"], "status": live["status"], "items": items}
    return {"data_type": "sample", "method": "샘플", "updated_at": int(time.time()),
            "status": live["status"], "items": compute_ranking(SAMPLE)}


@app.get("/api/health")
async def health():
    return {"keys": {"YOUTUBE_API_KEY": bool(YOUTUBE_KEY), "GEMINI_API_KEY": bool(GEMINI_KEY),
                     "NAVER_CLIENT_ID/SECRET": bool(NAVER_ID and NAVER_SECRET)},
            "cache_keys": list(_cache.keys())}


@app.get("/", response_class=HTMLResponse)
async def root():
    return DASHBOARD_HTML


DASHBOARD_HTML = """<!DOCTYPE html>
<html lang="ko"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>TREND RADAR KOREA</title>
<style>
*{box-sizing:border-box}
body{margin:0;background:#0b1020;color:#e7ecf7;font-family:-apple-system,"Noto Sans KR",sans-serif}
.wrap{max-width:900px;margin:auto;padding:0 20px}
header{padding:28px 0 8px;display:flex;align-items:flex-end;justify-content:space-between;gap:12px}
h1{margin:0;font-size:26px;letter-spacing:2px}
.sub{color:#7f8aa8;font-size:13px;margin-top:4px}
button{background:#5eead4;color:#0b1020;border:0;border-radius:8px;padding:8px 14px;font-weight:700;cursor:pointer}
button:disabled{opacity:.5}
.stats{display:grid;grid-template-columns:repeat(4,1fr);gap:12px;margin:16px 0}
.stat{background:#141b33;border:1px solid #232c4d;border-radius:12px;padding:14px}
.stat b{display:block;font-size:20px;color:#5eead4}
.stat span{font-size:12px;color:#7f8aa8}
.chips{display:flex;flex-wrap:wrap;gap:6px;margin-bottom:16px}
.chip{font-size:11px;padding:4px 8px;border-radius:999px;background:#141b33;border:1px solid #232c4d}
.chip.ok{color:#4ade80}.chip.bad{color:#f87171}
.card{background:#141b33;border:1px solid #232c4d;border-radius:12px;padding:16px;margin-bottom:12px}
.top{display:flex;align-items:center;gap:12px}
.rank{width:32px;height:32px;border-radius:50%;background:#5eead4;color:#0b1020;font-weight:700;display:flex;align-items:center;justify-content:center}
.kw{flex:1;font-size:17px;font-weight:600}
.idx{font-size:22px;font-weight:700;color:#5eead4}
.row{display:flex;align-items:center;gap:8px;font-size:12px;color:#9aa6c4;margin:5px 0}
.row .n{width:84px}
.track{flex:1;height:8px;background:#0b1020;border-radius:4px;overflow:hidden}
.fill{height:100%;border-radius:4px;transition:width .6s}
.val{width:110px;text-align:right}
.miss{color:#55607f}
.badge{display:inline-block;padding:2px 8px;border-radius:6px;font-size:12px;margin-left:6px}
.live{background:#064e3b;color:#4ade80}.sample{background:#4c1d1d;color:#fca5a5}
.note{color:#7f8aa8;font-size:12px;margin:8px 0 40px;line-height:1.6}
@media(max-width:600px){.stats{grid-template-columns:repeat(2,1fr)}}
</style></head><body>
<div class="wrap">
<header><div><h1>TREND RADAR KOREA</h1>
<div class="sub">한국 통합 트렌드 대시보드 <span id="badge"></span></div></div>
<button id="btn" onclick="load(true)">새로고침</button></header>
<div class="stats">
<div class="stat"><b id="ch">-</b><span>활성 채널</span></div>
<div class="stat"><b id="cnt">-</b><span>분석 키워드</span></div>
<div class="stat"><b id="method" style="font-size:14px">-</b><span>키워드 추출</span></div>
<div class="stat"><b id="upd" style="font-size:14px">-</b><span>갱신 시각</span></div>
</div>
<div class="chips" id="chips"></div>
<div id="list">불러오는 중...</div>
<div class="note">트렌드 지수 = 채널별 로그 정규화 점수(0~100)의 가중 평균 × 채널 커버리지 보정.<br>
가중치: Google 트렌드 30% · 네이버 뉴스(24시간 기사 수) 30% · YouTube 인기 영상 조회수 20% · Google 뉴스 헤드라인 수 20%.
데이터가 없는 채널은 계산에서 빠집니다. 10분마다 갱신되며, 새로고침은 1분에 한 번만 실제로 다시 수집합니다.</div>
</div>
<script>
const NAMES={google:"Google 트렌드",naver:"네이버 뉴스",youtube:"YouTube",news:"Google 뉴스"};
const UNITS={google:"+ 검색",naver:"건/24h",youtube:"회",news:"건"};
const COLORS={google:"#60a5fa",naver:"#4ade80",youtube:"#f87171",news:"#fbbf24"};
const esc=s=>String(s).replace(/[&<>"']/g,c=>({"&":"&amp;","<​":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
const fmt=n=>Number(n).toLocaleString("ko-KR");
const $=id=>document.getElementById(id);

async function load(refresh=false){
  $("btn").disabled=true; $("list").textContent="불러오는 중...";
  try{
    const r=await fetch("/api/ranking"+(refresh?"?refresh=true":""));
    if(!r.ok) throw new Error("HTTP "+r.status);
    const d=await r.json();
    const live=d.data_type==="live";
    $("badge").innerHTML='<span class="badge '+(live?"live":"sample")+'">'+(live?"LIVE":"SAMPLE")+'</span>';
    $("cnt").textContent=d.items.length;
    $("method").textContent=d.method;
    $("upd").textContent=new Date(d.updated_at*1000).toLocaleTimeString("ko-KR");
    $("ch").textContent=Object.keys(NAMES).filter(k=>d.status[k]&&d.status[k].ok).length+" / 4";
    $("chips").innerHTML=Object.entries(d.status).map(([k,s])=>
      '<span class="chip '+(s.ok?"ok":"bad")+'">'+esc(NAMES[k]||"Gemini")+': '+esc(s.msg)+'</span>').join("");
    if(!d.items.length){$("list").textContent="표시할 키워드가 없습니다.";return;}
    $("list").innerHTML=d.items.map(it=>{
      const rows=Object.keys(NAMES).map(ch=>{
        const v=it.scores[ch];
        if(v===undefined) return '<div class="row miss"><span class="n">'+NAMES[ch]+'</span><span>데이터 없음</span></div>';
        return '<div class="row"><span class="n">'+NAMES[ch]+'</span><div class="track"><div class="fill" style="width:'+v+'%;background:'+COLORS[ch]+'"></div></div><span class="val">'+fmt(it.raw[ch])+' '+UNITS[ch]+'</span></div>';
      }).join("");
      return '<div class="card"><div class="top"><div class="rank">'+it.rank+'</div><div class="kw">'+esc(it.keyword)+'</div><div class="idx">'+it.index+'</div></div>'+rows+'</div>';
    }).join("");
  }catch(e){ $("list").textContent="데이터를 불러오지 못했습니다. ("+e.message+")"; }
  finally{ $("btn").disabled=false; }
}
load();
</script></body></html>"""
