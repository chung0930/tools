#!/usr/bin/env python3
"""苗栗縣 18 鄉鎮市天氣：多來源交叉比對合併，產生 weather-data.json（免金鑰）。

來源：Open-Meteo 四個模型（best_match / ECMWF / GFS / JMA）＋ MET Norway，
有環境變數 CWA_API_KEY 時再加中央氣象署鄉鎮預報（F-D0047-013 苗栗縣未來 3 天）
作第 6 來源（溫度/降雨機率參與中位數）；沒 key 自動跳過。key 只放
GitHub Actions secret，絕不寫進 repo 或前端。
合併：溫度取中位數並保留範圍（分歧大時前端標示），降雨機率取中位數，
天氣代碼取多數決；相同/相近資訊合併成一筆呈現。
"""
import json, os, statistics, sys, time, urllib.request, urllib.parse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone, timedelta

TOWNS = [
    ("苗栗市",24.5602,120.8214),("苑裡鎮",24.4436,120.6550),("通霄鎮",24.4886,120.6783),
    ("竹南鎮",24.6870,120.8789),("頭份市",24.6963,120.9086),("後龍鎮",24.6167,120.7833),
    ("卓蘭鎮",24.3167,120.8333),("大湖鄉",24.4333,120.8667),("公館鄉",24.5000,120.8333),
    ("銅鑼鄉",24.4833,120.7833),("南庄鄉",24.6000,120.9833),("頭屋鄉",24.5833,120.8833),
    ("三義鄉",24.4167,120.7667),("西湖鄉",24.5667,120.7500),("造橋鄉",24.6333,120.8667),
    ("三灣鄉",24.6667,120.9500),("獅潭鄉",24.5333,120.9167),("泰安鄉",24.4500,121.0167),
]
MODELS = ["best_match", "ecmwf_ifs025", "gfs_seamless", "jma_seamless"]
UA = {"User-Agent": "chung0930-weather/1.1 github.com/chung0930/tools"}

def get(url):
    # timeout 15 秒、最多 3 次、退避 1/2 秒（最後一次失敗不再白睡）：
    # 單來源最壞 3*15+3=48 秒，配合鄉鎮並行，整批最壞遠低於每小時排程間隔
    last = None
    for attempt in range(3):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=15) as r:
                return json.load(r)
        except Exception as e:
            last = e
            if attempt < 2:
                time.sleep(attempt + 1)
    raise last

def fetch_om(lat, lon):
    q = urllib.parse.urlencode({
        "latitude": lat, "longitude": lon, "timezone": "Asia/Taipei",
        "forecast_days": 4, "models": ",".join(MODELS),
        "current": "temperature_2m,relative_humidity_2m,apparent_temperature,precipitation,weather_code,wind_speed_10m,wind_direction_10m,is_day",
        "hourly": "temperature_2m,apparent_temperature,relative_humidity_2m,precipitation_probability,precipitation,weather_code,wind_speed_10m,is_day",
    })
    return get("https://api.open-meteo.com/v1/forecast?" + q)

def fetch_met(lat, lon):
    """MET Norway 逐時：回傳 {台北時間 YYYY-MM-DDTHH: [temp, precip_mm]}，失敗回 {}。

    MET next_1_hours 是「下一小時」降雨，Open-Meteo hourly 是「前一小時累積」，
    所以 MET 降雨往後移一小時標籤，兩邊同一個小時桶才一起取中位數。
    """
    try:
        d = get(f"https://api.met.no/weatherapi/locationforecast/2.0/compact?lat={lat}&lon={lon}")
        out = {}
        taipei = timezone(timedelta(hours=8))
        for ts in d["properties"]["timeseries"]:
            base = datetime.fromisoformat(ts["time"].replace("Z", "+00:00")).astimezone(taipei)
            t = base.strftime("%Y-%m-%dT%H")
            t1 = (base + timedelta(hours=1)).strftime("%Y-%m-%dT%H")
            det = ts["data"]["instant"]["details"]
            nxt = ts["data"].get("next_1_hours", {}).get("details", {})
            out.setdefault(t, [None, None])[0] = det.get("air_temperature")
            out.setdefault(t1, [None, None])[1] = nxt.get("precipitation_amount")
        return out
    except Exception as e:
        print("MET fail", lat, lon, e)
        return {}

CWA_ELEMENTS = {  # 元素名（新舊版 schema 都認）-> 內部欄位
    "溫度": "temp", "Temperature": "temp", "T": "temp",
    "3小時降雨機率": "pop", "ProbabilityOfPrecipitation": "pop", "PoP3h": "pop",
    "相對濕度": "humidity", "RelativeHumidity": "humidity", "RH": "humidity",
    "體感溫度": "feels", "ApparentTemperature": "feels", "AT": "feels",
}
def _cwa_num(v):
    try:
        f = float(v)
        return f if -50 < f < 60 or f >= 0 else None
    except (TypeError, ValueError):
        return None
def parse_cwa(d):
    """解析 F-D0047 回傳 -> {鄉鎮名: {YYYY-MM-DDTHH: {temp,pop,...}}}。
    逐 3 小時時段展開到涵蓋的每個小時；schema 大小寫新舊版都處理。"""
    out = {}
    records = d.get("records") or {}
    locs = records.get("Locations") or records.get("locations") or []
    for group in locs:
        for loc in group.get("Location") or group.get("location") or []:
            name = loc.get("LocationName") or loc.get("locationName")
            if not name:
                continue
            hours = out.setdefault(name, {})
            for el in loc.get("WeatherElement") or loc.get("weatherElement") or []:
                field = CWA_ELEMENTS.get(el.get("ElementName") or el.get("elementName") or "")
                if not field:
                    continue
                for slot in el.get("Time") or el.get("time") or []:
                    start = slot.get("StartTime") or slot.get("startTime") or slot.get("DataTime") or slot.get("dataTime") or ""
                    end = slot.get("EndTime") or slot.get("endTime") or start
                    vals = slot.get("ElementValue") or slot.get("elementValue") or []
                    raw = None
                    if vals:
                        v0 = vals[0]
                        raw = next((v0[k] for k in v0 if k.lower() not in ("measures",)), None) if isinstance(v0, dict) else v0
                    num = _cwa_num(raw)
                    if num is None or len(start) < 13:
                        continue
                    try:
                        t0 = datetime.fromisoformat(start[:19]); t1 = datetime.fromisoformat(end[:19])
                    except ValueError:
                        continue
                    t = t0.replace(minute=0, second=0)
                    while t < t1 or t == t0.replace(minute=0, second=0):
                        hours.setdefault(t.strftime("%Y-%m-%dT%H"), {})[field] = num
                        t += timedelta(hours=1)
                        if t > t0 + timedelta(hours=12):
                            break
    return out
def fetch_cwa():
    """中央氣象署苗栗鄉鎮預報；沒 CWA_API_KEY 或失敗回 {}（不影響其他來源）。"""
    key = os.environ.get("CWA_API_KEY", "").strip()
    if not key:
        print("CWA skip: no CWA_API_KEY")
        return {}
    try:
        q = urllib.parse.urlencode({"Authorization": key, "format": "JSON"})
        d = get("https://opendata.cwa.gov.tw/api/v1/rest/datastore/F-D0047-013?" + q)
        parsed = parse_cwa(d)
        print("CWA towns:", len(parsed))
        return parsed
    except Exception as e:
        print("CWA fail:", type(e).__name__)  # 不印例外全文，避免 URL 含 key 外洩到 log
        return {}

def med(vals):
    vals = [v for v in vals if v is not None]
    return round(statistics.median(vals), 1) if vals else None

def spread(vals):
    vals = [v for v in vals if v is not None]
    return [round(min(vals), 1), round(max(vals), 1)] if len(vals) > 1 else None

def majority(vals):
    """多數決；平票取先出現者（best_match 優先），與前端一致。無值回 None。"""
    vals = [v for v in vals if v is not None]
    if not vals:
        return None
    counts = {v: vals.count(v) for v in set(vals)}
    return next(v for v in vals if counts[v] == max(counts.values()))

def first_not_none(*vals):
    """第一個非 None 值（中位數剛好 0 時不能被 or 換掉）。"""
    return next((v for v in vals if v is not None), None)

def build_town(name, lat, lon, cwa=None):
    d, met = fetch_om(lat, lon), fetch_met(lat, lon)
    cur, h = d["current"], d["hourly"]
    def hv(var, i):
        """四模型欄位，缺欄位/缺值回 None 不丟例外。"""
        return [h[f"{var}_{m}"][i] if f"{var}_{m}" in h and i < len(h[f"{var}_{m}"]) else None
                for m in MODELS]
    now = (cur.get("time") or h["time"][0])[:13]
    start = next((i for i, t in enumerate(h["time"]) if t[:13] >= now), 0)
    hourly, cur_temps = [], []
    for i in range(start, min(start + 48, len(h["time"]))):
        key = h["time"][i][:13]
        temps = hv("temperature_2m", i)
        if met.get(key, (None, None))[0] is not None:
            temps.append(met[key][0])
        cwa_h = (cwa or {}).get(key, {})
        if cwa_h.get("temp") is not None:
            temps.append(cwa_h["temp"])
        if i == start:
            cur_temps = temps
        prec_h = hv("precipitation", i)
        if met.get(key, (None, None))[1] is not None:
            prec_h.append(met[key][1])
        is_day_h = h.get("is_day_best_match") or []
        hourly.append({
            "time": h["time"][i], "temp": med(temps), "temp_range": spread(temps),
            "pop": med(hv("precipitation_probability", i) + ([cwa_h["pop"]] if cwa_h.get("pop") is not None else [])), "precip": med(prec_h),
            "code": majority(hv("weather_code", i)), "wind": med(hv("wind_speed_10m", i)),
            "is_day": is_day_h[i] if i < len(is_day_h) else cur.get("is_day"),
            "n": len([t for t in temps if t is not None]),
        })
    def hmed(var):
        return med(hv(var, start))
    precips = hv("precipitation", start)
    if met.get(now, (None, None))[1] is not None:
        precips.append(met[now][1])
    town = {
        "name": name, "lat": lat, "lon": lon,
        "current": {"time": cur.get("time") or h["time"][start],
                    "temp": first_not_none(med(cur_temps), cur.get("temperature_2m")),
                    "temp_range": spread(cur_temps),
                    "n_sources": len([t for t in cur_temps if t is not None]),
                    "humidity": first_not_none(hmed("relative_humidity_2m"), cur.get("relative_humidity_2m")),
                    "feels": first_not_none(hmed("apparent_temperature"), cur.get("apparent_temperature")),
                    "precip": first_not_none(med(precips), cur.get("precipitation")),
                    "code": first_not_none(majority(hv("weather_code", start)), cur.get("weather_code")),
                    "wind": first_not_none(hmed("wind_speed_10m"), cur.get("wind_speed_10m")),
                    "wind_dir": cur.get("wind_direction_10m"),
                    "is_day": cur.get("is_day")},
        "hourly": hourly,
    }
    print(name, town["current"]["temp"], town["current"]["temp_range"],
          "sources", len(cur_temps), "hourly", len(hourly))
    return town

def main():
    # 先讀舊資料：某鄉鎮這輪抓失敗就沿用它的舊資料，不讓整批 18 鄉鎮一起變舊
    old_towns = {}
    if os.path.exists("weather-data.json"):
        try:
            with open("weather-data.json", encoding="utf-8") as f:
                old_towns = {t["name"]: t for t in json.load(f).get("towns", [])}
        except Exception as e:
            print("old weather-data.json unreadable:", e)
    # 18 鄉鎮並行抓（6 執行緒）：序列抓最壞耗時會超過每小時排程間隔，
    # 並行後最壞約 3 輪 × 單鄉鎮最壞（兩來源各 48 秒）≈ 5 分鐘內。
    # executor.map 保證結果順序與 TOWNS 一致。
    cwa_all = fetch_cwa()
    def build_or_old(town):
        name, lat, lon = town
        try:
            return build_town(name, lat, lon, cwa_all.get(name)), None
        except Exception as e:
            print("TOWN FAIL", name, e)
            return old_towns.get(name), name  # 沿用舊資料，前端照常顯示 18 鄉鎮
    with ThreadPoolExecutor(max_workers=6) as ex:
        results = list(ex.map(build_or_old, TOWNS))
    towns = [t for t, _ in results if t is not None]
    failed = [name for _, name in results if name]
    if len(failed) == len(TOWNS):
        # 全失敗：不寫檔、不蓋新 updated_at，exit 1 讓 workflow 失敗可見；
        # 舊檔原封保留，前端過期橫幅才會正確觸發（不假裝更新成功）
        print("all towns failed, keep old weather-data.json untouched")
        sys.exit(1)
    out = {"updated_at": datetime.now(timezone(timedelta(hours=8))).isoformat(timespec="seconds"),
           "source": ("Open-Meteo（ECMWF/GFS/JMA/最佳匹配）＋ MET Norway ＋ 中央氣象署鄉鎮預報，多來源中位數合併"
                      if cwa_all else "Open-Meteo（ECMWF/GFS/JMA/最佳匹配）＋ MET Norway，多來源中位數合併"),
           "towns": towns}
    if failed:
        out["partial_failures"] = failed
    with open("weather-data.json", "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, separators=(",", ":"))
    print("written weather-data.json", out["updated_at"], "failed:", failed or "none")

if __name__ == "__main__":
    main()
