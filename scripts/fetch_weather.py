#!/usr/bin/env python3
"""苗栗縣 18 鄉鎮市天氣：多來源交叉比對合併，產生 weather-data.json（免金鑰）。

來源：Open-Meteo 四個模型（best_match / ECMWF / GFS / JMA）＋ MET Norway。
合併：溫度取中位數並保留範圍（分歧大時前端標示），降雨機率取中位數，
天氣代碼取多數決；相同/相近資訊合併成一筆呈現。
"""
import json, statistics, time, urllib.request, urllib.parse
from collections import Counter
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
    last = None
    for attempt in range(3):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=30) as r:
                return json.load(r)
        except Exception as e:
            last = e; time.sleep(2 * (attempt + 1))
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
    """MET Norway 逐時：回傳 {台北時間 YYYY-MM-DDTHH: (temp, precip_mm)}，失敗回 {}。"""
    try:
        d = get(f"https://api.met.no/weatherapi/locationforecast/2.0/compact?lat={lat}&lon={lon}")
    except Exception as e:
        print("MET fail", lat, lon, e)
        return {}
    out = {}
    for ts in d["properties"]["timeseries"]:
        t = datetime.fromisoformat(ts["time"].replace("Z", "+00:00")).astimezone(
            timezone(timedelta(hours=8))).strftime("%Y-%m-%dT%H")
        det = ts["data"]["instant"]["details"]
        nxt = ts["data"].get("next_1_hours", {}).get("details", {})
        out[t] = (det.get("air_temperature"), nxt.get("precipitation_amount"))
    return out

def med(vals):
    vals = [v for v in vals if v is not None]
    return round(statistics.median(vals), 1) if vals else None

def spread(vals):
    vals = [v for v in vals if v is not None]
    return [round(min(vals), 1), round(max(vals), 1)] if len(vals) > 1 else None

def majority(vals):
    vals = [v for v in vals if v is not None]
    return Counter(vals).most_common(1)[0][0] if vals else 3

def main():
    out = {"updated_at": datetime.now(timezone(timedelta(hours=8))).isoformat(timespec="seconds"),
           "source": "Open-Meteo（ECMWF/GFS/JMA/最佳匹配）＋ MET Norway，多來源中位數合併",
           "towns": []}
    for name, lat, lon in TOWNS:
        d, met = fetch_om(lat, lon), fetch_met(lat, lon)
        cur, h = d["current"], d["hourly"]
        now = cur["time"][:13]
        start = next((i for i, t in enumerate(h["time"]) if t[:13] >= now), 0)
        hourly, cur_temps = [], []
        for i in range(start, min(start + 48, len(h["time"]))):
            key = h["time"][i][:13]
            temps = [h[f"temperature_2m_{m}"][i] for m in MODELS]
            if key in met and met[key][0] is not None:
                temps.append(met[key][0])
            if i == start:
                cur_temps = temps
            pops = [h[f"precipitation_probability_{m}"][i] for m in MODELS
                    if f"precipitation_probability_{m}" in h]
            codes = [h[f"weather_code_{m}"][i] for m in MODELS if f"weather_code_{m}" in h]
            prec_h = [h[f"precipitation_{m}"][i] for m in MODELS if f"precipitation_{m}" in h]
            if met.get(key, (None, None))[1] is not None:
                prec_h.append(met[key][1])
            hourly.append({
                "time": h["time"][i], "temp": med(temps), "temp_range": spread(temps),
                "pop": med(pops), "precip": med(prec_h),
                "code": majority(codes), "wind": med([h[f"wind_speed_10m_{m}"][i] for m in MODELS if f"wind_speed_10m_{m}" in h]),
                "is_day": h[f"is_day_best_match"][i], "n": len([t for t in temps if t is not None]),
            })
        def hmed(var):
            return med([h[f"{var}_{m}"][start] for m in MODELS if f"{var}_{m}" in h])
        precips = [h[f"precipitation_{m}"][start] for m in MODELS if f"precipitation_{m}" in h]
        if met.get(now, (None, None))[1] is not None:
            precips.append(met[now][1])
        codes_now = [h[f"weather_code_{m}"][start] for m in MODELS if f"weather_code_{m}" in h]
        out["towns"].append({
            "name": name, "lat": lat, "lon": lon,
            "current": {"time": cur["time"], "temp": med(cur_temps) or cur["temperature_2m"],
                        "temp_range": spread(cur_temps), "n_sources": len([t for t in cur_temps if t is not None]),
                        "humidity": hmed("relative_humidity_2m") or cur["relative_humidity_2m"],
                        "feels": hmed("apparent_temperature") or cur["apparent_temperature"],
                        "precip": med(precips) if precips else cur["precipitation"],
                        "code": majority(codes_now) if codes_now else cur["weather_code"],
                        "wind": hmed("wind_speed_10m") or cur["wind_speed_10m"],
                        "wind_dir": cur["wind_direction_10m"],
                        "is_day": cur["is_day"]},
            "hourly": hourly,
        })
        print(name, out["towns"][-1]["current"]["temp"], out["towns"][-1]["current"]["temp_range"],
              "sources", len(cur_temps), "hourly", len(hourly))
    with open("weather-data.json", "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, separators=(",", ":"))
    print("written weather-data.json", out["updated_at"])

if __name__ == "__main__":
    main()
