#!/usr/bin/env python3
"""抓 Open-Meteo 苗栗縣 18 鄉鎮市天氣，產生 weather-data.json（免金鑰）。"""
import json, urllib.request, urllib.parse
from datetime import datetime, timezone, timedelta

TOWNS = [
    ("苗栗市",24.5602,120.8214),("苑裡鎮",24.4436,120.6550),("通霄鎮",24.4886,120.6783),
    ("竹南鎮",24.6870,120.8789),("頭份市",24.6963,120.9086),("後龍鎮",24.6167,120.7833),
    ("卓蘭鎮",24.3167,120.8333),("大湖鄉",24.4333,120.8667),("公館鄉",24.5000,120.8333),
    ("銅鑼鄉",24.4833,120.7833),("南庄鄉",24.6000,120.9833),("頭屋鄉",24.5833,120.8833),
    ("三義鄉",24.4167,120.7667),("西湖鄉",24.5667,120.7500),("造橋鄉",24.6333,120.8667),
    ("三灣鄉",24.6667,120.9500),("獅潭鄉",24.5333,120.9167),("泰安鄉",24.4500,121.0167),
]

def fetch(lat, lon):
    q = urllib.parse.urlencode({
        "latitude": lat, "longitude": lon, "timezone": "Asia/Taipei",
        "forecast_days": 4,
        "current": "temperature_2m,relative_humidity_2m,apparent_temperature,precipitation,weather_code,wind_speed_10m,wind_direction_10m,is_day",
        "hourly": "temperature_2m,precipitation_probability,precipitation,weather_code,wind_speed_10m,is_day",
    })
    req = urllib.request.Request("https://api.open-meteo.com/v1/forecast?" + q,
                                 headers={"User-Agent": "chung0930-weather/1.0"})
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.load(r)

def main():
    out = {"updated_at": datetime.now(timezone(timedelta(hours=8))).isoformat(timespec="seconds"),
           "source": "Open-Meteo", "towns": []}
    for name, lat, lon in TOWNS:
        d = fetch(lat, lon)
        cur, h = d["current"], d["hourly"]
        now = cur["time"][:13]  # YYYY-MM-DDTHH
        start = next((i for i, t in enumerate(h["time"]) if t[:13] >= now), 0)
        hourly = [{
            "time": h["time"][i], "temp": h["temperature_2m"][i],
            "pop": h["precipitation_probability"][i], "precip": h["precipitation"][i],
            "code": h["weather_code"][i], "wind": h["wind_speed_10m"][i], "is_day": h["is_day"][i],
        } for i in range(start, min(start + 48, len(h["time"])))]
        out["towns"].append({
            "name": name, "lat": lat, "lon": lon,
            "current": {"time": cur["time"], "temp": cur["temperature_2m"],
                        "humidity": cur["relative_humidity_2m"], "feels": cur["apparent_temperature"],
                        "precip": cur["precipitation"], "code": cur["weather_code"],
                        "wind": cur["wind_speed_10m"], "wind_dir": cur["wind_direction_10m"],
                        "is_day": cur["is_day"]},
            "hourly": hourly,
        })
        print(name, cur["temperature_2m"], "code", cur["weather_code"], "hourly", len(hourly))
    with open("weather-data.json", "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, separators=(",", ":"))
    print("written weather-data.json", out["updated_at"])

if __name__ == "__main__":
    main()
