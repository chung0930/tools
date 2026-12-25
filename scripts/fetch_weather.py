#!/usr/bin/env python3
"""全台 22 縣市 368 鄉鎮市區天氣：多來源交叉比對合併，產生 weather-data.json。

來源：Open-Meteo 三個模型（ECMWF / GFS / JMA，批次座標請求；best_match 是
綜合模型、與其他模型重複計額度，2026-12-21 429 後拿掉省額度）
＋ MET Norway（逐點、節流並行），有環境變數 CWA_API_KEY 時再加中央氣象署
各縣市鄉鎮預報（F-D0047 系列，溫度/降雨機率參與中位數）作第 6 來源；
沒 key 自動跳過。key 只放 GitHub Actions secret，絕不寫進 repo 或前端。
合併：溫度取中位數並保留範圍，降雨機率取中位數，天氣代碼取多數決。
輸出 format=2 緊湊格式：times 共用一份，hourly 每筆是陣列
[temp,範圍低,範圍高,pop,precip,code,wind,is_day,來源數]，
368 鄉鎮 x 48 小時約 0.6MB（gzip 後約 0.15MB），前端解碼還原。
鄉鎮座標：內政部鄉鎮市區界圖中心點（taiwan-atlas 2021.9.20 轉製），
苗栗 18 鄉鎮沿用原手選座標。
免責：多模型合併僅供參考，實際天氣以中央氣象署官方預報為準。
"""
import builtins, functools, gzip, hashlib, json, os, random, re, statistics, sys, threading, time, urllib.request, urllib.parse, urllib.error
from concurrent.futures import ThreadPoolExecutor, as_completed
print = functools.partial(builtins.print, flush=True)  # 進度即時輸出，不被緩衝
from datetime import datetime, timezone, timedelta

# (縣市, 鄉鎮市區, 緯度, 經度) 共 368 筆，依縣市北到南
TOWNS = [
    ("基隆市","中正區",25.1403,121.7803),
    ("基隆市","七堵區",25.1097,121.6836),
    ("基隆市","暖暖區",25.081,121.7448),
    ("基隆市","仁愛區",25.1198,121.7434),
    ("基隆市","中山區",25.1503,121.7308),
    ("基隆市","安樂區",25.1416,121.7079),
    ("基隆市","信義區",25.1257,121.7729),
    ("臺北市","松山區",25.0598,121.5577),
    ("臺北市","信義區",25.0308,121.5717),
    ("臺北市","大安區",25.0269,121.5434),
    ("臺北市","中山區",25.0699,121.5383),
    ("臺北市","中正區",25.0325,121.5198),
    ("臺北市","大同區",25.064,121.5132),
    ("臺北市","萬華區",25.0294,121.4974),
    ("臺北市","文山區",24.9887,121.574),
    ("臺北市","南港區",25.0361,121.6098),
    ("臺北市","內湖區",25.0838,121.5924),
    ("臺北市","士林區",25.1256,121.5509),
    ("臺北市","北投區",25.1482,121.5178),
    ("新北市","板橋區",25.0117,121.4577),
    ("新北市","三重區",25.0698,121.4895),
    ("新北市","中和區",24.991,121.4942),
    ("新北市","永和區",25.0069,121.5159),
    ("新北市","新莊區",25.0359,121.4368),
    ("新北市","新店區",24.9305,121.5317),
    ("新北市","樹林區",24.9799,121.4011),
    ("新北市","鶯歌區",24.9567,121.3466),
    ("新北市","三峽區",24.8822,121.4163),
    ("新北市","淡水區",25.1904,121.4636),
    ("新北市","汐止區",25.0734,121.6547),
    ("新北市","瑞芳區",25.0985,121.8236),
    ("新北市","土城區",24.9644,121.4457),
    ("新北市","蘆洲區",25.088,121.4705),
    ("新北市","五股區",25.0962,121.4332),
    ("新北市","泰山區",25.0556,121.4163),
    ("新北市","林口區",25.1004,121.3525),
    ("新北市","深坑區",24.9977,121.62),
    ("新北市","石碇區",24.9473,121.6472),
    ("新北市","坪林區",24.9111,121.7242),
    ("新北市","三芝區",25.2321,121.5148),
    ("新北市","石門區",25.2656,121.5693),
    ("新北市","八里區",25.1382,121.4129),
    ("新北市","平溪區",25.0262,121.7579),
    ("新北市","雙溪區",24.9969,121.8328),
    ("新北市","貢寮區",25.0256,121.9191),
    ("新北市","金山區",25.2176,121.6056),
    ("新北市","萬里區",25.176,121.6443),
    ("新北市","烏來區",24.7883,121.5415),
    ("桃園市","桃園區",25.0005,121.2997),
    ("桃園市","中壢區",24.98,121.2147),
    ("桃園市","大溪區",24.868,121.2964),
    ("桃園市","楊梅區",24.9183,121.1292),
    ("桃園市","蘆竹區",25.061,121.2831),
    ("桃園市","大園區",25.0651,121.2112),
    ("桃園市","龜山區",25.0243,121.3569),
    ("桃園市","八德區",24.9497,121.2913),
    ("桃園市","龍潭區",24.8507,121.2118),
    ("桃園市","平鎮區",24.9213,121.214),
    ("桃園市","新屋區",24.9727,121.0662),
    ("桃園市","觀音區",25.0275,121.1142),
    ("桃園市","復興區",24.7296,121.3755),
    ("新竹市","東區",24.7904,120.9926),
    ("新竹市","北區",24.8255,120.947),
    ("新竹市","香山區",24.7705,120.9222),
    ("新竹縣","竹北市",24.8385,120.9941),
    ("新竹縣","竹東鎮",24.7309,121.0753),
    ("新竹縣","新埔鎮",24.8414,121.094),
    ("新竹縣","關西鎮",24.7852,121.1866),
    ("新竹縣","湖口鄉",24.8858,121.0517),
    ("新竹縣","新豐鄉",24.9075,120.9947),
    ("新竹縣","芎林鄉",24.7658,121.1046),
    ("新竹縣","橫山鄉",24.7079,121.147),
    ("新竹縣","北埔鄉",24.6722,121.0643),
    ("新竹縣","寶山鄉",24.737,120.9992),
    ("新竹縣","峨眉鄉",24.6782,121.0111),
    ("新竹縣","尖石鄉",24.595,121.282),
    ("新竹縣","五峰鄉",24.5782,121.139),
    ("苗栗縣","苗栗市",24.5602,120.8214),
    ("苗栗縣","苑裡鎮",24.4436,120.655),
    ("苗栗縣","通霄鎮",24.4886,120.6783),
    ("苗栗縣","竹南鎮",24.687,120.8789),
    ("苗栗縣","頭份市",24.6963,120.9086),
    ("苗栗縣","後龍鎮",24.6167,120.7833),
    ("苗栗縣","卓蘭鎮",24.3167,120.8333),
    ("苗栗縣","大湖鄉",24.4333,120.8667),
    ("苗栗縣","公館鄉",24.5,120.8333),
    ("苗栗縣","銅鑼鄉",24.4833,120.7833),
    ("苗栗縣","南庄鄉",24.6,120.9833),
    ("苗栗縣","頭屋鄉",24.5833,120.8833),
    ("苗栗縣","三義鄉",24.4167,120.7667),
    ("苗栗縣","西湖鄉",24.5667,120.75),
    ("苗栗縣","造橋鄉",24.6333,120.8667),
    ("苗栗縣","三灣鄉",24.6667,120.95),
    ("苗栗縣","獅潭鄉",24.5333,120.9167),
    ("苗栗縣","泰安鄉",24.45,121.0167),
    ("臺中市","中區",24.1417,120.6806),
    ("臺中市","東區",24.1373,120.697),
    ("臺中市","南區",24.1212,120.6645),
    ("臺中市","西區",24.1439,120.6647),
    ("臺中市","北區",24.1588,120.6806),
    ("臺中市","西屯區",24.1831,120.6268),
    ("臺中市","南屯區",24.1416,120.6178),
    ("臺中市","北屯區",24.1841,120.7362),
    ("臺中市","豐原區",24.2501,120.7375),
    ("臺中市","東勢區",24.2497,120.8401),
    ("臺中市","大甲區",24.3781,120.636),
    ("臺中市","清水區",24.2941,120.5763),
    ("臺中市","沙鹿區",24.2344,120.5838),
    ("臺中市","梧棲區",24.2455,120.5303),
    ("臺中市","后里區",24.3097,120.7146),
    ("臺中市","神岡區",24.2657,120.6734),
    ("臺中市","潭子區",24.2119,120.7111),
    ("臺中市","大雅區",24.227,120.6412),
    ("臺中市","新社區",24.1778,120.8313),
    ("臺中市","石岡區",24.265,120.7904),
    ("臺中市","外埔區",24.3356,120.665),
    ("臺中市","大安區",24.3646,120.5901),
    ("臺中市","烏日區",24.0841,120.6293),
    ("臺中市","大肚區",24.1448,120.5543),
    ("臺中市","龍井區",24.2011,120.5251),
    ("臺中市","霧峰區",24.0435,120.7201),
    ("臺中市","太平區",24.1149,120.7734),
    ("臺中市","大里區",24.096,120.6927),
    ("臺中市","和平區",24.276,121.1407),
    ("彰化縣","彰化市",24.0754,120.5694),
    ("彰化縣","鹿港鎮",24.0841,120.4264),
    ("彰化縣","和美鎮",24.1138,120.5112),
    ("彰化縣","線西鄉",24.1377,120.4419),
    ("彰化縣","伸港鄉",24.1706,120.474),
    ("彰化縣","福興鄉",24.033,120.4228),
    ("彰化縣","秀水鄉",24.0326,120.5041),
    ("彰化縣","花壇鄉",24.0302,120.5598),
    ("彰化縣","芬園鄉",24.0063,120.6295),
    ("彰化縣","員林市",23.9566,120.5931),
    ("彰化縣","溪湖鎮",23.9518,120.4832),
    ("彰化縣","田中鎮",23.8574,120.5904),
    ("彰化縣","大村鄉",23.9922,120.5587),
    ("彰化縣","埔鹽鄉",23.9921,120.4594),
    ("彰化縣","埔心鄉",23.9529,120.5343),
    ("彰化縣","永靖鄉",23.9215,120.5416),
    ("彰化縣","社頭鄉",23.9055,120.6022),
    ("彰化縣","二水鄉",23.8093,120.6286),
    ("彰化縣","北斗鎮",23.8677,120.5332),
    ("彰化縣","二林鎮",23.9163,120.4042),
    ("彰化縣","田尾鄉",23.9006,120.5223),
    ("彰化縣","埤頭鄉",23.8824,120.4676),
    ("彰化縣","芳苑鄉",23.9579,120.3408),
    ("彰化縣","大城鄉",23.8594,120.2953),
    ("彰化縣","竹塘鄉",23.8507,120.4137),
    ("彰化縣","溪州鄉",23.8273,120.5225),
    ("南投縣","南投市",23.9218,120.6788),
    ("南投縣","埔里鎮",23.979,120.9626),
    ("南投縣","草屯鎮",23.9834,120.7321),
    ("南投縣","竹山鎮",23.6982,120.7101),
    ("南投縣","集集鎮",23.8371,120.7853),
    ("南投縣","名間鄉",23.8512,120.6774),
    ("南投縣","鹿谷鄉",23.7379,120.7815),
    ("南投縣","中寮鄉",23.906,120.786),
    ("南投縣","魚池鄉",23.8761,120.9257),
    ("南投縣","國姓鄉",24.0313,120.8675),
    ("南投縣","水里鄉",23.7963,120.8623),
    ("南投縣","信義鄉",23.6556,121.0214),
    ("南投縣","仁愛鄉",24.0287,121.1445),
    ("雲林縣","斗六市",23.7066,120.5601),
    ("雲林縣","斗南鎮",23.6707,120.4826),
    ("雲林縣","虎尾鎮",23.7167,120.4293),
    ("雲林縣","西螺鎮",23.7795,120.4581),
    ("雲林縣","土庫鎮",23.6912,120.3647),
    ("雲林縣","北港鎮",23.5923,120.294),
    ("雲林縣","古坑鄉",23.6256,120.6117),
    ("雲林縣","大埤鄉",23.6457,120.4256),
    ("雲林縣","莿桐鄉",23.7698,120.529),
    ("雲林縣","林內鄉",23.7559,120.6155),
    ("雲林縣","二崙鄉",23.7927,120.3965),
    ("雲林縣","崙背鄉",23.7786,120.334),
    ("雲林縣","麥寮鄉",23.7918,120.2386),
    ("雲林縣","東勢鄉",23.6962,120.2564),
    ("雲林縣","褒忠鄉",23.7162,120.3116),
    ("雲林縣","臺西鄉",23.7159,120.2059),
    ("雲林縣","元長鄉",23.6425,120.3279),
    ("雲林縣","四湖鄉",23.6463,120.1938),
    ("雲林縣","口湖鄉",23.5735,120.1713),
    ("雲林縣","水林鄉",23.5617,120.2353),
    ("嘉義市","東區",23.4815,120.471),
    ("嘉義市","西區",23.4796,120.4249),
    ("嘉義縣","太保市",23.473,120.3439),
    ("嘉義縣","朴子市",23.4461,120.2538),
    ("嘉義縣","布袋鎮",23.3751,120.1773),
    ("嘉義縣","大林鎮",23.599,120.4808),
    ("嘉義縣","民雄鄉",23.5427,120.4443),
    ("嘉義縣","溪口鄉",23.5936,120.401),
    ("嘉義縣","新港鄉",23.5459,120.3483),
    ("嘉義縣","六腳鄉",23.5102,120.2715),
    ("嘉義縣","東石鄉",23.469,120.174),
    ("嘉義縣","義竹鄉",23.3459,120.224),
    ("嘉義縣","鹿草鄉",23.4082,120.3046),
    ("嘉義縣","水上鄉",23.4292,120.4147),
    ("嘉義縣","中埔鄉",23.4042,120.5365),
    ("嘉義縣","竹崎鄉",23.5038,120.5966),
    ("嘉義縣","梅山鄉",23.5554,120.6388),
    ("嘉義縣","番路鄉",23.4278,120.6075),
    ("嘉義縣","大埔鄉",23.2886,120.5897),
    ("嘉義縣","阿里山鄉",23.4409,120.7596),
    ("臺南市","新營區",23.3016,120.2954),
    ("臺南市","鹽水區",23.2981,120.2483),
    ("臺南市","白河區",23.3514,120.4579),
    ("臺南市","柳營區",23.2689,120.355),
    ("臺南市","後壁區",23.3621,120.3485),
    ("臺南市","東山區",23.2784,120.4442),
    ("臺南市","麻豆區",23.1826,120.2413),
    ("臺南市","下營區",23.2312,120.2648),
    ("臺南市","六甲區",23.2273,120.38),
    ("臺南市","官田區",23.1911,120.348),
    ("臺南市","大內區",23.1449,120.3988),
    ("臺南市","佳里區",23.1671,120.1786),
    ("臺南市","學甲區",23.2523,120.1842),
    ("臺南市","西港區",23.125,120.2002),
    ("臺南市","七股區",23.1231,120.0992),
    ("臺南市","將軍區",23.2086,120.127),
    ("臺南市","北門區",23.2786,120.1257),
    ("臺南市","新化區",23.034,120.3358),
    ("臺南市","善化區",23.1404,120.2988),
    ("臺南市","新市區",23.0833,120.2924),
    ("臺南市","安定區",23.0998,120.2296),
    ("臺南市","山上區",23.097,120.371),
    ("臺南市","玉井區",23.1149,120.461),
    ("臺南市","楠西區",23.179,120.517),
    ("臺南市","南化區",23.1152,120.5442),
    ("臺南市","左鎮區",23.0262,120.4124),
    ("臺南市","仁德區",22.9414,120.2419),
    ("臺南市","歸仁區",22.9469,120.2931),
    ("臺南市","關廟區",22.9559,120.3343),
    ("臺南市","龍崎區",22.9549,120.387),
    ("臺南市","永康區",23.0274,120.2543),
    ("臺南市","東區",22.9819,120.2282),
    ("臺南市","南區",22.9558,120.1899),
    ("臺南市","北區",23.0101,120.2059),
    ("臺南市","安南區",23.0488,120.1526),
    ("臺南市","安平區",22.9898,120.1642),
    ("臺南市","中西區",22.9953,120.1935),
    ("高雄市","鹽埕區",22.6243,120.2843),
    ("高雄市","鼓山區",22.6503,120.2741),
    ("高雄市","左營區",22.6838,120.2953),
    ("高雄市","楠梓區",22.721,120.3008),
    ("高雄市","三民區",22.6499,120.3179),
    ("高雄市","新興區",22.63,120.3067),
    ("高雄市","前金區",22.6271,120.2945),
    ("高雄市","苓雅區",22.6237,120.3209),
    ("高雄市","前鎮區",22.5928,120.3147),
    ("高雄市","旗津區",22.585,120.2865),
    ("高雄市","小港區",22.5482,120.3542),
    ("高雄市","鳳山區",22.6138,120.3554),
    ("高雄市","林園區",22.5052,120.3982),
    ("高雄市","大寮區",22.5929,120.4111),
    ("高雄市","大樹區",22.7111,120.4254),
    ("高雄市","大社區",22.7399,120.3708),
    ("高雄市","仁武區",22.7013,120.3605),
    ("高雄市","鳥松區",22.6626,120.3728),
    ("高雄市","岡山區",22.8065,120.3004),
    ("高雄市","橋頭區",22.7526,120.3006),
    ("高雄市","燕巢區",22.7878,120.3708),
    ("高雄市","田寮區",22.8639,120.3959),
    ("高雄市","阿蓮區",22.8703,120.3211),
    ("高雄市","路竹區",22.8574,120.266),
    ("高雄市","湖內區",22.8933,120.2259),
    ("高雄市","茄萣區",22.8823,120.1979),
    ("高雄市","永安區",22.8219,120.2257),
    ("高雄市","彌陀區",22.7794,120.2394),
    ("高雄市","梓官區",22.7482,120.2593),
    ("高雄市","旗山區",22.8651,120.4755),
    ("高雄市","美濃區",22.9002,120.5635),
    ("高雄市","六龜區",23.0089,120.6579),
    ("高雄市","甲仙區",23.1166,120.6233),
    ("高雄市","杉林區",22.9971,120.5622),
    ("高雄市","內門區",22.9566,120.4718),
    ("高雄市","茂林區",22.92,120.7524),
    ("高雄市","桃源區",23.2252,120.8525),
    ("高雄市","那瑪夏區",23.2634,120.7211),
    ("屏東縣","屏東市",22.6648,120.48),
    ("屏東縣","潮州鎮",22.5365,120.5568),
    ("屏東縣","東港鎮",22.4627,120.4752),
    ("屏東縣","恆春鎮",21.9846,120.7637),
    ("屏東縣","萬丹鄉",22.5882,120.477),
    ("屏東縣","長治鄉",22.6947,120.556),
    ("屏東縣","麟洛鄉",22.6489,120.53),
    ("屏東縣","九如鄉",22.7318,120.4845),
    ("屏東縣","里港鄉",22.7986,120.5061),
    ("屏東縣","鹽埔鄉",22.7426,120.5694),
    ("屏東縣","高樹鄉",22.81,120.6018),
    ("屏東縣","萬巒鄉",22.5825,120.6018),
    ("屏東縣","內埔鄉",22.6513,120.5888),
    ("屏東縣","竹田鄉",22.5897,120.5279),
    ("屏東縣","新埤鄉",22.4869,120.5846),
    ("屏東縣","枋寮鄉",22.4034,120.5976),
    ("屏東縣","新園鄉",22.5161,120.4497),
    ("屏東縣","崁頂鄉",22.5154,120.5007),
    ("屏東縣","林邊鄉",22.4401,120.5114),
    ("屏東縣","南州鄉",22.4799,120.518),
    ("屏東縣","佳冬鄉",22.4291,120.5469),
    ("屏東縣","琉球鄉",22.3402,120.3712),
    ("屏東縣","車城鄉",22.0794,120.7426),
    ("屏東縣","滿州鄉",22.0493,120.844),
    ("屏東縣","枋山鄉",22.2669,120.658),
    ("屏東縣","三地門鄉",22.798,120.6865),
    ("屏東縣","霧臺鄉",22.76,120.8008),
    ("屏東縣","瑪家鄉",22.6712,120.6799),
    ("屏東縣","泰武鄉",22.6042,120.6918),
    ("屏東縣","來義鄉",22.5017,120.6857),
    ("屏東縣","春日鄉",22.4041,120.6976),
    ("屏東縣","獅子鄉",22.2609,120.7357),
    ("屏東縣","牡丹鄉",22.1556,120.8175),
    ("宜蘭縣","宜蘭市",24.7503,121.757),
    ("宜蘭縣","羅東鎮",24.6789,121.7702),
    ("宜蘭縣","蘇澳鎮",24.5565,121.8363),
    ("宜蘭縣","頭城鎮",24.9026,121.8431),
    ("宜蘭縣","礁溪鄉",24.8115,121.7347),
    ("宜蘭縣","壯圍鄉",24.7519,121.8018),
    ("宜蘭縣","員山鄉",24.7421,121.6612),
    ("宜蘭縣","冬山鄉",24.6422,121.7603),
    ("宜蘭縣","五結鄉",24.6891,121.8061),
    ("宜蘭縣","三星鄉",24.6678,121.6643),
    ("宜蘭縣","大同鄉",24.5449,121.5153),
    ("宜蘭縣","南澳鄉",24.4413,121.666),
    ("花蓮縣","花蓮市",23.9968,121.6076),
    ("花蓮縣","鳳林鎮",23.7429,121.4685),
    ("花蓮縣","玉里鎮",23.3717,121.3608),
    ("花蓮縣","新城鄉",24.0562,121.6141),
    ("花蓮縣","吉安鄉",23.9555,121.5648),
    ("花蓮縣","壽豐鄉",23.8449,121.5345),
    ("花蓮縣","光復鄉",23.6465,121.4353),
    ("花蓮縣","豐濱鄉",23.5855,121.4947),
    ("花蓮縣","瑞穗鄉",23.5157,121.4074),
    ("花蓮縣","富里鄉",23.1968,121.2981),
    ("花蓮縣","秀林鄉",24.1238,121.481),
    ("花蓮縣","萬榮鄉",23.7264,121.3186),
    ("花蓮縣","卓溪鄉",23.3903,121.18),
    ("臺東縣","臺東市",22.7517,121.1105),
    ("臺東縣","成功鎮",23.1264,121.3541),
    ("臺東縣","關山鎮",23.0378,121.1765),
    ("臺東縣","卑南鄉",22.765,121.0016),
    ("臺東縣","鹿野鄉",22.9519,121.1571),
    ("臺東縣","池上鄉",23.0926,121.2185),
    ("臺東縣","東河鄉",22.9798,121.2518),
    ("臺東縣","長濱鄉",23.3345,121.4264),
    ("臺東縣","太麻里鄉",22.5914,120.98),
    ("臺東縣","大武鄉",22.3829,120.8982),
    ("臺東縣","綠島鄉",22.6597,121.4904),
    ("臺東縣","海端鄉",23.1149,121.0176),
    ("臺東縣","延平鄉",22.9035,120.9835),
    ("臺東縣","金峰鄉",22.5817,120.8571),
    ("臺東縣","達仁鄉",22.3846,120.8353),
    ("臺東縣","蘭嶼鄉",22.0472,121.5504),
    ("澎湖縣","馬公市",23.5494,119.5904),
    ("澎湖縣","湖西鄉",23.578,119.6449),
    ("澎湖縣","白沙鄉",23.6527,119.5883),
    ("澎湖縣","西嶼鄉",23.6059,119.5092),
    ("澎湖縣","望安鄉",23.3723,119.5009),
    ("澎湖縣","七美鄉",23.2083,119.4295),
    ("金門縣","金城鎮",24.4129,118.3134),
    ("金門縣","金沙鎮",24.488,118.4204),
    ("金門縣","金湖鎮",24.4134,118.4576),
    ("金門縣","金寧鄉",24.4571,118.328),
    ("金門縣","烈嶼鄉",24.433,118.2413),
    ("金門縣","烏坵鄉",24.9922,119.4512),
    ("連江縣","南竿鄉",26.1554,119.9344),
    ("連江縣","北竿鄉",26.2205,119.9882),
    ("連江縣","莒光鄉",25.9608,119.975),
    ("連江縣","東引鄉",26.3696,120.4903),
]
# OM 額度帳（免費：600/分、5000/時、10000/日，加權=地點×變數×模型/10，至少1/地點）：
# 舊版 9變數×4模型=3.6/地點，368鄉鎮一輪1325，16批16秒打完遠超600/分 -> 429元兇。
# 新版 8變數×3模型=2.4/地點，一輪883；快取12小時每天2輪=1766，頭份單點每輪2.4×72=173，
# 合計約1939/日（額度19%）；批次46地點=110/請求、間隔15秒 -> 約442/分 <600。
MODELS = ["ecmwf_ifs025", "gfs_seamless", "jma_seamless"]
UA = {"User-Agent": "chung0930-weather/2.0 github.com/chung0930/tools"}
# 中央氣象署 F-D0047 各縣市「未來 3 天逐 3 小時」代碼
CWA_CODES = {"宜蘭縣":"001","桃園市":"005","新竹縣":"009","苗栗縣":"013","彰化縣":"017",
    "南投縣":"021","雲林縣":"025","嘉義縣":"029","屏東縣":"033","臺東縣":"037",
    "花蓮縣":"041","澎湖縣":"045","基隆市":"049","新竹市":"053","嘉義市":"057",
    "臺北市":"061","高雄市":"065","新北市":"069","臺中市":"073","臺南市":"077",
    "連江縣":"081","金門縣":"085"}
# 優先鄉鎮：每輪先抓頭份、先推一版上線，再抓其餘 368 鄉鎮推完整版（鍾 2026-12-21）
PRIORITY_TOWN = ("苗栗縣", "頭份市")

DEADLINE = None  # main 設定：整輪上限 8 分鐘，超過就用已抓到的部分出檔（第三輪 35）
def past_deadline():
    return DEADLINE is not None and time.time() > DEADLINE

def progress(stage, done, total, ok=None, fail=None, overall=None):
    """機器可讀進度行，A53 網頁解析顯示進度條；同時人看得懂。"""
    pct = round(done * 100 / total) if total else 100
    parts = [f"PROGRESS stage={stage} done={done} total={total} percent={pct}"]
    if ok is not None: parts.append(f"ok={ok}")
    if fail is not None: parts.append(f"fail={fail}")
    if overall is not None: parts.append(f"overall={round(overall)}")
    print(" ".join(parts))

# --- 全域節流＋429 保護帳號優先 ---
# 原則：不要一次瘋狂請求。所有來源共用一個全域最小間隔（任何兩個請求
# 至少隔 GLOBAL_MIN_INTERVAL 秒），來源自己的間隔再取較大者；寧可慢、
# 寧可墊舊資料，不硬打。收到 429 長時間暫停該來源，其他來源繼續；
# 暫停超過本輪剩餘時間就放棄該來源用快取/墊底。
GLOBAL_MIN_INTERVAL = 1.0  # 秒；全域上限 1 req/s，循序請求不並行
SOURCE_MIN_INTERVAL = {"open-meteo": 15.0, "met": 1.0, "cwa": 1.0}  # 秒/請求；OM 15秒攤平加權分鐘額度(442/分<600)，其他來源不受影響
# 秒；配合 20 分鐘節奏：CWA 快取 30 分鐘＝約每兩輪才真抓一次，省額度防封
# OM 12小時：每天只真抓2輪省額度，頭份優先段每輪單點抓保持新鮮；CWA鄉鎮預報一天發布4次，快取2小時
SOURCE_CACHE_TTL = {"open-meteo": 12*3600, "met": 6*3600, "cwa": 2*3600,
    "cwa-alerts": 15*60,  # 警特報每輪(20分)抓1次，快取15分防重複打
    "cwa-weekly": 6*3600}  # 1週預報22縣市快取6小時，每天約88次，額度保守
class RateLimiter:
    def __init__(self):
        self.lock = threading.Lock()
        self.paused_until = {}
        self.strikes = {}
        self.next_ok = {}
        self.global_next_ok = 0.0
        self.request_count = 0
        self.first_request_at = None
        self.last_request_at = None
        self._wait_logged_at = {}
    def acquire(self, source):
        while True:
            with self.lock:
                now = time.time()
                wait = max(self.paused_until.get(source, 0) - now,
                           self.next_ok.get(source, 0) - now,
                           self.global_next_ok - now, 0)
                if wait <= 0:
                    if DEADLINE is not None and now > DEADLINE:
                        return False  # 已逾時不再發新請求，用已抓到的部分出檔
                    self.next_ok[source] = now + SOURCE_MIN_INTERVAL.get(source, GLOBAL_MIN_INTERVAL)
                    self.global_next_ok = now + GLOBAL_MIN_INTERVAL
                    self.request_count += 1
                    if self.first_request_at is None:
                        self.first_request_at = now
                    self.last_request_at = now
                    _rl_save()  # 每次放行就持久化，下一段程序接著算間隔
                    return True
                if self.paused_until.get(source, 0) > now:
                    return False  # 來源暫停中：立刻放棄，本輪熔斷停止，不等待不硬打
                if DEADLINE is not None and now + wait > DEADLINE:
                    return False  # 暫停太久，本輪放棄該來源，不硬打
                # 節流等待進度：同來源最多每 5 秒印一行，不洗版
                log_wait = wait >= 0.3 and now - self._wait_logged_at.get(source, 0) >= 5
                if log_wait:
                    self._wait_logged_at[source] = now
            if log_wait:
                stage = "paused-429" if self.paused_until.get(source, 0) > time.time() else "throttle-wait"
                print(f"PROGRESS stage={stage} source={source} wait={wait:.1f}")
            time.sleep(min(wait, 5))
    def summary(self):
        with self.lock:
            n = self.request_count
            span = (self.last_request_at - self.first_request_at) if n > 1 else 0
        avg = span / (n - 1) if n > 1 else 0
        return f"requests={n} global_min_interval={GLOBAL_MIN_INTERVAL}s avg_interval={avg:.2f}s max_rate={1/GLOBAL_MIN_INTERVAL:.2f}req/s"
    def on_429(self, source, retry_after=0):
        with self.lock:
            n = self.strikes.get(source, 0) + 1
            self.strikes[source] = n
            pause = max(retry_after, min(1800, 120 * (2 ** (n - 1)))) + random.uniform(0, 10)
            self.paused_until[source] = time.time() + pause
        print(f"429 from {source}: pausing this source {pause:.0f}s (strike {n}), no retry, stale cache if available")
        print(f"PROGRESS stage=paused-429 source={source} wait={pause:.0f}")
        _rl_save()
        return pause
    def on_auth_error(self, source):
        # 401/403 授權碼錯誤：長暫停 6 小時，避免 22 縣市逐個拿壞碼硬打被封
        with self.lock:
            self.paused_until[source] = time.time() + 6*3600
        print(f"auth error from {source}: pausing this source 6h, check API key")
        print(f"PROGRESS stage=paused-auth source={source} wait=21600"); _rl_save()
    def on_success(self, source):
        with self.lock:
            self.strikes[source] = 0
LIMITER = RateLimiter()
# 429 長暫停跨輪持久化：程序結束不消失，下一輪不拿 strike1 重新硬打（防封）
_RL_FILE = os.path.join(".fetch-cache", "rate-limit.json")
try:
    _rl = json.load(open(_RL_FILE, encoding="utf-8"))
    LIMITER.paused_until = {k: float(v) for k, v in (_rl.get("paused_until") or {}).items() if float(v) > time.time()}
    LIMITER.strikes = {k: int(v) for k, v in (_rl.get("strikes") or {}).items()}
    # 跨程序間隔：優先段與完整段是兩個程序，上個程序最後請求時間也要算，
    # 新程序第一個請求一樣至少隔 GLOBAL_MIN_INTERVAL，不因換程序就連打
    _last = float(_rl.get("last_request_at") or 0)
    if _last:
        LIMITER.global_next_ok = _last + GLOBAL_MIN_INTERVAL
        LIMITER.next_ok = {k: float(v) for k, v in (_rl.get("next_ok") or {}).items()}
    if LIMITER.paused_until: print("rate-limit pause restored:", {k: round(v-time.time()) for k,v in LIMITER.paused_until.items()})
except Exception:
    pass
def _rl_save():
    try:
        os.makedirs(".fetch-cache", exist_ok=True)
        json.dump({"paused_until": LIMITER.paused_until, "strikes": LIMITER.strikes,
                   "last_request_at": LIMITER.last_request_at, "next_ok": LIMITER.next_ok},
                  open(_RL_FILE, "w", encoding="utf-8"))
    except Exception:
        pass
def source_of(url):
    if "open-meteo" in url: return "open-meteo"
    if "api.met.no" in url: return "met"
    if "cwa.gov.tw" in url: return "cwa"
    return "other"
class SourcePaused(Exception):
    pass
class RateLimited(Exception):
    """來源 429/冷卻中：不硬打、不熔斷整輪，呼叫端墊舊快取繼續其他來源。"""
    def __init__(self, source, cooldown):
        self.source, self.cooldown = source, max(0, cooldown)
        super().__init__(f"{source} rate limited, cooldown {self.cooldown:.0f}s")

class CircuitOpen(Exception):
    """熔斷器跳閘：偵測到 error 就停止本輪，不再發任何請求、不寫檔、不推送。"""
    def __init__(self, source, kind, status, reason):
        self.source, self.kind, self.status, self.reason = source, kind, status, reason
        super().__init__(f"{source} {kind} {status} {reason}")
_CIRCUIT_FILE = os.path.join(".fetch-cache", "circuit.json")
def circuit_check():
    """開跑前檢查：熔斷未冷卻就直接停止，零請求。人工按繼續會刪掉此檔。"""
    try:
        d = json.load(open(_CIRCUIT_FILE, encoding="utf-8"))
    except Exception:
        return
    until = float(d.get("until") or 0)
    if until > time.time():
        print(f"CIRCUIT_OPEN source={d.get('source')} kind={d.get('kind')} status={d.get('status')} "
              f"reason={d.get('reason')!r} cooldown_left={round(until-time.time())}s")
        print("熔斷器已跳閘：本輪自動停止、不發請求、不推送。確認沒問題後按「繼續」才會再跑。")
        sys.exit(3)
    try: os.remove(_CIRCUIT_FILE)
    except OSError: pass
def circuit_trip(source, kind, status, reason, cooldown):
    try:
        os.makedirs(".fetch-cache", exist_ok=True)
        json.dump({"source": source, "kind": kind, "status": status, "reason": str(reason)[:120],
                   "tripped_at": time.time(), "until": time.time() + cooldown},
                  open(_CIRCUIT_FILE, "w", encoding="utf-8"))
    except Exception:
        pass
    print(f"CIRCUIT_OPEN source={source} kind={kind} status={status} reason={str(reason)[:120]!r} cooldown={round(cooldown)}s")
    print("偵測到 error：熔斷器跳閘，本輪立刻停止、不再請求、不寫檔、不推送。")
    raise CircuitOpen(source, kind, status, reason)
def describe_error(e):
    """錯誤分類：回傳 (kind, status, reason)，reason 已截斷且不含 URL/key。
    kind: http / network / timeout / type / parse / paused / other。"""
    if isinstance(e, urllib.error.HTTPError):
        return "http", e.code, str(getattr(e, "reason", "") or e.msg or "")[:80]
    if isinstance(e, SourcePaused):
        return "paused", "", "source paused (429 backoff)"
    if isinstance(e, (TimeoutError,)):
        return "timeout", "", str(e)[:80] or "timed out"
    if isinstance(e, urllib.error.URLError):
        reason = getattr(e, "reason", e)
        if isinstance(reason, (TimeoutError,)):
            return "timeout", "", str(reason)[:80]
        return "network", "", f"{type(reason).__name__}: {reason}"[:80]
    if isinstance(e, TypeError):
        return "type", "", str(e)[:120]
    if isinstance(e, (ValueError, KeyError, AttributeError, IndexError)):
        return "parse", "", f"{type(e).__name__}: {e}"[:120]
    if isinstance(e, OSError):
        return "network", "", f"{type(e).__name__}: {e}"[:80]
    return "other", "", f"{type(e).__name__}: {e}"[:120]
def log_error(source, e, attempt=None, label=""):
    kind, status, reason = describe_error(e)
    parts = [f"ERROR source={source} kind={kind}"]
    if status != "":
        parts.append(f"status={status}")
    if attempt is not None:
        parts.append(f"attempt={attempt}")
    if label:
        parts.append(f"label={label}")
    parts.append(f"reason={reason!r}")
    print(" ".join(parts))
    return kind, status
# --- 原始 payload fixture：每輪抓到就存一份供回放除錯（A53 本機 .fetch-cache/，不進 repo）---
# 遮罩原則：授權碼值、Authorization/api_key 等欄位、網址裡的 key 參數一律不落盤；
# headers 本身不存。存檔失敗只警告、不熔斷（fixture 是除錯輔助，不是資料本身）。
FIXTURE_DIR = os.path.join(".fetch-cache", "fixtures")
FIXTURE_KEEP = 24  # 每來源保留最新 24 份，舊的自動刪，避免 A53 磁碟被原始 payload 塞滿
_FIXTURE_SEQ = [0]
_FIXTURE_LOCK = threading.Lock()
_SENSITIVE_KEY = re.compile(r"authorization|api[_-]?key|access[_-]?token|secret|password", re.I)
_SENSITIVE_QS = re.compile(r"([?&](?:authorization|api[_-]?key|key|token)=)[^&\s\"']+", re.I)
def _redact_str(s):
    key = os.environ.get("CWA_API_KEY", "").strip()
    if key:
        s = s.replace(key, "***")
    return _SENSITIVE_QS.sub(r"\1***", s)
def redact_payload(data):
    """遞迴遮罩：敏感欄位值換 ***、字串裡的授權碼值與 key 網址參數遮掉，其餘原樣保留。"""
    if isinstance(data, dict):
        return {k: ("***" if _SENSITIVE_KEY.search(str(k)) else redact_payload(v))
                for k, v in data.items()}
    if isinstance(data, list):
        return [redact_payload(v) for v in data]
    if isinstance(data, str):
        return _redact_str(data)
    return data
def _sanitize_url(url):
    """fixture 只記不帶 key 的網址：敏感 query 參數整組拿掉，其餘保留供辨認資料集。"""
    try:
        p = urllib.parse.urlsplit(str(url))
        qs = [(k, v) for k, v in urllib.parse.parse_qsl(p.query)
              if not _SENSITIVE_KEY.search(k) and k.lower() not in ("key", "token")]
        return urllib.parse.urlunsplit((p.scheme, p.netloc, p.path,
                                        urllib.parse.urlencode(qs), ""))
    except Exception:
        return _redact_str(str(url))
def save_fixture(source, url, payload):
    """存一份遮罩後的原始 payload，回傳路徑；失敗回 None（不影響抓取本身）。"""
    try:
        os.makedirs(FIXTURE_DIR, exist_ok=True)
        now = datetime.now(timezone(timedelta(hours=8)))
        with _FIXTURE_LOCK:
            _FIXTURE_SEQ[0] += 1
            seq = _FIXTURE_SEQ[0]
        name = f"{source}-{now:%Y%m%d-%H%M%S}-{now.microsecond:06d}-{seq:03d}.json"
        path = os.path.join(FIXTURE_DIR, name)
        doc = {"source": source, "url": _sanitize_url(url),
               "fetched_at": now.isoformat(timespec="seconds"),
               "payload": redact_payload(payload)}
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(doc, f, ensure_ascii=False)
            f.flush(); os.fsync(f.fileno())
        os.replace(tmp, path)
        # 輪替：同來源只留最新 FIXTURE_KEEP 份
        olds = sorted((os.path.join(FIXTURE_DIR, n) for n in os.listdir(FIXTURE_DIR)
                       if n.startswith(source + "-") and n.endswith(".json")),
                      key=lambda p: os.path.getmtime(p))
        for old in olds[:-FIXTURE_KEEP]:
            try: os.remove(old)
            except OSError: pass
        return path
    except Exception as e:
        print(f"WARN fixture save fail source={source} kind={type(e).__name__}")
        return None

def get(url, timeout=20, headers=None):
    """單次嘗試、零重試。任何 error（429/401/403/HTTPError/TypeError/網路/逾時/
    解析）立刻熔斷整輪：不再發請求、不寫檔、不推送，保護帳號不被封。"""
    source = source_of(url)
    if not LIMITER.acquire(source):
        if source == "open-meteo":
            # 冷卻中零請求：墊舊快取，不熔斷整輪（其他來源照常更新）
            raise RateLimited(source, LIMITER.paused_until.get(source, 0) - time.time())
        circuit_trip(source, "paused", "", "source paused (429/auth backoff)", 1800)
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers={**UA, **(headers or {})}), timeout=timeout) as r:
            data = json.load(r)
        if not isinstance(data, (dict, list)):
            raise TypeError(f"unexpected payload type {type(data).__name__}")
        LIMITER.on_success(source)
        save_fixture(source, url, data)  # 每輪原始 payload 存 fixture（遮授權碼、不寫 key 網址）
        return data
    except CircuitOpen:
        raise
    except urllib.error.HTTPError as e:
        if e.code == 429 and source == "open-meteo":
            ra = 0
            try: ra = float(e.headers.get("Retry-After", 0) or 0)
            except (TypeError, ValueError, AttributeError):
                try:
                    import email.utils
                    dt = email.utils.parsedate_to_datetime(e.headers.get("Retry-After", ""))
                    ra = max(0, dt.timestamp() - time.time())
                except Exception: ra = 0
            pause = LIMITER.on_429(source, ra)
            # WARN 而非 ERROR 行：A53 熔斷關鍵字不觸發，本輪墊快取繼續、不硬打
            print(f"WARN source=open-meteo kind=rate-limit code=429 cooldown={pause:.0f}s "
                  f"retry_after={ra:.0f}s action=stale-cache-no-retry")
            raise RateLimited(source, pause)
        log_error(source, e, 1)
        if e.code == 429:
            ra = 0
            try: ra = float(e.headers.get("Retry-After", 0) or 0)
            except (TypeError, ValueError, AttributeError):
                try:
                    import email.utils
                    dt = email.utils.parsedate_to_datetime(e.headers.get("Retry-After", ""))
                    ra = max(0, dt.timestamp() - time.time())
                except Exception: ra = 0
            pause = LIMITER.on_429(source, ra)
            circuit_trip(source, "http", 429, "Too Many Requests", max(pause, 1800))
        if e.code in (401, 403):
            LIMITER.on_auth_error(source)
            circuit_trip(source, "http", e.code, "auth error, check API key", 6*3600)
        circuit_trip(source, "http", e.code, str(getattr(e, "reason", "") or e.msg or ""), 1800)
    except Exception as e:
        kind, status = log_error(source, e, 1)
        circuit_trip(source, kind, status, describe_error(e)[2], 1800)

# --- 磁碟快取：避免重複抓（A53 本機 .fetch-cache/，不進 repo）---
CACHE_DIR = ".fetch-cache"
def cache_load(source):
    try:
        with gzip.open(os.path.join(CACHE_DIR, source + ".json.gz"), "rt", encoding="utf-8") as f:
            d = json.load(f)
        age = time.time() - d["fetched_at"]
        return d["data"], age
    except Exception:
        return None, None
def cache_save(source, data):
    try:
        os.makedirs(CACHE_DIR, exist_ok=True)
        tmp = os.path.join(CACHE_DIR, source + ".tmp.gz")
        with gzip.open(tmp, "wt", encoding="utf-8") as f:
            json.dump({"fetched_at": time.time(), "data": data}, f, ensure_ascii=False)
        os.replace(tmp, os.path.join(CACHE_DIR, source + ".json.gz"))
    except Exception as e:
        print("cache save fail", source, type(e).__name__)
def _cache_encode(data):
    # CWA/weekly 的 key 是 (縣市,鄉鎮) tuple，json 存不進去（舊版快取永遠存失敗、每輪重抓）
    if isinstance(data, dict) and data and all(isinstance(k, tuple) for k in data):
        return {"__tuple_keys__": [[list(k), v] for k, v in data.items()]}
    return data
def _cache_decode(data):
    if isinstance(data, dict) and "__tuple_keys__" in data:
        return {tuple(k): v for k, v in data["__tuple_keys__"]}
    return data
def cached(source, fetch_fn, progress_stage=None):
    """新鮮快取直接用（零請求）；過期才抓；抓到 error 立刻熔斷停止整輪，
    不墊舊快取假裝成功、不重試。"""
    data, age = cache_load(source); data = _cache_decode(data) if data is not None else None
    ttl = SOURCE_CACHE_TTL[source]
    if data is not None and age is not None and age < ttl:
        print(f"{source} cache fresh ({age/60:.0f} min old, TTL {ttl//60} min), skip fetching")
        if progress_stage: progress(progress_stage, 1, 1, overall=None)
        return data
    try:
        fresh = fetch_fn()  # 其他 error 會在 get() 熔斷拋出 CircuitOpen
    except RateLimited as e:
        if data is not None:
            print(f"WARN source={source} kind=rate-limit cooldown={e.cooldown:.0f}s "
                  f"using stale cache age={age/60:.0f}min, other sources continue, no retry")
            print(f"PROGRESS stage=paused-429 source={source} wait={e.cooldown:.0f}")
            return data
        circuit_trip(source, "http", 429, "Too Many Requests, no cache to fall back", max(e.cooldown, 1800))
    # 警特報筆數本來就會增減（特報解除/新增），變少不是不完整，不可熔斷；
    # 解析失敗會在 fetch_fn 內拋錯熔斷，空陣列是「目前無特報」的正常結果。
    # incomplete 檢查只適用固定規模來源（368 鄉鎮/22 縣市級），抓到一半才算異常。
    if fresh and data is not None and source != "cwa-alerts":
        try:
            if len(fresh) < len(data) * 0.5:
                circuit_trip(source, "parse", "", f"incomplete result {len(fresh)} vs cached {len(data)}", 1800)
        except TypeError:
            pass
    if fresh or (source == "cwa-alerts" and fresh == []):
        cache_save(source, _cache_encode(fresh))
        return fresh
    circuit_trip(source, "parse", "", "empty result", 1800)

def fetch_om_batch(chunk):
    """Open-Meteo 批次座標：一次請求多個地點，回傳與 chunk 等長的 list。"""
    q = urllib.parse.urlencode({
        "latitude": ",".join(str(t[2]) for t in chunk),
        "longitude": ",".join(str(t[3]) for t in chunk),
        "timezone": "Asia/Taipei", "forecast_days": 3, "models": ",".join(MODELS),
        # 只抓 hourly 不抓 current：變數減半，Open-Meteo 加權額度減半（保護免費額度）
        # is_day 不抓（用小時推算）省1變數；8變數x3模型=2.4加權/地點
        "hourly": "temperature_2m,apparent_temperature,relative_humidity_2m,precipitation_probability,precipitation,weather_code,wind_speed_10m,wind_direction_10m",
    })
    d = get("https://api.open-meteo.com/v1/forecast?" + q, timeout=60)
    if isinstance(d, dict):
        d = [d]
    if len(d) != len(chunk):
        raise ValueError(f"OM batch size {len(d)} != {len(chunk)}")
    return d

def fetch_om_all():
    """368 鄉鎮分 8 批（每批 46）循序抓，OM 間隔 15 秒攤平分鐘額度。
    429 拋 RateLimited 由 cached() 墊舊快取；其他 error 熔斷整輪，不拆批不補抓。"""
    chunks = [TOWNS[i:i+46] for i in range(0, len(TOWNS), 46)]
    out = []
    for ci, chunk in enumerate(chunks):
        if past_deadline():
            circuit_trip("open-meteo", "timeout", "", "round deadline exceeded", 1800)
        out.extend(fetch_om_batch(chunk))  # error 在 get() 熔斷
        progress("open-meteo", len(out), len(TOWNS), ok=len(out),
                 overall=10 + 45 * len(out) / len(TOWNS))
    print("OM ok", len(out), "/", len(TOWNS))
    return out

def fetch_met(lat, lon):
    """MET Norway 逐時：回傳 {台北時間 YYYY-MM-DDTHH: [temp, precip_mm]}，失敗回 {}。
    MET next_1_hours 是「下一小時」降雨，Open-Meteo hourly 是「前一小時累積」，
    所以 MET 降雨往後移一小時標籤，兩邊同一個小時桶才一起取中位數。"""
    if past_deadline():
        circuit_trip("met", "timeout", "", "round deadline exceeded", 1800)
    try:
        d = get(f"https://api.met.no/weatherapi/locationforecast/2.0/compact?lat={lat}&lon={lon}", timeout=15)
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
    except CircuitOpen:
        raise
    except Exception as e:
        kind, status = log_error("met", e, label=f"{lat},{lon}")
        circuit_trip("met", kind, status, describe_error(e)[2], 1800)

CWA_ELEMENTS = {
    "溫度": "temp", "Temperature": "temp", "T": "temp",
    "3小時降雨機率": "pop", "ProbabilityOfPrecipitation": "pop", "PoP3h": "pop",
    "相對濕度": "humidity", "RelativeHumidity": "humidity", "RH": "humidity",
    "體感溫度": "feels", "ApparentTemperature": "feels", "AT": "feels",
}
CWA_RANGES = {"temp": (-20, 45), "feels": (-20, 50), "pop": (0, 100), "humidity": (0, 100)}
def _cwa_num(v, field=None):
    """依欄位給合理範圍，999 這類異常值不進中位數（第三輪 34）。"""
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    lo, hi = CWA_RANGES.get(field, (-50, 60))
    return f if lo <= f <= hi else None
def parse_cwa(d):
    """解析 F-D0047 回傳 -> {鄉鎮名: {YYYY-MM-DDTHH: {temp,pop,...}}}。"""
    out = {}
    if not isinstance(d, dict):
        raise TypeError(f"CWA payload type {type(d).__name__}")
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
                    num = _cwa_num(raw, field)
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
def fetch_cwa_all(counties=None):
    """中央氣象署 22 縣市鄉鎮預報；沒 CWA_API_KEY 回 {}（不影響其他來源）。
    回傳 {(縣市,鄉鎮): {hour: {temp,pop}}}，單縣市失敗跳過該縣市。"""
    api_key = os.environ.get("CWA_API_KEY", "").strip()
    if not api_key:
        print("CWA skip: no CWA_API_KEY"); progress("cwa", 0, 0, overall=10)
        return {}
    def one(item):
        county, code = item
        try:
            hdr = {"Authorization": api_key}  # 官方文件：授權碼放 header，不放網址避免 log 外洩
            d = get(f"https://opendata.cwa.gov.tw/api/v1/rest/datastore/F-D0047-{code}?format=JSON", timeout=30, headers=hdr)
            return county, parse_cwa(d)
        except CircuitOpen:
            raise
        except Exception as e:
            kind, status = log_error("cwa", e, label=county)
            circuit_trip("cwa", kind, status, describe_error(e)[2], 1800)
    # 鄉鎮名以臺/台正規化後對上 TOWNS 的正式名，未對上的印出來不靜默丟掉（第三輪 34）
    canonical = {(c, n.replace("臺", "台")): (c, n) for c, n, _, _ in TOWNS}
    codes = {c: CWA_CODES[c] for c in counties} if counties else CWA_CODES
    out, unmatched = {}, []; cwa_done = 0
    with ThreadPoolExecutor(max_workers=1) as ex:  # 循序抓，配合全域節流保護授權碼
        for county, towns in ex.map(one, codes.items()):
            cwa_done += 1
            progress("cwa", cwa_done, len(codes), overall=10 * cwa_done / len(codes))
            for name, hours in towns.items():
                # 注意：不可命名 key，會覆蓋外層 api_key 閉包，第二縣市 header 變 tuple 爆 TypeError
                town_key = canonical.get((county, name.replace("臺", "台")))
                if town_key:
                    out[town_key] = hours
                else:
                    unmatched.append(county + name)
    print("CWA towns:", len(out), "unmatched:", "、".join(unmatched) if unmatched else "none")
    return out


# --- CWA 警特報（W-C0033-001，每輪只抓 1 次）＋鄉鎮 1 週預報（F-D0047 單數+2）---
# 額度：警特報 72 次/天、1週 22 縣市快取 6 小時約 88 次/天，
# 加既有鄉鎮約 792 次/天，總計約 950 次/天，遠低於每日 2 萬次。
def _first_val(vals):
    if not vals: return None
    v0 = vals[0]
    if isinstance(v0, dict):
        return next((v0[k] for k in v0 if k.lower() not in ("measures",)), None)
    return v0

def _parse_alert_end(value):
    s = str(value or "").strip().replace("T", " ")
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M"):
        try:
            return datetime.strptime(s[:19] if fmt.endswith("%S") else s[:16], fmt).replace(
                tzinfo=timezone(timedelta(hours=8)))
        except ValueError:
            continue
    return None
def filter_alerts_by_end(alerts, now=None, confirmed=True, last_confirmed_at=None):
    """更新端依 end 自行過濾已到期警特報，並帶狀態一起出檔：
    state=confirmed 表示這輪真的跟官方確認過（空陣列＝真的無警特報）；
    state=unknown 表示沿用舊資料沒確認（過期照濾，但不能呈現成無警特報）。
    end 缺失/解析不了不濾掉（無法證明已到期），計入 unknown_end_count。"""
    now = now or datetime.now(timezone(timedelta(hours=8)))
    kept, expired, unknown_end = [], 0, 0
    for a in alerts or []:
        if not isinstance(a, dict):
            continue
        end = _parse_alert_end(a.get("end"))
        if end is None:
            unknown_end += 1; kept.append(a)
        elif end <= now:
            expired += 1
        else:
            kept.append(a)
    checked = now.isoformat(timespec="seconds")
    status = {"state": "confirmed" if confirmed else "unknown",
              "checked_at": checked,
              "last_confirmed_at": checked if confirmed else last_confirmed_at,
              "active_count": len(kept), "expired_count": expired,
              "unknown_end_count": unknown_end}
    return kept, status

def parse_cwa_alerts(d):
    """W-C0033-001 -> [{county,county_code,phenomena,significance,start,end}]，
    欄位大小寫容錯；行政區代碼（locationCode/geocode 等）有就保留，不丟。"""
    out = []
    if not isinstance(d, dict):
        raise TypeError(f"CWA alerts payload type {type(d).__name__}")
    records = d.get("records") or {}
    locs = records.get("location") or records.get("Location") or []
    for loc in locs:
        if not isinstance(loc, dict): continue
        county = loc.get("locationName") or loc.get("LocationName") or ""
        county_code = next((str(loc[k]) for k in
                            ("locationCode", "LocationCode", "geocode", "Geocode",
                             "areaCode", "AreaCode", "countyCode", "CountyCode")
                            if loc.get(k) not in (None, "")), "")
        hc = loc.get("hazardConditions") or loc.get("HazardConditions") or {}
        for hz in hc.get("hazards") or hc.get("Hazards") or []:
            info = hz.get("info") or hz.get("Info") or {}
            vt = hz.get("validTime") or hz.get("ValidTime") or {}
            phen = info.get("phenomena") or info.get("Phenomena") or ""
            sig = info.get("significance") or info.get("Significance") or ""
            if not phen: continue
            item = {"county": county, "phenomena": str(phen), "significance": str(sig),
                    "start": str(vt.get("startTime") or vt.get("StartTime") or "")[:16],
                    "end": str(vt.get("endTime") or vt.get("EndTime") or "")[:16]}
            if county_code:
                item["county_code"] = county_code  # 行政區代碼保留，身份判斷不只靠縣市名
            out.append(item)
    return out

def fetch_cwa_alerts():
    api_key = os.environ.get("CWA_API_KEY", "").strip()
    if not api_key:
        print("CWA alerts skip: no CWA_API_KEY"); return []
    hdr = {"Authorization": api_key}  # 官方文件：授權碼放 header，不放網址避免 log 外洩
    d = get("https://opendata.cwa.gov.tw/api/v1/rest/datastore/W-C0033-001?format=JSON", timeout=30, headers=hdr)
    alerts = parse_cwa_alerts(d)
    print("CWA alerts:", len(alerts))
    progress("cwa-alerts", 1, 1)
    return alerts

CWA_WEEKLY_ELEMENTS = {
    "天氣現象": "wx", "Weather": "wx",
    "最高溫度": "hi", "MaxTemperature": "hi", "最高溫": "hi",
    "最低溫度": "lo", "MinTemperature": "lo", "最低溫": "lo",
    "12小時降雨機率": "pop", "ProbabilityOfPrecipitation": "pop", "PoP12h": "pop",
    "天氣預報綜合描述": "desc", "WeatherDescription": "desc",
}
def wx_code(text):
    """CWA 天氣現象文字 -> WMO weather_code（前端圖示對照用）。"""
    t = str(text or "")
    if "雷" in t: return 95
    if "雪" in t: return 71
    if "霧" in t: return 45
    if "雨" in t: return 61
    if t.startswith("晴") and "多雲" not in t: return 0
    if "晴" in t: return 2
    if "陰" in t: return 3
    if "多雲" in t: return 2
    return 3

def parse_cwa_weekly(d):
    """F-D0047 1週預報 -> {鄉鎮名: [[date,lo,hi,pop,dayCode,nightCode,desc],...]}（依日期聚合12小時時段）。"""
    out = {}
    if not isinstance(d, dict):
        raise TypeError(f"CWA weekly payload type {type(d).__name__}")
    records = d.get("records") or {}
    locs = records.get("Locations") or records.get("locations") or []
    for group in locs:
        for loc in group.get("Location") or group.get("location") or []:
            name = loc.get("LocationName") or loc.get("locationName")
            if not name: continue
            days = {}
            for el in loc.get("WeatherElement") or loc.get("weatherElement") or []:
                field = CWA_WEEKLY_ELEMENTS.get(el.get("ElementName") or el.get("elementName") or "")
                if not field: continue
                for slot in el.get("Time") or el.get("time") or []:
                    start = slot.get("StartTime") or slot.get("startTime") or ""
                    if len(start) < 13: continue
                    date, hour = start[:10], int(start[11:13])
                    raw = _first_val(slot.get("ElementValue") or slot.get("elementValue") or [])
                    if raw is None: continue
                    day = days.setdefault(date, {"lo": None, "hi": None, "pop": None,
                                                  "day_wx": None, "night_wx": None, "desc": None})
                    if field in ("lo", "hi"):
                        num = _cwa_num(raw, "temp")
                        if num is not None:
                            day[field] = num if day[field] is None else (min(day[field], num) if field == "lo" else max(day[field], num))
                    elif field == "pop":
                        num = _cwa_num(raw, "pop")
                        if num is not None:
                            day["pop"] = num if day["pop"] is None else max(day["pop"], num)
                    elif field == "wx":
                        day["day_wx" if 6 <= hour < 18 else "night_wx"] = str(raw)
                    elif field == "desc" and day["desc"] is None:
                        day["desc"] = str(raw)[:60]
            rows = [[date, v["lo"], v["hi"], v["pop"],
                     wx_code(v["day_wx"] or v["night_wx"]), wx_code(v["night_wx"] or v["day_wx"]),
                     v["desc"]] for date, v in sorted(days.items())]
            if rows: out[name] = rows[:8]
    return out

def fetch_cwa_weekly_all(counties=None):
    """22 縣市 1 週預報（代碼=3天代碼+2），循序抓配合全域節流；沒 key 回 {}。"""
    api_key = os.environ.get("CWA_API_KEY", "").strip()
    if not api_key:
        print("CWA weekly skip: no CWA_API_KEY"); return {}
    def one(item):
        county, code = item
        try:
            hdr = {"Authorization": api_key}  # 官方文件：授權碼放 header，不放網址避免 log 外洩
            d = get(f"https://opendata.cwa.gov.tw/api/v1/rest/datastore/F-D0047-{int(code)+2:03d}?format=JSON", timeout=30, headers=hdr)
            return county, parse_cwa_weekly(d)
        except CircuitOpen:
            raise
        except Exception as e:
            kind, status = log_error("cwa", e, label=county + " weekly")
            circuit_trip("cwa", kind, status, describe_error(e)[2], 1800)
    canonical = {(c, n.replace("臺", "台")): (c, n) for c, n, _, _ in TOWNS}
    codes = {c: CWA_CODES[c] for c in counties} if counties else CWA_CODES
    out, done = {}, 0
    with ThreadPoolExecutor(max_workers=1) as ex:
        for county, towns in ex.map(one, codes.items()):
            done += 1
            progress("cwa-weekly", done, len(codes))
            for name, rows in towns.items():
                k = canonical.get((county, name.replace("臺", "台")))
                if k: out[k] = rows
    print("CWA weekly towns:", len(out))
    return out

def med(vals):
    vals = [v for v in vals if v is not None]
    return round(statistics.median(vals), 1) if vals else None
def spread(vals):
    vals = [v for v in vals if v is not None]
    return [round(min(vals), 1), round(max(vals), 1)] if len(vals) > 1 else None
def majority(vals):
    vals = [v for v in vals if v is not None]
    if not vals:
        return None
    counts = {v: vals.count(v) for v in set(vals)}
    return next(v for v in vals if counts[v] == max(counts.values()))
def first_not_none(*vals):
    return next((v for v in vals if v is not None), None)

def build_town(county, name, lat, lon, d, met, cwa=None, base_hour=None):
    cur, h = d.get("current") or {}, d["hourly"]
    def hv(var, i):
        return [h[f"{var}_{m}"][i] if f"{var}_{m}" in h and i < len(h[f"{var}_{m}"]) else None
                for m in MODELS]
    # 全鄉鎮統一基準時刻決定 hourly 起點，抓取跨整點也不會各鄉鎮錯位一小時（第三輪 28）
    now = base_hour or (cur.get("time") or h["time"][0])[:13]
    start = next((i for i, t in enumerate(h["time"]) if t[:13] >= now), 0)
    times, hourly, cur_temps = [], [], []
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
        rng = spread(temps)
        is_day_h = h.get(f"is_day_{MODELS[0]}") or []  # is_day 已不抓，缺值用小時推算
        times.append(h["time"][i])
        hourly.append([med(temps), rng[0] if rng else None, rng[1] if rng else None,
                       med(hv("precipitation_probability", i) + ([cwa_h["pop"]] if cwa_h.get("pop") is not None else [])),
                       med(prec_h), majority(hv("weather_code", i)), med(hv("wind_speed_10m", i)),
                       is_day_h[i] if i < len(is_day_h) else (1 if 6 <= int(h["time"][i][11:13]) < 18 else 0),
                       len([t for t in temps if t is not None])])
    def hmed(var):
        return med(hv(var, start))
    precips = hv("precipitation", start)
    if met.get(now, (None, None))[1] is not None:
        precips.append(met[now][1])
    town = {
        "county": county, "name": name, "lat": lat, "lon": lon,
        "current": {"time": cur.get("time") or h["time"][start],
                    "temp": first_not_none(med(cur_temps), cur.get("temperature_2m")),
                    "temp_range": spread(cur_temps),
                    "n_sources": len([t for t in cur_temps if t is not None]),
                    "humidity": first_not_none(hmed("relative_humidity_2m"), cur.get("relative_humidity_2m")),
                    "feels": first_not_none(hmed("apparent_temperature"), cur.get("apparent_temperature")),
                    "precip": first_not_none(med(precips), cur.get("precipitation")),
                    "code": first_not_none(majority(hv("weather_code", start)), cur.get("weather_code")),
                    "wind": first_not_none(hmed("wind_speed_10m"), cur.get("wind_speed_10m")),
                    "wind_dir": first_not_none(hmed("wind_direction_10m"), cur.get("wind_direction_10m")),
                    "is_day": (1 if 6 <= int(h["time"][start][11:13]) < 18 else 0)},
        "hourly": hourly,
    }
    return times, town

NULL_ROW = [None] * 9
def align_hourly(rows, from_times, to_times):
    """把 hourly 依時間字串對齊到目標時間軸，缺的補 null 列（第三輪 27/28）。
    舊資料墊底或個別鄉鎮時間軸不同時都走這裡，逐時標籤不錯位。"""
    if not from_times or not to_times:
        return None
    by_time = {}
    for t, row in zip(from_times, rows or []):
        if isinstance(row, list):
            by_time[t] = row
    return [list(by_time[t]) if t in by_time else list(NULL_ROW) for t in to_times]

_LOCK_FD = None
def acquire_lock():
    """檔案鎖：上一輪還在跑就跳過本輪，不兩輪同時寫同一個檔（第三輪 35）。"""
    global _LOCK_FD
    try:
        import fcntl
        _LOCK_FD = os.open(".fetch_weather.lock", os.O_CREAT | os.O_RDWR)
        fcntl.flock(_LOCK_FD, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        print("another fetch_weather run is in progress, skipping this round")
        sys.exit(0)
    except Exception:
        pass  # 非 Unix 環境沒有 fcntl 就不鎖，靠原子寫檔保底

def load_old():
    """讀舊資料（format=2 或舊版苗栗格式）-> {(縣市,鄉鎮): town}，失敗沿用。"""
    old = {}
    if os.path.exists("weather-data.json"):
        try:
            with open("weather-data.json", encoding="utf-8") as f:
                d = json.load(f)
            for t in d.get("towns", []):
                old[(t.get("county", "苗栗縣"), t["name"])] = t
            return old, d.get("times")
        except Exception as e:
            print("old weather-data.json unreadable:", e)
    return old, None

def _cached_or_none(source):
    """快取新鮮就回資料（不發請求），否則 None。優先段用：有新鮮快取不重打。"""
    data, age = cache_load(source)
    if data is not None and age is not None and age < SOURCE_CACHE_TTL[source]:
        print(f"{source} cache fresh ({age/60:.0f} min old), priority phase reuses it")
        return _cache_decode(data)
    return None

def priority_main():
    """第一段：只抓頭份（苗栗縣頭份市）先寫一版 weather-data.json 供先推上線。
    其餘鄉鎮沿用上一版資料並對齊到新時間軸；完整段隨後重抓 368 鄉鎮覆蓋。
    請求量：快取新鮮時 0 請求；過期時最多 OM 1＋MET 1＋CWA 苗栗 1＋週預報苗栗 1
    ＋警特報 1，全部走全域節流＋429 長暫停，不因優先段多打爆 API。"""
    global DEADLINE
    acquire_lock()
    circuit_check()
    t0 = time.time()
    DEADLINE = t0 + 3 * 60
    county, name = PRIORITY_TOWN
    idx = next(i for i, t in enumerate(TOWNS) if (t[0], t[1]) == PRIORITY_TOWN)
    _, _, lat, lon = TOWNS[idx]
    base_hour = datetime.now(timezone(timedelta(hours=8))).strftime("%Y-%m-%dT%H")
    old_doc = {}
    if os.path.exists("weather-data.json"):
        try:
            old_doc = json.load(open("weather-data.json", encoding="utf-8"))
        except Exception as e:
            print("old weather-data.json unreadable:", e)
    old_towns = {(t.get("county"), t.get("name")): t for t in old_doc.get("towns", [])}
    old_times = old_doc.get("times")
    progress("priority", 0, 1, overall=5)
    def safe(source, fn, empty):
        return fn()  # error 在 get() 熔斷拋出，不吞、不墊、不繼續打
    has_key = bool(os.environ.get("CWA_API_KEY", "").strip())
    # CWA/週預報/警特報：新鮮快取直接用；過期只抓苗栗一縣（警特報本來就 1 次）
    cwa_all = _cached_or_none("cwa") or {}  # 只用新鮮快取，真抓留給完整段，不重複打
    # 沒 key（本機）或抓失敗時保留上一版警特報，不把 A53 推的真警特報洗掉；
    # 依 end 過濾已到期並帶狀態：快取新鮮=已確認，沿用舊版=現況未知
    alerts = _cached_or_none("cwa-alerts")
    if alerts is None:
        _old_status = old_doc.get("alerts_status") or {}
        alerts, alerts_status = filter_alerts_by_end(
            old_doc.get("alerts") or [], confirmed=False,
            last_confirmed_at=_old_status.get("last_confirmed_at") or old_doc.get("updated_at"))
    else:
        alerts, alerts_status = filter_alerts_by_end(alerts, confirmed=True)
    weekly_all = _cached_or_none("cwa-weekly") or {}
    # 頭份每輪單點真抓（加權2.4，72輪/天=173）保持新鮮，全台快取12小時省額度；
    # 429/冷卻中零硬打，墊舊快取（不限新鮮度）或上一版頭份資料，其他來源照常。
    om = None
    try:
        om = fetch_om_batch([TOWNS[idx]])[0]
    except RateLimited as e:
        stale, stale_age = cache_load("open-meteo")
        if stale is not None and idx < len(stale) and stale[idx]:
            om = stale[idx]
            print(f"WARN source=open-meteo kind=rate-limit cooldown={e.cooldown:.0f}s "
                  f"priority town using stale cache age={stale_age/60:.0f}min, no retry")
        elif old_towns.get(PRIORITY_TOWN):
            print(f"WARN source=open-meteo kind=rate-limit cooldown={e.cooldown:.0f}s "
                  f"priority town keeping previous data, no retry")
            towns = [old_towns[(c, n)] for c, n, _, _ in TOWNS if (c, n) in old_towns]
            now_iso = datetime.now(timezone(timedelta(hours=8))).isoformat(timespec="seconds")
            out = dict(old_doc)
            out.update({"updated_at": now_iso, "format": 2, "towns": towns,
                        "alerts": alerts or [], "alerts_status": alerts_status, "phase": "priority",
                        "priority_town": county + name, "priority_updated_at": now_iso})
            tmp = "weather-data.json.tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(out, f, ensure_ascii=False, separators=(",", ":"))
                f.flush(); os.fsync(f.fileno())
            os.replace(tmp, "weather-data.json")
            print(f"PRIORITY_DONE town={county}{name} stale-previous cooldown={e.cooldown:.0f}s")
            print("rate", LIMITER.summary())
            return
    met_cached = _cached_or_none("met")
    if met_cached is not None and idx < len(met_cached) and met_cached[idx]:
        met = met_cached[idx]
    else:
        met = fetch_met(lat, lon)  # 內部已分類錯誤、失敗回 {}
    if om is None:
        circuit_trip("open-meteo", "parse", "", "priority town unavailable", 1800)
    times, town = build_town(county, name, lat, lon, om, met,
                             (cwa_all or {}).get(PRIORITY_TOWN), base_hour=base_hour)
    wk = (weekly_all or {}).get(PRIORITY_TOWN)
    if wk:
        town["weekly"] = wk
    elif old_towns.get(PRIORITY_TOWN, {}).get("weekly"):
        town["weekly"] = old_towns[PRIORITY_TOWN]["weekly"]
    towns = []
    for c, n, la, lo in TOWNS:
        if (c, n) == PRIORITY_TOWN:
            towns.append(town)
            continue
        old = old_towns.get((c, n))
        if old is None:
            continue  # 無舊資料就不假造，完整段補齊
        aligned = align_hourly(old.get("hourly"), old_times, times)
        towns.append(dict(old, hourly=aligned) if aligned is not None else old)
    now_iso = datetime.now(timezone(timedelta(hours=8))).isoformat(timespec="seconds")
    out = dict(old_doc)
    out.update({"updated_at": now_iso, "format": 2, "times": times, "towns": towns,
                "alerts": alerts or [], "alerts_status": alerts_status, "phase": "priority",
                "priority_town": county + name, "priority_updated_at": now_iso})
    out.pop("partial_failures", None); out.pop("fallback_towns", None)
    tmp = "weather-data.json.tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, separators=(",", ":"))
        f.flush(); os.fsync(f.fileno())
    os.replace(tmp, "weather-data.json")
    progress("priority-done", 1, 1, ok=1, overall=15)
    cur = town["current"]
    print(f"PRIORITY_DONE town={county}{name} temp={cur.get('temp')} sources={cur.get('n_sources')} "
          f"updated_at={now_iso} towns={len(towns)}/{len(TOWNS)} elapsed={round(time.time()-t0,1)}s")
    print("rate", LIMITER.summary())


def main():
    global DEADLINE
    acquire_lock()
    circuit_check()
    t0 = time.time()
    DEADLINE = t0 + 8 * 60  # 整輪上限 8 分鐘，排程 10 分鐘一輪不重疊（第三輪 35）
    base_hour = datetime.now(timezone(timedelta(hours=8))).strftime("%Y-%m-%dT%H")
    old_towns, old_times = load_old()
    # 任一來源整批失敗不崩：分類印出後用空結果，鄉鎮走舊資料墊底
    def safe(source, fn, empty):
        return fn()  # error 熔斷整輪，不吞、不墊舊資料假裝成功
    cwa_all = safe('cwa', lambda: cached('cwa', fetch_cwa_all) if os.environ.get('CWA_API_KEY','').strip() else fetch_cwa_all(), {})
    has_key = bool(os.environ.get('CWA_API_KEY','').strip())
    # 沒 key 或抓失敗保留上一版警特報；有 key 且抓成功回空陣列才是真的解除
    _old_alerts, _old_doc = [], {}
    try:
        _old_doc = json.load(open("weather-data.json", encoding="utf-8"))
        _old_alerts = _old_doc.get("alerts") or []
    except Exception:
        pass
    if has_key:
        # 真抓/新鮮快取成功才算已確認；依 end 濾掉已到期，狀態一起出檔
        alerts, alerts_status = filter_alerts_by_end(
            safe('cwa-alerts', lambda: cached('cwa-alerts', fetch_cwa_alerts), _old_alerts),
            confirmed=True)
    else:
        # 沒 key 沿用上一版：過期照濾，但標現況未知，不裝成無警特報
        _old_status = _old_doc.get("alerts_status") or {}
        alerts, alerts_status = filter_alerts_by_end(
            _old_alerts, confirmed=False,
            last_confirmed_at=_old_status.get("last_confirmed_at") or _old_doc.get("updated_at"))
    weekly_all = safe('cwa-weekly', lambda: cached('cwa-weekly', fetch_cwa_weekly_all) if has_key else fetch_cwa_weekly_all(), {})
    om_all = safe('open-meteo', lambda: cached('open-meteo', fetch_om_all), None)
    print("OM done", round(time.time() - t0, 1), "s, ok", sum(1 for d in om_all if d), "/", len(TOWNS))
    # MET 逐點 368 筆：2 並行＋全域間隔 0.6s（全域上限約 1.7 req/s）；快取 3 小時
    def fetch_met_all():
        # MET 改縣市級：每縣市取最接近縣市中心的一鄉鎮代表，全台只打 22 個點
        # （舊版逐鄉鎮 368 個請求，一出事整排 error；同縣市鄉鎮共用 MET 值）
        by_county = {}
        for i, t in enumerate(TOWNS):
            by_county.setdefault(t[0], []).append(i)
        reps = {}
        for county, idxs in by_county.items():
            clat = sum(TOWNS[i][2] for i in idxs) / len(idxs)
            clon = sum(TOWNS[i][3] for i in idxs) / len(idxs)
            reps[county] = min(idxs, key=lambda i: (TOWNS[i][2]-clat)**2 + (TOWNS[i][3]-clon)**2)
        print(f"MET county-level: {len(TOWNS)} towns -> {len(reps)} county points")
        met_all = [None] * len(TOWNS); done = 0
        for county, rep in reps.items():
            res = fetch_met(TOWNS[rep][2], TOWNS[rep][3])  # error 熔斷
            for i in by_county[county]:
                met_all[i] = res
            done += len(by_county[county])
            progress("met", done, len(TOWNS), ok=done, overall=55 + 35 * done / len(TOWNS))
        return met_all
    met_all = safe("met", lambda: cached("met", fetch_met_all), None)
    print("MET done", round(time.time() - t0, 1), "s, ok", sum(1 for m in met_all if m), "/", len(TOWNS))
    results = [None] * len(TOWNS)      # 每鄉鎮最終 town（成功或墊底）
    result_times = [None] * len(TOWNS) # 成功鄉鎮自己的時間軸，之後統一對齊
    for idx, ((county, name, lat, lon), d, met) in enumerate(zip(TOWNS, om_all, met_all)):
        if d is None:
            continue
        try:
            tt, town = build_town(county, name, lat, lon, d, met,
                                  cwa_all.get((county, name)), base_hour=base_hour)
            results[idx] = town
            result_times[idx] = tt
        except Exception as e:
            log_error("merge", e, label=county + name)
    # 共用時間軸：取第一個「起點=基準時刻且滿 48 小時」的成功鄉鎮，否則取最長的
    times = None
    for tt in result_times:
        if tt and len(tt) >= 48 and tt[0][:13] == base_hour:
            times = tt
            break
    if times is None:
        cand = [tt for tt in result_times if tt]
        times = max(cand, key=len) if cand else old_times
    progress("merge", len(TOWNS), len(TOWNS), overall=92)
    failed, fallback = [], []
    towns = []
    for idx, (county, name, lat, lon) in enumerate(TOWNS):
        town = results[idx]
        if town is not None:
            if result_times[idx] != times:
                # 時間軸跟共用軸不同就依時間對齊，不直接配標籤（第三輪 28）
                aligned = align_hourly(town["hourly"], result_times[idx], times)
                if aligned is not None:
                    print("ALIGN hourly to shared times:", county + name)
                    town = dict(town, hourly=aligned)
            towns.append(town)
            continue
        old = old_towns.get((county, name))
        if old is not None and old.get("hourly") and isinstance(old["hourly"][0], dict):
            old = None  # 舊版物件格式與 format=2 不相容，不沿用（僅首次升級可能發生）
        if old is not None:
            # 墊底舊資料依舊 times 對齊到新時間軸，缺的時段補 null，標籤不錯位（第三輪 27）
            aligned = align_hourly(old.get("hourly"), old_times, times)
            if aligned is None:
                old = None
            else:
                towns.append(dict(old, hourly=aligned))
                fallback.append(county + name)
                print("FALLBACK previous data (aligned):", county + name)
                continue
        failed.append(county + name)
        print("MISSING (no previous data):", county + name)
    for town in towns:  # 1週預報掛到鄉鎮（墊底鄉鎮也掛，key 用縣市+鄉鎮名）
        wk = weekly_all.get((town.get("county"), town.get("name")))
        if wk: town["weekly"] = wk
        elif old_towns.get((town.get("county"), town.get("name")), {}).get("weekly"):
            town["weekly"] = old_towns[(town.get("county"), town.get("name"))]["weekly"]  # 沒 key/抓失敗保留上一版週預報
    bad = len(failed) + len(fallback)
    if bad == len(TOWNS) or not towns:
        print("all towns failed, keep old weather-data.json untouched")
        sys.exit(1)
    if bad > len(TOWNS) * 0.2 and old_towns:
        # 失敗超過 20% 整批不寫、保留舊檔，不用新時間戳假裝剛更新（第三輪 33）
        print(f"too many failures ({bad}/{len(TOWNS)} > 20%), keep old weather-data.json untouched")
        sys.exit(1)
    # 寫出前 assert：每鄉鎮 hourly 長度與共用 times 一致（第三輪 28）
    for town in towns:
        assert len(town["hourly"]) == len(times), (town.get("county"), town.get("name"))
    out = {"updated_at": datetime.now(timezone(timedelta(hours=8))).isoformat(timespec="seconds"),
           "source": ("Open-Meteo（ECMWF/GFS/JMA）＋ MET Norway ＋ 中央氣象署鄉鎮預報，多來源中位數合併"
                      if cwa_all else "Open-Meteo（ECMWF/GFS/JMA）＋ MET Norway，多來源中位數合併"),
           "format": 2, "times": times, "towns": towns, "alerts": alerts or [], "alerts_status": alerts_status,
           "phase": "full", "priority_town": PRIORITY_TOWN[0] + PRIORITY_TOWN[1]}
    if failed:
        out["partial_failures"] = failed
    if fallback:
        out["fallback_towns"] = fallback
    # 原子寫檔：寫暫存檔再 os.replace，前端不會讀到半截 JSON（第三輪 35）
    tmp = "weather-data.json.tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, separators=(",", ":"))
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, "weather-data.json")
    progress("done", len(towns), len(TOWNS), ok=len(towns)-len(fallback), fail=len(failed)+len(fallback), overall=100)
    print("written weather-data.json", out["updated_at"], "towns", len(towns), "/", len(TOWNS),
          "fallback:", len(fallback), "missing:", len(failed),
          "elapsed", round(time.time() - t0, 1), "s")
    print("rate", LIMITER.summary())

if __name__ == "__main__":
    import argparse
    _ap = argparse.ArgumentParser(description="全台天氣抓取：先頭份優先段，再完整段")
    _ap.add_argument("--phase", choices=["priority", "full"], default="full",
                     help="priority=只抓頭份先寫一版供先推；full=368 鄉鎮完整版（預設）")
    _args = _ap.parse_args()
    try:
        if _args.phase == "priority":
            priority_main()
        else:
            main()
    except CircuitOpen as e:
        print(f"STOPPED circuit open: {e.source} {e.kind} {e.status} - 本輪已自動停止，未寫檔、未推送")
        sys.exit(3)
