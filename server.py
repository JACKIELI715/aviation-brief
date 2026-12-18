#!/usr/bin/env python3
"""
Aviation Briefing Server - WX / TAF / NOTAM 判读智能体后端
"""
import json
import re
import html
import os
import io
import ssl
import math
import time
import urllib.request
import urllib.error
import urllib.parse
import zipfile
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs

# ── Simple cache ──────────────────────────────────────────────────
_notam_cache = {}  # {icao: (timestamp, data)}
_coord_cache = {}  # {icao: (lat, lon, name) | None}  机场坐标解析缓存
_wx_cache = {}    # {(icao, date, hour): (timestamp, data)}
_taf_cache = {}   # {(icao, date, h, m): (timestamp, data)}
_cache_lock = threading.Lock()

# ── Airport database ──────────────────────────────────────────────
AIRPORTS = {
    'RCTP': (25.0777, 121.2328, '台北桃园'),
    'RJBB': (34.432, 135.2304, '大阪关西'),
    'RJTT': (35.5494, 139.7798, '东京羽田'),
    'RKSI': (37.4602, 126.4407, '首尔仁川'),
    'VHHH': (22.308, 113.9185, '香港'),
    'VMMC': (22.1496, 113.5924, '澳门'),
    'EGLL': (51.4706, -0.4619, '伦敦希思罗'),
    'EGKK': (51.1481, -0.1903, '伦敦盖特维克'),
    'LEMD': (40.4936, -3.5668, '马德里巴拉哈斯'),
    'LFPG': (49.0097, 2.5479, '巴黎戴高乐'),
    'EDDF': (50.0379, 8.5622, '法兰克福'),
    'OMDB': (25.2532, 55.3657, '迪拜'),
    'YSSY': (-33.9461, 151.1772, '悉尼金斯福德'),
    'YMML': (-37.6733, 144.8433, '墨尔本'),
    'YPPH': (-31.9403, 115.9669, '珀斯'),
    'KJFK': (40.6413, -73.7781, '纽约肯尼迪'),
    'KLGA': (40.7772, -73.8726, '纽约拉瓜迪亚'),
    'KEWR': (40.6895, -74.1745, '纽瓦克'),
    'RPLL': (14.5086, 121.0198, '马尼拉'),
    'EHAM': (52.3105, 4.7683, '阿姆斯特丹史基浦'),
    'VIDP': (28.5562, 77.1, '德里英迪拉·甘地'),
    'VTBS': (13.6811, 100.7473, '曼谷素万那普'),
    'WMKK': (2.7456, 101.7099, '吉隆坡'),
    'WSSS': (1.3592, 103.9894, '新加坡樟宜'),
    'ZBAA': (40.0773, 116.5967, '北京首都'),
    'ZBAD': (39.5013, 116.414, '北京大兴'),
    'ZBCD': (41.1225, 118.0739, '承德'),
    'ZBCF': (42.1597, 118.841, '赤峰'),
    'ZBCZ': (36.2475, 113.126, '长治'),
    'ZBDH': (39.6664, 119.0614, '秦皇岛北戴河'),
    'ZBDS': (39.4935, 109.8599, '鄂尔多斯'),
    'ZBDT': (40.0614, 113.4805, '大同'),
    'ZBER': (43.4241, 112.0911, '二连浩特赛乌苏'),
    'ZBES': (47.3106, 119.9117, '阿尔山'),
    'ZBHD': (36.5248, 114.4241, '邯郸'),
    'ZBHH': (40.8497, 111.8246, '呼和浩特'),
    'ZBHZ': (45.4872, 119.4072, '霍林郭勒'),
    'ZBLA': (49.2086, 119.8223, '海拉尔'),
    'ZBLF': (36.1326, 111.6412, '临汾'),
    'ZBLL': (37.6833, 111.1428, '吕梁'),
    'ZBMZ': (49.5667, 117.33, '满洲里'),
    'ZBOW': (40.56, 109.997, '包头东河'),
    'ZBSG': (39.2732, 112.6916, '朔州滋润'),
    'ZBSJ': (38.2807, 114.697, '石家庄'),
    'ZBSN': (39.7178, 118.0026, '唐山三女河'),
    'ZBTJ': (39.1244, 117.346, '天津'),
    'ZBTL': (43.5567, 122.2, '通辽'),
    'ZBUC': (41.1303, 113.1073, '乌兰察布'),
    'ZBUH': (39.7934, 106.7993, '乌海'),
    'ZBUL': (46.1953, 122.0083, '乌兰浩特'),
    'ZBUT': (41.6944, 108.3784, '乌拉特中旗'),
    'ZBXH': (43.9156, 115.964, '锡林浩特'),
    'ZBXZ': (38.5975, 112.9692, '忻州'),
    'ZBYC': (35.1178, 111.034, '运城关公'),
    'ZBYN': (37.7469, 112.628, '太原'),
    'ZBYZ': (40.9264, 107.7409, '巴彦淖尔'),
    'ZBZJ': (40.7387, 114.9334, '张家口宁远'),
    'ZBZL': (47.8659, 122.7687, '扎兰屯'),
    'ZGBH': (21.5387, 109.2937, '北海'),
    'ZGBS': (23.7206, 106.96, '百色右江'),
    'ZGCD': (28.9189, 111.64, '常德'),
    'ZGCJ': (27.4431, 109.7047, '怀化'),
    'ZGCZ': (25.7534, 112.8454, '郴州'),
    'ZGDY': (29.1047, 110.4428, '张家界荷花'),
    'ZGFS': (23.0825, 113.0708, '佛山'),
    'ZGGG': (23.3924, 113.299, '广州白云'),
    'ZGHA': (28.1892, 113.22, '长沙黄花'),
    'ZGHC': (24.8043, 107.7108, '河池'),
    'ZGHY': (26.7221, 112.618, '衡阳'),
    'ZGHZ': (23.05, 114.6, '惠州'),
    'ZGKL': (25.2198, 110.0396, '桂林'),
    'ZGLG': (26.3387, 111.61, '永州'),
    'ZGMX': (24.2634, 116.0979, '梅州'),
    'ZGNN': (22.5981, 108.1819, '南宁吴圩'),
    'ZGOW': (23.552, 116.5033, '揭阳'),
    'ZGSD': (22.0064, 113.376, '珠海金湾'),
    'ZGSY': (26.8061, 110.641, '邵阳'),
    'ZGSZ': (22.6395, 113.8033, '深圳宝安'),
    'ZGWZ': (23.4032, 111.0933, '梧州'),
    'ZGXX': (28.4972, 109.5218, '湘西'),
    'ZGYL': (22.433, 110.12, '玉林'),
    'ZGYY': (29.3117, 113.2816, '岳阳'),
    'ZGZH': (24.2075, 109.391, '柳州'),
    'ZGZJ': (21.4817, 110.5903, '湛江'),
    'ZHCC': (34.5265, 113.8492, '郑州'),
    'ZHEC': (30.3412, 115.0393, '鄂州'),
    'ZHES': (30.3203, 109.485, '恩施'),
    'ZHHH': (30.7748, 114.2137, '武汉'),
    'ZHJZ': (30.2928, 112.4485, '荆州'),
    'ZHLY': (34.7411, 112.388, '洛阳'),
    'ZHNY': (32.9827, 112.6175, '南阳'),
    'ZHQQ': (35.8708, 114.4619, '安阳'),
    'ZHSN': (31.626, 110.34, '神农架'),
    'ZHSY': (32.5929, 110.9063, '十堰'),
    'ZHXF': (32.1522, 112.2917, '襄阳'),
    'ZHXY': (32.5408, 114.0791, '信阳明港'),
    'ZHYC': (30.5541, 111.4826, '宜昌'),
    'ZJHK': (19.9349, 110.459, '海口'),
    'ZJQH': (19.141, 110.4528, '琼海'),
    'ZJSY': (18.3029, 109.412, '三亚'),
    'ZLAK': (32.757, 108.8734, '安康'),
    'ZLDH': (40.162, 94.8128, '敦煌'),
    'ZLDL': (37.1253, 97.2687, '德令哈'),
    'ZLGL': (34.4181, 100.3011, '果洛玛沁'),
    'ZLGM': (36.4006, 94.7861, '格尔木'),
    'ZLGY': (36.0789, 106.2169, '固原'),
    'ZLHB': (38.0081, 100.6451, '海北祁连'),
    'ZLHX': (38.2016, 90.8378, '茫崖花土沟'),
    'ZLHZ': (33.1335, 107.2038, '汉中西关'),
    'ZLIC': (38.3228, 106.3932, '银川河东'),
    'ZLJC': (38.5422, 102.3483, '金昌'),
    'ZLJQ': (39.8591, 98.3393, '嘉峪关'),
    'ZLLL': (36.5152, 103.62, '兰州中川'),
    'ZLLN': (33.7899, 105.79, '陇南'),
    'ZLQY': (35.8026, 107.5989, '庆阳'),
    'ZLTS': (34.5601, 105.8603, '天水麦积山'),
    'ZLXH': (34.819, 102.6223, '甘南夏河'),
    'ZLXN': (36.5277, 102.0402, '西宁'),
    'ZLXY': (34.4422, 108.7624, '西安咸阳'),
    'ZLYA': (36.4794, 109.4641, '延安南泥湾'),
    'ZLYL': (38.3597, 109.5909, '榆林'),
    'ZLYS': (32.8364, 97.0364, '玉树'),
    'ZLZW': (37.5731, 105.1545, '中卫'),
    'ZLZY': (38.8019, 100.675, '张掖甘州'),
    'ZPBS': (25.0533, 99.1683, '保山'),
    'ZPCW': (23.2763, 99.3732, '沧源'),
    'ZPDL': (25.6494, 100.319, '大理'),
    'ZPDQ': (27.7936, 99.6772, '迪庆香格里拉'),
    'ZPJH': (21.9746, 100.7622, '景洪'),
    'ZPJM': (22.4177, 99.784, '澜沧'),
    'ZPLC': (23.7381, 100.025, '临沧'),
    'ZPLJ': (26.6775, 100.2449, '丽江三义'),
    'ZPMS': (24.4011, 98.5317, '芒市'),
    'ZPPP': (25.1103, 102.9367, '昆明'),
    'ZPSM': (22.7933, 100.959, '思茅'),
    'ZPWS': (23.5583, 104.3255, '文山'),
    'ZSAM': (24.5439, 118.1275, '厦门高崎'),
    'ZSAQ': (30.5822, 117.05, '安庆'),
    'ZSCG': (31.9205, 119.7755, '常州'),
    'ZSCN': (28.8648, 115.9027, '南昌'),
    'ZSDY': (37.5014, 118.7899, '东营'),
    'ZSFY': (32.8822, 115.7344, '阜阳'),
    'ZSFZ': (25.9293, 119.6725, '福州'),
    'ZSGZ': (25.8533, 114.7789, '赣州'),
    'ZSHC': (30.2361, 120.4289, '杭州萧山'),
    'ZSHZ': (35.213, 115.7367, '菏泽'),
    'ZSJD': (29.3386, 117.176, '景德镇'),
    'ZSJG': (35.6474, 116.7433, '济宁大安'),
    'ZSJJ': (29.4769, 115.8011, '九江'),
    'ZSJN': (36.8572, 117.216, '济南'),
    'ZSJU': (28.9661, 118.8988, '衢州'),
    'ZSJX': (30.7, 120.6769, '嘉兴南湖'),
    'ZSLG': (34.4141, 119.179, '连云港'),
    'ZSLO': (25.6759, 116.7459, '龙岩'),
    'ZSLQ': (28.5622, 121.429, '台州'),
    'ZSLY': (35.0529, 118.4118, '临沂'),
    'ZSNB': (29.8267, 121.462, '宁波'),
    'ZSNJ': (31.735, 118.8659, '南京'),
    'ZSNT': (32.0736, 120.9801, '南通'),
    'ZSOF': (31.9878, 116.9769, '合肥'),
    'ZSPD': (31.1434, 121.805, '上海浦东'),
    'ZSQD': (36.362, 120.0882, '青岛'),
    'ZSQZ': (24.7959, 118.5886, '泉州'),
    'ZSRZ': (35.405, 119.3244, '日照'),
    'ZSSH': (33.7927, 119.1267, '淮安涟水'),
    'ZSSM': (26.4263, 117.8336, '三明'),
    'ZSSR': (28.3797, 117.9643, '上饶'),
    'ZSSS': (31.1981, 121.3343, '上海虹桥'),
    'ZSTX': (29.7333, 118.256, '黄山'),
    'ZSWA': (31.1045, 118.6669, '芜湖'),
    'ZSWF': (36.6467, 119.119, '潍坊'),
    'ZSWH': (37.1871, 122.229, '威海'),
    'ZSWX': (31.497, 120.4304, '无锡'),
    'ZSWY': (27.7019, 118.001, '武夷山'),
    'ZSWZ': (27.9106, 120.8535, '温州永强'),
    'ZSXZ': (34.0591, 117.5553, '徐州观音'),
    'ZSYA': (32.5634, 119.7198, '扬州'),
    'ZSYC': (27.8025, 114.3062, '宜春明月山'),
    'ZSYN': (33.4283, 120.2054, '盐城'),
    'ZSYT': (37.6597, 120.9781, '烟台'),
    'ZSYW': (29.3421, 120.0312, '义乌'),
    'ZSZS': (29.9339, 122.3623, '舟山'),
    'ZUAL': (32.0979, 80.054, '阿里'),
    'ZUAS': (26.2606, 105.8733, '安顺'),
    'ZUBD': (30.5536, 97.1083, '昌都'),
    'ZUBJ': (27.2671, 105.4721, '毕节'),
    'ZUCK': (29.7123, 106.6519, '重庆'),
    'ZUDA': (31.0488, 107.4356, '达州金垭'),
    'ZUDC': (29.3163, 100.0603, '稻城'),
    'ZUDX': (31.1302, 107.4295, '达州'),
    'ZUGU': (32.3903, 105.6946, '广元'),
    'ZUGY': (26.5418, 106.804, '贵阳'),
    'ZUGZ': (31.7575, 99.5542, '甘孜'),
    'ZUJZ': (32.8533, 103.6822, '九寨黄龙'),
    'ZUKD': (30.1425, 101.7387, '康定'),
    'ZUKJ': (26.972, 107.988, '凯里'),
    'ZULA': (31.502, 106.0344, '阆中古城'),
    'ZULB': (25.4525, 107.9617, '荔波'),
    'ZULS': (29.298, 90.912, '拉萨'),
    'ZULZ': (29.0304, 105.4684, '泸州'),
    'ZUMT': (27.9618, 106.4354, '遵义'),
    'ZUMY': (31.4281, 104.741, '绵阳'),
    'ZUNC': (30.7981, 106.1642, '南充'),
    'ZUNP': (26.3222, 109.1499, '黎平'),
    'ZUNZ': (29.3033, 94.3353, '林芝米林'),
    'ZUPS': (26.6094, 104.979, '六盘水'),
    'ZUQJ': (29.5133, 108.8311, '黔江'),
    'ZURK': (29.3509, 89.2992, '日喀则'),
    'ZUSH': (28.4224, 92.3481, '山南隆子'),
    'ZUTC': (24.9381, 98.4858, '腾冲'),
    'ZUTF': (30.3125, 104.4413, '成都天府'),
    'ZUTR': (27.8833, 109.3089, '铜仁'),
    'ZUUU': (30.5583, 103.946, '成都双流'),
    'ZUWL': (29.4657, 107.6937, '武隆'),
    'ZUWS': (31.069, 109.709, '巫山'),
    'ZUWX': (30.8017, 108.433, '万州五桥'),
    'ZUXC': (27.9891, 102.184, '西昌'),
    'ZUYB': (28.8584, 104.5262, '宜宾'),
    'ZUYI': (25.0834, 104.9608, '兴义'),
    'ZUZH': (26.54, 101.7985, '攀枝花保安营'),
    'ZUZY': (27.8107, 107.2472, '遵义'),
    'ZWAK': (41.2625, 80.2917, '阿克苏'),
    'ZWAL': (40.4347, 81.2621, '阿拉尔'),
    'ZWAT': (47.7499, 88.0858, '阿勒泰'),
    'ZWBL': (44.8955, 82.3001, '博乐'),
    'ZWCM': (38.2345, 85.4655, '且末'),
    'ZWFY': (46.8042, 89.512, '富蕴'),
    'ZWHM': (42.8414, 93.6692, '哈密'),
    'ZWHZ': (44.2421, 85.8905, '石河子'),
    'ZWKC': (41.6779, 82.8729, '库车龟兹'),
    'ZWKL': (41.615, 86.1408, '库尔勒'),
    'ZWKM': (45.4665, 84.9527, '克拉玛依'),
    'ZWKN': (48.2223, 86.9959, '布尔津'),
    'ZWNL': (43.4318, 83.3786, '新源'),
    'ZWRQ': (38.9747, 88.0083, '若羌'),
    'ZWSC': (38.2454, 77.0561, '莎车'),
    'ZWSH': (39.5423, 76.0202, '喀什'),
    'ZWTC': (46.6725, 83.3408, '塔城'),
    'ZWTL': (43.0308, 89.0987, '吐鲁番'),
    'ZWTN': (37.0385, 79.8649, '和田'),
    'ZWWW': (43.9136, 87.4794, '乌鲁木齐地窝堡'),
    'ZWYN': (43.9558, 81.3303, '伊宁'),
    'ZWYT': (36.8085, 81.7827, '于田'),
    'ZYAS': (41.1053, 122.854, '鞍山'),
    'ZYBA': (45.5053, 123.0197, '白城'),
    'ZYBS': (42.0669, 127.6022, '白山'),
    'ZYCC': (43.9962, 125.685, '长春'),
    'ZYCH': (39.2664, 122.667, '长海'),
    'ZYCY': (41.5381, 120.435, '朝阳'),
    'ZYDD': (40.0255, 124.2867, '丹东'),
    'ZYDQ': (46.7509, 125.1386, '大庆'),
    'ZYDU': (48.441, 126.1284, '五大连池'),
    'ZYFY': (48.1972, 134.363, '抚远'),
    'ZYHB': (45.6234, 126.25, '哈尔滨'),
    'ZYHE': (50.1716, 127.3089, '黑河'),
    'ZYJD': (50.3714, 124.1175, '加格达奇'),
    'ZYJM': (46.8428, 130.4643, '佳木斯东郊'),
    'ZYJS': (47.1082, 132.6579, '建三江'),
    'ZYJX': (45.293, 131.193, '鸡西'),
    'ZYJZ': (40.936, 121.2771, '锦州'),
    'ZYLD': (47.7521, 129.0191, '伊春林都'),
    'ZYMD': (44.5252, 129.5686, '牡丹江'),
    'ZYMH': (52.9169, 122.4228, '漠河'),
    'ZYQQ': (47.23, 123.9142, '齐齐哈尔三家子'),
    'ZYSQ': (44.9311, 124.5521, '松原查干湖'),
    'ZYTL': (38.9657, 121.5385, '大连'),
    'ZYTN': (42.0484, 125.734, '通化'),
    'ZYTX': (41.6398, 123.4837, '沈阳桃仙'),
    'ZYYJ': (42.8828, 129.451, '延吉'),
    'ZYYK': (40.5425, 122.3586, '营口'),
}

# IATA → ICAO 常见别名（用户常直接输入三字码）
IATA_TO_ICAO = {
    'LZG': 'ZULA', 'JNH': 'ZSJX', 'AQG': 'ZSAQ', 'JHG': 'ZPJH',
}

def norm_icao(code):
    code = (code or '').strip().upper()
    if len(code) == 3:
        return IATA_TO_ICAO.get(code, code)
    return code

# ── WX Code mapping ───────────────────────────────────────────────
WX_NAME = {
    0: 'SKC', 1: 'FEW', 2: 'SCT', 3: 'BKN',
    45: 'FG', 48: 'FZFG',
    51: 'DZ', 53: 'DZ', 55: 'DZ',
    61: 'RA', 63: 'RA', 65: 'RA',
    71: 'SN', 73: 'SN', 75: 'SN',
    80: 'SHRA', 81: 'SHRA', 82: 'SHRA',
    95: 'TS', 96: 'TSGR',
}

# ── Helpers ───────────────────────────────────────────────────────
def fetch_url(url, timeout=15):
    """Fetch URL with proper headers and proxy support."""
    req = urllib.request.Request(url, headers={
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
        'Accept': 'text/html,application/json,text/plain,*/*',
        'Accept-Language': 'en-US,en;q=0.5',
    })
    try:
        with _build_opener().open(req, timeout=timeout) as resp:
            return resp.read().decode('utf-8', errors='replace')
    except Exception:
        return None

def bjt_to_utc(bjt_str):
    """Convert BJT HHMM to UTC hours. Returns (utc_hour, minute)."""
    try:
        h = int(bjt_str[:2])
        m = int(bjt_str[2:4])
        utc_h = (h - 8) % 24
        return utc_h, m
    except:
        return None, None

def bjt_datetime_to_utc_date(date_str, bjt_time_str, is_arrival_next_day=False):
    """Given a BJT date and HHMM time, return the UTC date string and UTC hour.
    Handles day rollover when BJT hour < 8 (UTC is previous day)."""
    try:
        bjt_date = datetime.strptime(date_str, '%Y-%m-%d')
        if is_arrival_next_day:
            bjt_date += timedelta(days=1)
        bjt_hour = int(bjt_time_str[:2])
        bjt_min = int(bjt_time_str[2:4])
        bjt_dt = bjt_date.replace(hour=bjt_hour, minute=bjt_min)
        utc_dt = bjt_dt - timedelta(hours=8)
        return utc_dt.strftime('%Y-%m-%d'), utc_dt.hour, utc_dt.minute
    except:
        return None, None, None

_WX_ORDER = {'LOW': 0, 'MED': 1, 'HIGH': 2}

def _wind_risk(gust_ms=None, spd_ms=None):
    """风风险：阵风>12.5m/s（>25kt）HIGH；阵风≥7m/s（约≥15kt）或持续风≥10m/s MED。"""
    try:
        if gust_ms is not None and gust_ms > 12.5:
            return 'HIGH'
        if (gust_ms is not None and gust_ms >= 7) or (spd_ms is not None and spd_ms >= 10):
            return 'MED'
    except Exception:
        pass
    return 'LOW'

def risk_wx(pop, vis, ws_code, gust_ms=None, spd_ms=None):
    """Determine WX risk level（能见度/天气现象 + 阵风）。"""
    is_ts = ws_code in (95, 96)
    lvl = 'LOW'
    # HIGH: TS, or vis below CAT I minima (550m), or heavy rain with low vis
    if is_ts or (vis is not None and vis < 800):
        lvl = 'HIGH'
    elif (pop is not None and pop > 70 and vis is not None and vis < 3000):
        lvl = 'HIGH'
    # MED: moderate rain probability, or vis 800-5000m
    elif (pop is not None and 30 <= pop <= 70) or (vis is not None and 800 <= vis <= 5000):
        lvl = 'MED'
    wr = _wind_risk(gust_ms, spd_ms)
    return wr if _WX_ORDER[wr] > _WX_ORDER[lvl] else lvl

def _taf_wind_extreme(texts):
    """从 TAF 组文本取最大持续风/阵风（统一换算 m/s）。"""
    worst_s = worst_g = 0.0
    for t in texts:
        for m in re.finditer(r'\b(\d{3}|VRB)(\d{2,3})(?:G(\d{2,3}))?(KT|MPS)\b', (t or '').upper()):
            f = 0.514444 if m.group(4) == 'KT' else 1.0
            worst_s = max(worst_s, int(m.group(2)) * f)
            if m.group(3):
                worst_g = max(worst_g, int(m.group(3)) * f)
    return worst_s, worst_g

def _apply_taf_wind(result):
    """把 TAF 风（含阵风）并入风险等级，供天气摘要与 MED 判定使用。"""
    spd, gst = _taf_wind_extreme([result.get('base', '')] + list(result.get('target_groups') or []))
    result['wind_spd_ms'] = round(spd, 1)
    result['gust_ms'] = round(gst, 1)
    wr = _wind_risk(gst if gst else None, spd if spd else None)
    if _WX_ORDER[wr] > _WX_ORDER.get(result.get('risk', 'LOW'), 0):
        result['risk'] = wr


_WX_MISSING_WORDS = ('缺失', '未获取', '无法获取', '获取失败', '无数据', '没有数据', '数据为空', '数据块为空', '为空', '无实况', '没有实况', '未获取实时')
def resolve_coords(icao):
    """解析机场坐标: 预置库 → AviationWeather stationinfo → None。"""
    if icao in AIRPORTS:
        return AIRPORTS[icao]
    if icao in _coord_cache:
        return _coord_cache[icao]
    result = None
    try:
        txt = fetch_url(f'https://aviationweather.gov/api/data/stationinfo?ids={icao}&format=json', timeout=10)
        if txt:
            arr = json.loads(txt)
            if isinstance(arr, list) and arr and arr[0].get('lat') is not None:
                result = (float(arr[0]['lat']), float(arr[0]['lon']), arr[0].get('site') or icao)
    except Exception:
        result = None
    _coord_cache[icao] = result
    return result

def get_wx(icao, date_str, target_hour_bjt):
    """Fetch hourly weather from Open-Meteo for a target BJT hour."""
    coords = resolve_coords(icao)
    if not coords:
        return None
    lat, lon, name = coords
    url = (
        f'https://api.open-meteo.com/v1/forecast?'
        f'latitude={lat}&longitude={lon}'
        '&hourly=precipitation,precipitation_probability,rain,'
        'wind_speed_10m,wind_direction_10m,wind_gusts_10m,visibility,weather_code,'
        'temperature_2m,apparent_temperature,dew_point_2m'
        f'&start_date={date_str}&end_date={date_str}'
        '&timezone=Asia%2FShanghai&wind_speed_unit=ms'
    )
    try:
        data = json.loads(fetch_url(url))
        if not data or 'hourly' not in data:
            return None
        h = data['hourly']
        # Find target hour
        target_key = f'{date_str}T{target_hour_bjt:02d}:00'
        if target_key not in h['time']:
            return None
        i = h['time'].index(target_key)
        return {
            'icao': icao,
            'time': target_key,
            'precip': h['precipitation'][i],
            'pop': h['precipitation_probability'][i],
            'rain': h['rain'][i],
            'wind_spd': h['wind_speed_10m'][i],
            'wind_dir': h['wind_direction_10m'][i],
            'wind_gst': h['wind_gusts_10m'][i],
            'vis': h['visibility'][i],
            'wx_code': h['weather_code'][i],
            'wx_name': WX_NAME.get(h['weather_code'][i], str(h['weather_code'][i])),
            'temp': h['temperature_2m'][i],
            'feels': h['apparent_temperature'][i],
            'dew': h['dew_point_2m'][i],
        }
    except Exception as e:
        return None

# ── TAF ───────────────────────────────────────────────────────────
def taf_icao_of(raw):
    """从TAF原始文本提取ICAO四字码（用于把粘贴的TAF归属到对应机场）。"""
    m = re.search(r'TAF\s+(?:AMD\s+|COR\s+)?([A-Z]{4})', raw or '')
    return m.group(1) if m else ''

def parse_taf_issue(raw_taf):
    """Extract ISSUE time from raw TAF text."""
    m = re.search(r'TAF\s+(?:(?:AMD|COR)\s+)?[A-Z]{4}\s+(\d{6})Z', raw_taf)
    if m:
        return m.group(1) + 'Z'
    return None

def parse_taf_valid(raw_taf):
    """Extract VALID period from raw TAF text."""
    m = re.search(r'TAF\s+(?:(?:AMD|COR)\s+)?[A-Z]{4}\s+\d{6}Z\s+(\d{4}/\d{4})', raw_taf)
    if m:
        return m.group(1)
    return None

def parse_taf_groups(raw_taf):
    """Extract BASE, TEMPO, BECMG, FM, PROB groups."""
    groups = {'BASE': '', 'TEMPO': [], 'BECMG': [], 'FM': [], 'PROB': []}
    # Remove TAF header line
    body = re.sub(r'^TAF\s+(?:(?:AMD|COR)\s+)?[A-Z]{4}\s+\d{6}Z\s+\d{4}/\d{4}\s*', '', raw_taf.strip().rstrip('='))
    # Remove TX/TN
    body = re.sub(r'TX\d{2}/\d{4}Z\s*', '', body)
    body = re.sub(r'TN\d{2}/\d{4}Z\s*', '', body)
    # Split by change indicators
    parts = re.split(r'\s+(?=TEMPO|BECMG|FM|PROB\d{2})', body.strip())
    if parts:
        groups['BASE'] = parts[0].strip()
    for part in parts[1:]:
        m = re.match(r'(TEMPO|BECMG|FM|PROB\d{2})\s+(.*)', part)
        if m:
            key = m.group(1)
            val = m.group(2).strip()
            if key.startswith('PROB'):
                groups['PROB'].append(f'{key} {val}')
            else:
                groups[key].append(f'{key} {val}')
    return groups

def taf_valid_covers(valid_str, target_utc_h, target_utc_m, date_str):
    """Check if TAF valid period covers target UTC time."""
    try:
        m = re.match(r'(\d{2})(\d{2})/(\d{2})(\d{2})', valid_str)
        if not m:
            return False
        start_day, start_h, end_day, end_h = map(int, m.groups())
        target_day = int(date_str[-2:])
        target_total = target_day * 100 + target_utc_h
        start_total = start_day * 100 + start_h
        end_total = end_day * 100 + end_h
        # Handle month rollover
        if end_total < start_total:
            if target_total < start_total:
                target_total += 3100  # add max days
            end_total += 3100
        return start_total <= target_total <= end_total
    except:
        return False

def taf_target_in_group(valid_str, group_str, target_utc_h, target_utc_m, date_str, before_h=0, after_h=0):
    """Check if target time window (target-before_h ~ target+after_h) overlaps a change group."""
    try:
        m = re.match(r'(\d{2})(\d{2})/(\d{2})(\d{2})', valid_str)
        if not m:
            return False
        target_day = int(date_str[-2:])
        t = target_day * 1440 + target_utc_h * 60 + target_utc_m
        t_start = t - before_h * 60
        t_end = t + after_h * 60

        time_match = re.search(r'(\d{2})(\d{2})/(\d{2})(\d{2})', group_str)
        if time_match:
            g_day1, g_h1, g_day2, g_h2 = map(int, time_match.groups())
            g_start = g_day1 * 1440 + g_h1 * 60
            g_end = g_day2 * 1440 + g_h2 * 60
            if g_end < g_start:
                g_end += 31 * 1440
                if t_start < g_start:
                    t_start += 31 * 1440
                    t_end += 31 * 1440
            if before_h == 0 and after_h == 0:
                return g_start <= t <= g_end
            # 影响窗口用开区间：变化组恰好在"目标+3h"边界开始时不算影响
            # （TAF 变化组只有小时精度，边界相接会被误判成落地时段有雷雨）
            return g_start < t_end and g_end > t_start
        return False
    except:
        return False

def _attach_taf_temps(result, raw, date_str):
    """解析 TAF 的 TX/TN 温度极值（只展示，不参与风险），并换算成 BJT。"""
    for _tag, _key in (('TX', 'tx'), ('TN', 'tn')):
        # TAF 温度组格式 TX22/1407Z（日+小时）；长时效 TAF 可出现多组，取最高/最低
        _vals = re.findall(rf'{_tag}(\d{{2}})/(\d{{2}})(\d{{2}})Z', raw or '')
        if not _vals:
            continue
        _pick = max(_vals, key=lambda x: int(x[0])) if _tag == 'TX' else min(_vals, key=lambda x: int(x[0]))
        _c, _d, _hh = map(int, _pick)
        try:
            _dt = datetime.strptime(date_str, '%Y-%m-%d').replace(day=_d, hour=_hh, minute=0) \
                  + timedelta(hours=8)
            result[_key] = {'c': _c, 'bjt': f'{_dt.day}日{_dt:%H:%M}'}
        except Exception:
            result[_key] = {'c': _c, 'bjt': ''}

def get_taf(icao, date_str, target_utc_h, target_utc_m):
    """Fetch TAF from multiple sources, return best one."""
    sources = []

    # Source 1: AviationWeather raw
    raw_text = fetch_url(f'https://aviationweather.gov/api/data/taf?ids={icao}&format=raw')
    if raw_text and raw_text.strip():
        issue = parse_taf_issue(raw_text)
        if issue:
            sources.append(('AviationWeather RAW', raw_text.strip(), issue))

    # Source 2: AviationWeather JSON
    json_text = fetch_url(f'https://aviationweather.gov/api/data/taf?ids={icao}&format=json')
    if json_text:
        try:
            jdata = json.loads(json_text)
            if isinstance(jdata, list) and len(jdata) > 0:
                raw = jdata[0].get('rawTAF', '')
                if raw:
                    issue = parse_taf_issue(raw)
                    if issue:
                        sources.append(('AviationWeather JSON', raw, issue))
        except:
            pass

    if not sources:
        return {'error': 'NO_TAF', 'message': '无可用TAF数据'}

    # Pick latest by ISSUE
    sources.sort(key=lambda x: x[2], reverse=True)
    best_name, best_raw, best_issue = sources[0]

    valid = parse_taf_valid(best_raw)
    covers = taf_valid_covers(valid, target_utc_h, target_utc_m, date_str) if valid else False

    result = {
        'source': best_name,
        'issue': best_issue,
        'valid': valid,
        'covers': covers,
        'raw': best_raw,
    }
    _attach_taf_temps(result, best_raw, date_str)

    if covers:
        groups = parse_taf_groups(best_raw)
        result['base'] = groups['BASE']
        result['has_tempo'] = len(groups['TEMPO']) > 0
        result['has_becmg'] = len(groups['BECMG']) > 0
        result['has_fm'] = len(groups['FM']) > 0
        result['has_prob'] = len(groups['PROB']) > 0

        # 变化组：target_groups=精确覆盖目标时刻（决定风险）；impact_groups=落入前2h~后3h影响窗口（用于高亮）
        result['target_groups'] = []
        result['impact_groups'] = []
        for g_type, g_list in [('TEMPO', groups['TEMPO']), ('BECMG', groups['BECMG']),
                                 ('FM', groups['FM']), ('PROB', groups['PROB'])]:
            for g in g_list:
                exact = taf_target_in_group(valid, g, target_utc_h, target_utc_m, date_str)
                near = taf_target_in_group(valid, g, target_utc_h, target_utc_m, date_str,
                                           WX_WIN_BEFORE, WX_WIN_AFTER)
                if exact:
                    result['target_groups'].append(g)
                elif near:
                    result['impact_groups'].append(g)

        # Risk assessment
        result['risk'] = 'LOW'
        for g in result['target_groups']:
            g_upper = g.upper()
            if any(kw in g_upper for kw in ['TSRA', '+TSRA', 'TS', '+TS', 'CB']):
                result['risk'] = 'HIGH'
            elif any(kw in g_upper for kw in ['SHRA', '+SHRA', 'RA', 'FG', 'BR']):
                if result['risk'] != 'HIGH':
                    result['risk'] = 'MED'

        _apply_taf_wind(result)

    return result

# ── Cached wrappers (avoid double-fetch when AI agent + brief both run) ──
def get_wx_cached(icao, date_str, target_hour_bjt):
    key = (icao, date_str, target_hour_bjt)
    now = datetime.now(timezone.utc)
    with _cache_lock:
        hit = _wx_cache.get(key)
        if hit and (now - hit[0]).total_seconds() < 600:
            return hit[1]
    val = get_wx(icao, date_str, target_hour_bjt)
    if val:
        with _cache_lock:
            _wx_cache[key] = (now, val)
    return val

def get_taf_cached(icao, date_str, target_utc_h, target_utc_m):
    key = (icao, date_str, target_utc_h, target_utc_m)
    now = datetime.now(timezone.utc)
    with _cache_lock:
        hit = _taf_cache.get(key)
        if hit and (now - hit[0]).total_seconds() < 600:
            return hit[1]
    val = get_taf(icao, date_str, target_utc_h, target_utc_m)
    if val and not val.get('error'):
        with _cache_lock:
            _taf_cache[key] = (now, val)
    return val

# ── NOTAM ─────────────────────────────────────────────────────────
def notam_series_offset(notam_id):
    """通告系列字母决定时间基准: C/K = 北京时(BJT, UTC+8); 其余(A/E/F/G/L/U/W/Y…) = UTC。"""
    s = str(notam_id or '').strip().upper()[:1]
    return timedelta(hours=-8) if s in ('C', 'K') else timedelta(0)

def check_notam_expired(expires_str, notam_id=None):
    """Check if NOTAM has expired (series-aware timezone)."""
    now = datetime.now(timezone.utc)
    # Strip timezone suffix and normalize
    expires_str = (expires_str or '').strip()
    expires_str = re.sub(r'\s+UTC$', '', expires_str, flags=re.IGNORECASE)

    if 'UNTIL FURTHER NOTICE' in expires_str.upper() or 'UFN' in expires_str.upper() or 'PERM' in expires_str.upper():
        return False

    off = notam_series_offset(notam_id)
    # Try various date formats (case-insensitive month names)
    for fmt in ['%b %d, %Y %H:%M', '%b %d, %Y', '%Y-%m-%d %H:%M', '%Y-%m-%d']:
        try:
            exp_dt = datetime.strptime(expires_str, fmt)
            if 'H' not in fmt:
                exp_dt = exp_dt.replace(hour=23, minute=59)
            exp_dt = exp_dt.replace(tzinfo=timezone.utc) + off
            return now > exp_dt
        except:
            continue

    return False  # Can't parse, assume active

def _notam_time_to_dt(s, is_end, offset=None):
    """Parse a NOTAM effective/expiry string into a timezone-aware UTC datetime.
    offset: series timezone offset (C/K series = -8h)."""
    if not s:
        return None
    off = offset or timedelta(0)
    t = str(s).upper()
    if 'UFN' in t or 'UNTIL FURTHER' in t or 'PERM' in t or '永久' in t:
        return (datetime.max if is_end else datetime.min).replace(tzinfo=timezone.utc)
    m = re.search(r'(\d{4})-(\d{2})-(\d{2})(?:[ T](\d{2}):(\d{2}))?', t)
    if m:
        return datetime(int(m.group(1)), int(m.group(2)), int(m.group(3)),
                        int(m.group(4) or (23 if is_end else 0)),
                        int(m.group(5) or (59 if is_end else 0)), tzinfo=timezone.utc) + off
    m = re.search(r'([A-Z]{3})\s+(\d{1,2}),?\s*(\d{4})(?:\s+(\d{2}):(\d{2}))?', t)
    if m:
        months = ['JAN', 'FEB', 'MAR', 'APR', 'MAY', 'JUN',
                  'JUL', 'AUG', 'SEP', 'OCT', 'NOV', 'DEC']
        if m.group(1) in months:
            return datetime(int(m.group(3)), months.index(m.group(1)) + 1, int(m.group(2)),
                            int(m.group(4) or 23), int(m.group(5) or 59), tzinfo=timezone.utc) + off
    return None

_SCHED_DOW = ['MON', 'TUE', 'WED', 'THU', 'FRI', 'SAT', 'SUN']
_DAY_CN = ['周一', '周二', '周三', '周四', '周五', '周六', '周日']

def parse_notam_schedule(text):
    """解析 ICAO D) 时间表，如 "1745-2130 TUE,THU AND 1730-2130 SUN"。
    返回 [(start_min, end_min, {weekday...})]；无法解析返回 []。"""
    s = (text or '').upper().replace('(', ' ').replace(')', ' ').strip()
    if not s:
        return []
    parts = []
    for seg in re.split(r'\s+AND\s+|;', s):
        mt = re.search(r'(\d{2})(\d{2})\s*-\s*(\d{2})(\d{2})', seg)
        if not mt:
            continue
        a = int(mt.group(1)) * 60 + int(mt.group(2))
        b = int(mt.group(3)) * 60 + int(mt.group(4))
        days = {_SCHED_DOW.index(d) for d in re.findall(
            r'\b(MON|TUE|WED|THU|FRI|SAT|SUN)\b', seg)}
        mr = re.search(r'\b(MON|TUE|WED|THU|FRI|SAT|SUN)\s*(?:-|THRU|TO)\s*'
                       r'(MON|TUE|WED|THU|FRI|SAT|SUN)\b', seg)
        if mr:
            i1, i2 = _SCHED_DOW.index(mr.group(1)), _SCHED_DOW.index(mr.group(2))
            days = (set(range(i1, i2 + 1)) if i1 <= i2
                    else set(range(i1, 7)) | set(range(0, i2 + 1)))
        if not days:
            days = set(range(7))
        parts.append((a, b, days))
    return parts

def schedule_cn(text, to_bjt=True):
    """D) 时间表 → 中文（默认换算为北京时间，星期随跨日顺延）。"""
    parts = parse_notam_schedule(text)
    if not parts:
        return ''
    groups, order = {}, []
    for a, b, days in parts:
        if to_bjt:
            a2, b2 = a + 480, b + 480
            shift = a2 // 1440
            a, b = a2 % 1440, b2 % 1440
            if shift:
                days = {(d + shift) % 7 for d in days}
        key = (a, b)
        if key not in groups:
            groups[key] = set()
            order.append(key)
        groups[key] |= days
    out = []
    for a, b in order:
        ds = groups[(a, b)]
        hhmm = f'{a // 60:02d}{a % 60:02d}-{b // 60:02d}{b % 60:02d}'
        label = ('每日' if len(ds) == 7
                 else '/'.join(_DAY_CN[d] for d in sorted(ds)))
        out.append(f'{label} {hhmm}')
    return '，'.join(out)

def _schedule_from_desc(desc):
    """公司 PIB 正文首部的时段行（北京时间），如 "0145-0530 WED, FRI AND 0130-0530 MON"。"""
    day = r'(?:MON|TUE|WED|THU|FRI|SAT|SUN)'
    hits = re.findall(r'\d{4}\s*-\s*\d{4}\s+(?:DLY\b|DAILY\b|'
                      + day + r'(?:\s*[,/]?\s*(?:AND\s+)?' + day + r')*)',
                      desc or '', re.I)
    if not hits:
        return ''
    out = []
    for h in hits:
        h = re.sub(r'\s+', ' ', h).strip()
        h = re.sub(r'\s+AND$', '', h, flags=re.I).rstrip(' ,')
        if h:
            out.append(h)
    return ' AND '.join(out)

def _schedule_from_aip_prose(desc):
    """从 AIP RESTRICTION/SUPPLEMENT 散文里提取周期性时段（UTC）。
    例：'BTN 1530-2200 UTC on every MON, THU, and SUN'、'BTN 0300-0400UTC ON EV MON'、
        'BTN 0200 - 0430 UTC ... daily'。返回可被 parse_notam_schedule 解析的字符串；
    仅当正文含 AIP RESTRICTION/SUPPLEMENT 时生效，避免误匹配普通报文。解析不到返回 ''。"""
    s = desc or ''
    if not re.search(r'AIP\s+(?:RESTRICTION|SUPPLEMENT)', s, re.I):
        return ''
    s = s.replace('\u2013', '-').replace('\u2014', '-').replace('\u2212', '-')
    win_re = re.compile(r'(\d{4})\s*-\s*(\d{4})\s*UTC', re.I)
    matches = list(win_re.finditer(s))
    if not matches:
        return ''
    out = []
    for i, m in enumerate(matches):
        a, b = m.group(1), m.group(2)
        nxt = matches[i + 1].start() if i + 1 < len(matches) else len(s)
        ctx = s[m.end():nxt]
        days = {_SCHED_DOW.index(d) for d in re.findall(r'\b(MON|TUE|WED|THU|FRI|SAT|SUN)\b', ctx, re.I)}
        if re.search(r'\b(DLY|DAILY)\b', ctx, re.I):
            days = set(range(7))
        if not days:
            continue
        if len(days) == 7:
            out.append(f'{a}-{b}')            # 无星期 → parse_notam_schedule 视为每日
        else:
            out.append(f'{a}-{b} ' + ' '.join(_SCHED_DOW[d] for d in sorted(days)))
    return ' AND '.join(out) if out else ''

def _derive_schedule(block):
    """为粘贴通告推导 schedule。优先级：ICAO D)（UTC）→ AIP 散文（UTC）→ 公司 PIB 首部（BJT）。
    返回 (schedule_str, is_utc, schedule_cn)；都取不到返回 ('', True, '')。"""
    s = block or ''
    md = re.search(r'D\)\s*([\s\S]+?)(?=\s*[EFG]\)|$)', s)
    if md:
        dtxt = re.sub(r'\s+', ' ', md.group(1)).strip()
        if dtxt:
            return dtxt, True, schedule_cn(dtxt, to_bjt=True)
    prose = _schedule_from_aip_prose(s)
    if prose:
        return prose, True, schedule_cn(prose, to_bjt=True)
    lead = _schedule_from_desc(s)
    if lead:
        return lead, False, schedule_cn(lead, to_bjt=False)
    return '', True, ''

def schedule_overlaps_flight(text, fw_start, fw_end, utc=True):
    """时间表与飞行窗口是否相交；utc=False 表示时间表为北京时间（公司 PIB）。"""
    parts = parse_notam_schedule(text)
    if not parts:
        return None
    if not utc:
        conv = []
        for a, b, days in parts:
            a2, b2 = a - 480, b - 480
            shift = a2 // 1440
            a, b = a2 % 1440, b2 % 1440
            if shift:
                days = {(d + shift) % 7 for d in days}
            conv.append((a, b, days))
        parts = conv
    d0 = fw_start.astimezone(timezone.utc).date()
    d1 = fw_end.astimezone(timezone.utc).date()
    span = min((d1 - d0).days, 10)
    for i in range(span + 1):
        day = d0 + timedelta(days=i)
        for a, b, days in parts:
            if day.weekday() not in days:
                continue
            ws = datetime(day.year, day.month, day.day, tzinfo=timezone.utc) + timedelta(minutes=a)
            dur = (b - a) if b >= a else (b + 1440 - a)
            we = ws + timedelta(minutes=dur)
            if ws <= fw_end and we >= fw_start:
                return True
    return False

def notam_overlaps_flight(notam, fw_start, fw_end):
    """True if the NOTAM validity window overlaps the flight window.
    Missing time info is treated conservatively as overlapping (active)."""
    if fw_start is None or fw_end is None:
        return True
    off = notam_series_offset(notam.get('id'))
    s = _notam_time_to_dt(notam.get('effective') or notam.get('eff_from'), False, off)
    e = _notam_time_to_dt(notam.get('expires'), True, off)
    start = s if s is not None else datetime.min.replace(tzinfo=timezone.utc)
    end = e if e is not None else datetime.max.replace(tzinfo=timezone.utc)
    if not (start <= fw_end and end >= fw_start):
        return False
    # D) 时间表：整体有效期相交不代表时段内生效，需再看具体星期/时段
    if notam.get('schedule'):
        hit = schedule_overlaps_flight(notam['schedule'], fw_start, fw_end,
                                       notam.get('schedule_utc', True))
        if hit is False:
            return False
    return True

def classify_notam(notam, fw_start=None, fw_end=None):
    """Classify NOTAM into risk level (supports English ICAO + JEP Pro Chinese)."""
    desc = notam['desc'].upper()
    q_code = notam.get('q_code', '').upper()

    # ── 时间相关性: 通告生效窗口与该机场[操作时间-2h, +3h]无交集 → 与本次飞行无关 → LOW ──
    notam['timeIrrelevant'] = False
    if (fw_start is not None and fw_end is not None
            and not notam_overlaps_flight(notam, fw_start, fw_end)):
        notam['timeIrrelevant'] = True
        return 'LOW'

    # ── 最高优先级: 通告明确声明"对起降性能无影响" → 强制 LOW (障碍物/塔吊类) ──
    # 覆盖表格表头 "影响的飞行程序及起飞航径区" 造成的误判
    if re.search(r'NO INFLUENCE ON TAKEOFF AND LANDING PERFORMANCE|NO IMPACT ON TAKE-?OFF', desc) or \
       re.search(r'对起飞和着陆性能(均)?无影响|对起降性能(均)?无影响|对起飞着陆性能(均)?无影响|对性能无影响|无程序影响', desc):
        return 'LOW'
    # 障碍物/障碍灯/钻井平台/塔吊：不进入风险摘要，除非明确影响起飞标准或程序
    if re.search(r'\bRIG\b|\bPLATFORM\b|(?:TOWER|OBST(?:ACLE)?)\s+LGT|\bCRANE\b|WIND\s*TURBINE', desc, re.I):
        if not re.search(r'TAKE-?OFF\s+MINIMUMS|PROCEDURE\s+AFFECTED|飞行程序', desc, re.I):
            return 'LOW'

    # ── 烟花/激光/无人机活动区：按到本场距离 + 高度判定 ──
    # 机场级通告以本场为参照（term_ref='this'），区域通告以最近起降场为参照
    q5 = q_code[:5]
    term = notam.get('term_nm')
    far_covers = notam.get('covers') or []
    near_arpt = bool(far_covers) or (term is not None and term <= DRONE_MED_NM)
    if re.search(r'FIREWORK|MODEL\s+ROCKET|LASERS?\b|SEARCHLIGHT', desc) or q5 == 'QWOLW':
        return 'MED' if near_arpt else 'LOW'
    if re.search(r'UNMANNED\s+(?:ACFT|AIRCRAFT)|\bUAS\b|\bUAV\b|\bDRONE\b|UA\s+ACT|UA\s+OPS|'
                 r'REMOTELY\s+PILOTED|\bRPAS\b|BALLOON|无人机|气球', desc) \
            or q5 in {'QWULW', 'QWALW', 'QWMLW'}:
        lo = notam.get('q_lower')
        op_alt = (lo is None) or (lo <= 150)
        return 'MED' if (near_arpt and op_alt) else 'LOW'

    # ── ATS 航段不可用/改航、RNAV(RNP) 进近程序修订 → MED ──
    if re.search(r'SEGMENT\s+[A-Z0-9]+-[A-Z0-9]+\s+OF\s+ATS\s+RTE|'
                 r'ATS\s+RTE\s+[A-Z]\d{1,3}[A-Z]?[\s\S]{0,40}?NOT\s+AVBL', desc):
        return 'MED'
    if re.search(r'(?:VOR|ILS|LOC|RNAV|RNP|GLS)\s*(?:\([^)]*\))?\s*(?:[A-Z]\s*)?RWY\s*\d', desc) and \
       re.search(r'\bDA\s*\d+|\bHAT\s*\d+|ORIG-|AMDT', desc):
        return 'MED'

    # MED: runway issues (EN)
    if any(kw in desc for kw in ['RWY CLSD', 'RUNWAY CLOSED', 'RWY DISTANCE REDUCED',
                                   'TORA CHANGED', 'TODA CHANGED', 'ASDA CHANGED', 'LDA CHANGED']):
        return 'MED'
    if re.search(r'\b(?:RWY|RUNWAY)\s+[\dRLC/]+\s+(?:CLSD|CLOSED)', desc):
        return 'MED'
    # MED: runway closure schedule (AIP SUP, e.g. "Scheduled closure of RWY ...")
    if re.search(r'CLOSURE OF RWY|RUNWAY CLOSURE SCHEDULE|SCHEDULED CLOSURE', desc):
        return 'MED'
    # MED: runway closure (CN)
    if '跑道' in desc and ('关闭' in desc or 'CLSD' in desc):
        return 'MED'
    # MED: OEI performance affected
    if '一发失效' in desc or 'ONE ENGINE FAILURE' in desc:
        return 'MED'
    # MED: bird activity / bird strike risk (CN+EN)
    if re.search(r'鸟击|迁徙鸟|候鸟|猛禽|鸟防|驱鸟|BIRD ACTIVITY|BIRD STRIKE|BIRD HAZARD|WILDLIFE|FLYING\s+FOX|FLOCK', desc) and '无鸟' not in desc:
        return 'MED'
    # MED: obstacle impacts flight performance / procedures (CN)
    if re.search(r'影响\s*RWY\s*\d+[RL]?.*(?:性能|程序|起飞|一发)', desc):
        return 'MED'
    # 排除表头 "影响的飞行程序及起飞航径区/备注" (非真实影响)
    if re.search(r'影响(?!的飞行程序).*?(?:起飞航径|爬升梯度|进近程序|着陆性能)', desc):
        return 'MED'

    # MED: NAV aids U/S / ON TEST / DO NOT USE (EN+CN) — 归入 MED, 按时间窗口判定
    if re.search(r'VOR/DME|DVOR/DME', desc) and re.search(r'U/S|UNSERVICEABLE|WITHDRAWN|OUT OF SERVICE|不提供使用|限用|停用', desc):
        return 'MED'
    if re.search(r'\bILS\b|\bLOC\b|\bDME\b|\bNDB\b|\bVOR\b|\bLDA\b', desc) and re.search(
            r'U/S|UNSERVICEABLE|UNSVC|OUT OF SERVICE|NOT AVBL|NOT AVAILABLE|ON TEST|DO NOT USE|不提供使用|停用|测试|禁止使用', desc):
        return 'MED'
    # MED: 下滑台/GP/GS 不可用（常与 ILS 同写，但不能因无 ILS 字样而漏判）
    if re.search(r'\bGP\b|GLIDE\s*(?:PATH|SLOPE)|下滑', desc) and re.search(
            r'U/S|UNSERVICEABLE|UNSVC|OUT OF SERVICE|NOT AVBL|NOT AVAILABLE|不工作|不可用|停用', desc):
        return 'MED'
    if re.search(r'APCH LGT.*DOWNGRADE|DOWNGRADE TO CAT', desc):
        return 'MED'
    if re.search(r'(SID|STAR|IAC|PROCEDURE).*?(U/S|停用)', desc):
        return 'MED'
    if re.search(r'BEARING\s+FLUCTUATION', desc):
        return 'MED'
    if re.search(r'TAKEOFF MINIMUMS', desc) and re.search(r'CRANE|OBST', desc):
        return 'MED'

    # MED: 跑道关闭（兼容 RWY04R/22L CLSD 无空格写法）
    if re.search(r'\b(?:RWY|RUNWAY)\s*[\dRLC]{1,3}(?:\s*/\s*[\dRLC]{1,3})?\s+(?:CLSD|CLOSED)', desc):
        return 'MED'
    # ── 灯光类通告：跑道灯光/助航设施不可用 → MED；滑行道灯光关闭 → GND CHECK（非关闭类）──
    # 注意：障碍灯（OBST LGT）不在此处理，仍归 LOW
    # GND CHECK: 设施不符合标准（等待位置标志/中线灯/保护灯 NOT STD / NOT TO STD）
    if re.search(r'\bNOT\s+(?:TO\s+)?STD(?:ANDARD)?\b', desc) and \
       re.search(r'HLDG|HOLDING|GUARD\s+LGT|SIGN|MARKING|\bLGT\b', desc):
        return 'GND CHECK'
    # MED: PAPI/VASI 目视进近坡度指示器不可用（属进近灯光，无需写跑道号也应 MED）
    if re.search(r'\b(?:PAPI|APAPI|VASI)\b', desc) and re.search(
            r'U/S|UNSERVICEABLE|UNSVC|OUT OF SERVICE|NOT AVBL|NOT AVAILABLE|不工作|不可用|停用', desc):
        return 'MED'
    if re.search(r'\bLGT\b|\bLIGHTS?\b|LIGHTING|\b(?:PAPI|APAPI|VASI)\b|灯', desc) and \
       re.search(r'CLSD|CLOSED|U/S|UNSERVICEAB(?:LE|ILITY)|UNSVC|OUT OF SERVICE|NOT AVBL|NOT AVAILABLE|不工作|关闭|停用|不可用', desc) and \
       not re.search(r'OBST\s*LGT|障碍灯', desc):
        if re.search(r'\b(?:RWY|RUNWAY)|跑道', desc):
            return 'MED'
        if re.search(r'\b(?:TWY|TXL)\b|滑行道|CENT(?:ER|RE)\s*LINE|EDGE\s*(?:LINE\s+)?LIGHTS?|STOP\s*BAR|中线灯|边灯|停止排灯', desc):
            return 'GND CHECK'
    # MED: 清单式滑行道通告（多条目逐条关闭）
    if re.search(r'(?:^|\s)\d{1,2}[.)]\s*TWY', desc) and re.search(r'\bCLSD\b|\bCLOSED\b', desc):
        return 'MED'
    # 翼展/机型限制在滑行道关闭规则之后判定（关闭优先 MED）
    # MED: 滑行道关闭（整条或区段/部分关闭，只要“关闭”就 MED）
    if re.search(r'TWY\s+\w+.*\bCLSD\b', desc) and 'ONLY AVBL' not in desc:
        return 'MED'
    # MED: list-style taxiway/taxilane closures
    # (EN: "TWY CLSD DUE TO WIP DETAIL AS FLW: -TWY K BTN TWY D AND TWY J4 -TWY J3")
    if re.search(r'\b(?:TWY|TXL)\s+CLSD\b', desc):
        return 'MED'
    if re.search(r'(?:SECN|SECTION)\s+OF\s+(?:TXL|TWY)[\s\S]{0,100}?\bCLSD\b', desc):
        return 'MED'
    # MED: partial taxiway closure (EN: "THE PARTIAL CLOSURE OF TWY C AND TWY K")
    if re.search(r'(?:PARTIAL\s+)?CLOSURE OF TWY', desc):
        return 'MED'
    # MED: taxiway closure (CN) — 名称在前 "B滑行道关闭" / "Q11滑道关闭"
    if re.search(r'[A-Z0-9]{1,5}\s*滑行道\s*(?:关闭|不可用|CLSD|停止使用)', desc):
        return 'MED'
    if re.search(r'[A-Z0-9]{1,5}\s*滑(?:行道|道)?\s*(?:关闭|不可用|CLSD|停止使用)', desc):
        return 'MED'
    # MED: taxiway segment closure (CN) — "关闭X滑与Y滑之间的Z滑行道/Z滑"
    if re.search(r'关闭.{1,15}滑与.{1,15}滑之间的\s*\S{1,6}滑', desc):
        return 'MED'
    # MED: taxiway closure (CN) — "关闭S1滑行道"
    if re.search(r'关闭\s*\S{1,6}滑行道', desc):
        return 'MED'
    # MED: taxiway segment closure (CN) — "关闭Q滑以东的J43滑" / "关闭T13滑以北的V1 滑"
    if re.search(r'关闭\s*[A-Z0-9]{1,5}\s*滑(?:行道|道)?\s*(?:以东|以西|以南|以北)\s*的?\s*[A-Z0-9]{1,5}\s*滑', desc):
        return 'MED'
    if '关闭' in desc and re.search(r'\S{1,6}滑\b', desc):
        return 'MED'
    # MED: AIP RESTRICTION 情报区/飞行计划要求（影响放行计划）
    if re.search(r'AIP\s+RESTRICTION', desc) and re.search(r'FLT\s+PLANNING|FLIGHT\s+PLAN|\bFPL\b', desc):
        return 'MED'
    # MED: intersections closed (EN) — "INT C3, P3 CLSD"
    if re.search(r'\bINT\s+[\w,\s]+CLSD', desc):
        return 'MED'
    # GND CHECK: 翼展/机型限制（非关闭类，不论阈值大小，含仅超大型机受限）
    if re.search(r'WING\s*SPAN', desc) and re.search(r'\d{1,2}\s*M', desc) and \
       re.search(r'MAX(?:IMUM)?|UP TO|NOT MORE THAN|LESS THAN|ONLY|LIMITATION|不得|限制', desc):
        return 'GND CHECK'

    # GND CHECK: 地面标志磨损/擦除（滑行道中线、边线、方向牌、罗盘坪）
    if re.search(r'MARKING|\bMARK\b|SIGN|标志', desc) and \
       re.search(r'ERASED|FADED|OBSCURED|WORN|MISSING|磨损|模糊|不清晰|脱落|缺失', desc):
        return 'GND CHECK'

    # ── 国内常见英文通告 ──
    if re.search(r'HUD\s+SPECIAL\s+CAT[\s\S]{0,50}\bU/S\b|\bRWSL\b[\s\S]{0,30}U/S', desc):
        return 'MED'
    if re.search(r'RWY\s*[\dLRC/]+\s+(?:MM|OM|IM)\s+U/S', desc):
        return 'MED'
    if re.search(r'INSTRUMENT\s+APPROACH\s+PROCEDURE\s+(?:NOT\s+AUTHORIZED|CHANGED)', desc):
        return 'MED'
    if re.search(r'RESTRICTION\s+AREA[\s\S]{0,80}?ACTIVE', desc):
        return 'MED'
    if re.search(r'SNOWTAM', desc):
        return 'GND CHECK'
    if re.search(r'ADD\s+NEW\s+GROUND\s+MA[RK]+INGS?|NEWLY-?CONSTRUCTED\s+TWYS?[\s\S]{0,80}?NOT\s+PUT\s+INTO\s+USE|ADD\s+NEW\s+LGTS\s+ON\s+RAPID\s+EXIT', desc):
        return 'GND CHECK'
    if re.search(r'FORBIDDEN\s+ENTER/EXIT\s+PARKING\s+STAND|PRKG\s+STAND[\s\S]{0,80}?WITHDRAWN|ENTER\s+OR\s+EXIT\s+FOR\s+PARKING\s+STAND|EXIT\s+FOR\s+PRKG\s+STAND', desc):
        return 'GND CHECK'
    if re.search(r'APRON\s+AND\s+TWY\s+SURFACE\s+WET\s+AND\s+SLIPPERY', desc):
        return 'GND CHECK'

    # ── 欧洲/亚洲机场补充 ──
    if re.search(r'ILS\s+RWY\s*[\dLRC]+\s+DOWNGRADED', desc):
        return 'MED'
    if re.search(r'(?:ILS|LOC)[\s\S]{0,60}?PROCEDURE\s+WITHDRAWN|'
                 r'ILS\s+OR\s+LOC[\s\S]{0,40}?WITHDRAWN', desc):
        return 'MED'
    if re.search(r'(?:RWY|RUNWAY)\s*[\dLRC/]+\s+NOT\s+AVBL\s+FOR\s+OPS', desc):
        return 'MED'
    if re.search(r'(?:TWY|TXL)[\s\S]{0,60}?NOT\s+AVBL\s+FOR\s+OPS|'
                 r'PORTION\s+OF\s+TWY[\s\S]{0,80}?NOT\s+AVBL|LINK\s+NOT\s+AVBL', desc):
        return 'MED'
    if re.search(r'SPOT\s+[\d,\s]+\s+(?:CLSD|RELOCATED)|COMPASS\s+AREA\s+CLSD|'
                 r'APN-FLOOD-LGT[\s\S]{0,40}?U/S|GROOVING[\s\S]{0,40}?ERASED|'
                 r'TWY[\s\S]{0,80}?DOWNGRADED|TURN\s+FROM\s+TWY[\s\S]{0,160}?PROHIBITED', desc):
        return 'GND CHECK'

    # MED: performance/procedure affecting obstacles with SPECIFIC impact
    perf_patterns = [
        r'TAKE-OFF FLIGHT PATH\s+(?:AREA\s+)?AFFECTED[:\s]*([A-Z0-9]+)',
        r'PROCEDURE\s+AFFECTED[:\s]*([A-Z0-9]+)',
        r'MINIMA\s+CHANGED',
        r'CLIMB\s+GRADIENT',
        r'PENETRATE.*(?:TAKE-OFF|APPROACH|DEPARTURE)\s+PATH',
    ]
    for pat in perf_patterns:
        m = re.search(pat, desc)
        if m:
            if m.lastindex and m.group(1):
                return 'MED'
            elif 'MINIMA CHANGED' in desc or 'CLIMB GRADIENT' in desc:
                return 'MED'

    # GND CHECK: partial taxiway restrictions (EN+CN)
    if any(kw in desc for kw in ['TURN LEFT TO', 'TURN RIGHT TO', 'FORBIDDEN TO TURN',
                                   'FORBIDDEN TO ENTER', 'TURN RESTRICTION',
                                   'FORBIDDEN TO TURN LEFT', 'FORBIDDEN TO TURN RIGHT']):
        return 'GND CHECK'
    if '不得左转' in desc or '不得右转' in desc or '仅限翼展' in desc:
        return 'GND CHECK'
    if re.search(r'右转至\s*\S{1,4}滑\s*仅限', desc):
        return 'GND CHECK'

    # LOW: parking stands (EN+CN)
    if ('PARKING STAND' in desc or 'PRKG STAND' in desc or 'ACFT STAND' in desc) and 'CLSD' in desc:
        return 'LOW'
    if re.search(r'机位关闭', desc):
        return 'LOW'

    # LOW: generic obstacles (EN+CN)
    if any(kw in desc for kw in ['OBST', 'CRANE', 'OBSTACLE', 'WIND TURBINE']):
        return 'LOW'
    if '障碍物' in desc or '塔吊' in desc:
        return 'LOW'

    # LOW: generic stand/equipment
    if any(kw in desc for kw in ['PARKING STAND', 'VISUAL DOCKING', 'DEICING', 'PUSHBACK',
                                   '目视停靠', '引导车', 'RAIM']):
        return 'LOW'

    return 'LOW'

def classify_notam_list(notams, fw_start=None, fw_end=None):
    """Classify a list of NOTAMs into categories. Returns structured dict.
    Time-irrelevant NOTAMs (outside the flight window) go to 'folded'."""
    res = {'active': [], 'med': [], 'gnd_check': [], 'low': [], 'folded': []}
    cat_map = {'MED': 'med', 'GND CHECK': 'gnd_check', 'LOW': 'low'}
    for n in notams:
        nn = dict(n)  # 复制一份, 避免把随航班变化的 timeIrrelevant 标志写回 NOTAM 缓存
        cat = classify_notam(nn, None, None)   # 真实等级 (忽略时间窗口)
        nn['cat'] = cat
        time_irr = bool(fw_start is not None and fw_end is not None
                        and not notam_overlaps_flight(nn, fw_start, fw_end))
        nn['timeIrrelevant'] = time_irr
        res['active'].append(nn)
        if time_irr:
            res['folded'].append(nn)           # 不在生效时间范围 → 折叠区
        else:
            res[cat_map[cat]].append(nn)
    return res

# ── 区域(FIR)通告分级：只保留对航段真正有影响的项 ──
# HIGH 只给「可能落不了地 / 起降程序被迫大改」的情形：
#   禁止类区域（禁区/限制区/ADIZ）| 垂直范围覆盖运行高度 | 覆盖起降场或进离场走廊
# MED 给「需要关注、可能要报备或绕飞」的情形：临时报告区/安保要求、无人机活动、
#   仅航路中段的禁止区、空域受限需改航
# LOW：区域导航台失效、一般航段关闭等（机场级仍按原逻辑判 MED）
FIR_ALERT_RE = re.compile(r'PROHIBITED AREA|RESTRICTED AREA|NO-FLY|FORBIDDEN TO FLY|'
                          r'AIR DEFENCE IDENTIFICATION|ADIZ|限制区|禁飞|防空识别', re.I)
FIR_REPORT_RE = re.compile(r'REPORTING ZONE|SECURITY|SHALL REPORT|报告区|安保', re.I)
FIR_UAV_RE = re.compile(r'\bUAV\b|\bUAS\b|UA ACT|UA OPS|DRONE|UNMANNED|REMOTELY\s+PILOTED|\bRPAS\b|MULTI-?ROTOR|BALLOON|无人机|气球', re.I)
FIR_FIREWORK_RE = re.compile(r'FIREWORK|MODEL\s+ROCKET|LASERS?\b|SEARCHLIGHT|烟花|激光|探照灯', re.I)
FIR_REROUTE_RE = re.compile(r'AIRSPACE RESTRICTION|REROUTE|REROUTED|改航', re.I)

def aip_fir_route_relevance(desc, dep='', arr=''):
    """AIP 航路/FPL 限制是否可能适用于本次起降对。
    只在原文明确限定其他出港地、目的地或流量方向时降级；无法确定时保守保留 MED。"""
    d = (desc or '').upper()
    dep, arr = (dep or '').upper(), (arr or '').upper()
    if re.search(r'\bB470\b', d) and 'SINGAPORE FIR TO JAKARTA FIR' in d:
        # B470 条款服务新加坡→雅加达及以远；吉隆坡落地不属于该流量。
        indonesia = {'WICC', 'WIHH', 'WIII', 'WAHH', 'WAHS', 'WIKK', 'WICA', 'WAHI'}
        if arr not in indonesia:
            return False
    if re.search(r'\bR467\b', d) and 'FROM SINGAPORE/JOHOR BAHRU' in d:
        if dep not in {'WSSS', 'WSSL', 'WSAT', 'WSAG', 'WMKJ'}:
            return False
    if re.search(r'\bP628\b', d) and 'WESTBOUND' in d and 'ATFM' in d:
        # 经吉隆坡 FIR 过境赴南亚/中东/欧洲，不是吉隆坡/梳邦落地。
        if arr in {'WMKK', 'WMSA'}:
            return False
    if re.search(r'\bM635\b|\bM774\b', d) and 'OVERFLYING SINGAPORE' in d:
        # 从北方飞吉隆坡/梳邦不会先飞越其南方的新加坡；无法取得坐标时保守保留。
        if arr in {'WMKK', 'WMSA'}:
            ca, cb = resolve_coords(dep), resolve_coords(arr)
            if ca and cb and ca[0] > cb[0]:
                return False
    if re.search(r'\bG334\b', d) and 'KOTA KINABALU' in d:
        peninsula_kk = ((dep.startswith('WM') and arr.startswith('WB'))
                        or (dep.startswith('WB') and arr.startswith('WM')))
        # 其余条款仅约束 G334 上“非 WMKK 起降”的非 PBN/RVSM 飞机。
        if not peninsula_kk and (dep == 'WMKK' or arr == 'WMKK'):
            return False
    return True

def fir_notam_level(n, dep='', arr=''):
    """按“对本航段的实际影响”定级；几何信息由 collect_fir_notams 预先算好。"""
    desc = (n.get('desc') or '')
    q = (n.get('q_code') or '').upper()[:5]
    term = n.get('term_nm')          # 到最近起降场的距离(NM)
    covers = n.get('covers') or []
    lo, hi = n.get('q_lower'), n.get('q_upper')
    if lo is None and re.search(r'(SFC|GND)\s*-\s*UNL', desc, re.I):
        lo, hi = 0, 999
    # 垂直范围是否与运行高度(0–15000ft)重叠
    op_alt = (lo is None) or (lo <= 150 and (hi is None or hi >= 5))
    terminal = bool(covers) or (term is not None and term <= DRONE_MED_NM)

    if FIR_ALERT_RE.search(desc) or q in {'QRPCA', 'QRTCA', 'QRACA'}:
        return 'HIGH' if (op_alt and terminal) else 'MED'
    if FIR_REPORT_RE.search(desc) or q == 'QRDCA':
        return 'MED'
    if FIR_UAV_RE.search(desc) or q in {'QWULW', 'QWALW', 'QWMLW'}:
        # 无人机/气球活动区：在起降场周边（≤DRONE_MED_NM）或覆盖起降场即 MED；
        # 高度未报也按 MED，因为起降场附近的无人机对进近有实际威胁
        return 'MED' if terminal else 'LOW'
    if FIR_FIREWORK_RE.search(desc) or q == 'QWOLW':
        # 烟花/激光/探照灯：同样只在起降场周边且高度涉及运行高度时 MED
        return 'MED' if (terminal and op_alt) else 'LOW'
    if q == 'QARCH' or FIR_REROUTE_RE.search(desc):
        return 'MED'
    # ATS 航段按高度关闭：影响航路可用性，需改航
    if re.search(r'(?:FLW\s+)?SEGMENT[\s\S]{0,30}OF\s+ATS\s+RTE[\s\S]{0,20}CLSD', desc):
        return 'MED'
    # 实弹射击/爆破/军事演习：起降场周边 30NM 内 MED
    if re.search(r'LIVE\s+FIRING|BLASTING|MIL(?:ITARY)?\s+EXER', desc):
        return 'MED' if terminal else 'LOW'
    # AIP 航路/FPL 限制：先按出港地、目的地和流量方向判断适用性。
    if re.search(r'AIP\s+RESTRICTION', desc) and re.search(r'FLT\s+PLANNING|FLIGHT\s+PLAN|\bFPL\b', desc):
        return 'MED' if aip_fir_route_relevance(desc, dep, arr) else 'LOW'
    return 'LOW'

def classify_fir_notams(notams, fw_start=None, fw_end=None, dep='', arr=''):
    """区域通告专用分类：不沿用机场级分级（导航台失效等在本场才重要）。"""
    res = {'active': [], 'high': [], 'med': [], 'gnd_check': [], 'check_time': [],
           'low': [], 'folded': []}
    for n in notams:
        nn = dict(n)
        time_irr = bool(fw_start is not None and fw_end is not None
                        and not notam_overlaps_flight(nn, fw_start, fw_end))
        nn['timeIrrelevant'] = time_irr
        lvl = fir_notam_level(nn, dep, arr)
        nn['cat'] = lvl
        res['active'].append(nn)
        if time_irr:
            res['folded'].append(nn)
        else:
            res[{'HIGH': 'high', 'MED': 'med', 'LOW': 'low'}[lvl]].append(nn)
    return res

def check_notam_future(effective_str, notam_id=None):
    """Check if NOTAM effective date is in the future (not yet active). Series-aware."""
    if not effective_str:
        return False
    off = notam_series_offset(notam_id)
    for fmt in ['%Y-%m-%d %H:%M UTC', '%Y-%m-%d %H:%M']:
        try:
            eff_dt = datetime.strptime(effective_str.strip(), fmt).replace(tzinfo=timezone.utc) + off
            return datetime.now(timezone.utc) < eff_dt
        except:
            continue
    return False

def truncate_text(s, n=150):
    """Collapse whitespace and truncate to n chars (for unrecognized fragments)."""
    t = re.sub(r'\s+', ' ', s).strip()
    return t[:n] + '…' if len(t) > n else t

def parse_jep_notams(text):
    """Parse JEP Pro export format (Chinese/English):
    (**)ZGGG C4537/26 202607171518 - 202610162359 (大约)
    因运行需要,关闭Q滑与Q15滑之间的Q11滑行道.
    Returns ({icao: [notam_dict, ...]}, [unrecognized_fragments])
    """
    result = {}
    unrecognized = []
    header_re = re.compile(
        r'^[（(]?[*＊]{0,2}[）)]?\s*((?:[A-Z]{4}\s+)+)([A-Z]\d{3,4}/\d{2})\s+'
        r'(\d{12})\s*-\s*(\d{12}|[（(]?永久(?:有效)?[）)]?|等待下一步通知)'
    )
    divider_re = re.compile(r'^(?:-{5,}|\*{4}).*')
    # 公司 PIB 的页眉/页脚行，不属于通告正文
    meta_re = re.compile(r'^(?:飞行前航行通告|航线[:：]|顺序[:：]|情报区[:：]|备降场[:：]|'
                         r'其它机场[:：]|说明[:：]|PIB备注[:：]|备注[:：]|根据|具体事件|'
                         r'CREW\s+CAN\s+USE|SOCX?$)')
    current = None
    skip_note = False

    def flush():
        nonlocal current
        if current:
            codes, nid, start_s, end_s, desc_lines = current
            # 公司 PIB 会追加性能/评估脚注，不能混进通告正文
            desc_lines = [ln for ln in desc_lines if not re.match(
                r'^\s*(?:性能终端|TAKEOFF\s+AND\s+LANDING\s+PERFORMANCE|'
                r'NO\s+INFLUENCE\s+ON\s+TAKEOFF|NO\s+EFFECT\s+FOR\s+EOSID|'
                r'以上障碍物|超过\s*RWY|经评估不影响)', ln, re.I)]
            desc = re.sub(r'\s+', ' ', ' '.join(desc_lines)).strip()
            desc = re.sub(r'^[（(]大约[）)]\s*', '', desc)
            # 公司 PIB 正文首部有时重复带编号（X0012/25 → "AX0012/25 AIP RESTRICTION ..."）
            desc = re.sub(r'^(?:[A-Z]{1,2})?' + re.escape(nid) + r'\s+', '', desc)
            if '永久' in end_s or '等待下一步通知' in end_s or (end_s and end_s[:4] == '2999'):
                expires = 'PERMANENT'
            elif end_s:
                expires = f'{end_s[:4]}-{end_s[4:6]}-{end_s[6:8]} {end_s[8:10]}:{end_s[10:12]} UTC'
            else:
                expires = ''
            eff = ''
            if start_s and start_s[:4] not in ('0000',):
                eff = f'{start_s[:4]}-{start_s[4:6]}-{start_s[6:8]} {start_s[8:10]}:{start_s[10:12]} UTC'
            # 一条通告可对应多个机场/情报区（公司 PIB 常见 "WIIF WMFC X1501/26"）
            sched, sched_utc, sched_cn = _derive_schedule(desc)
            is_fc = bool(re.search(r'飞行校验|校验计划|FLIGHT\s+(?:CHECK|CALIBRATION)', desc, re.I))
            for icao in codes:
                result.setdefault(icao, []).append({
                    'id': nid, 'q_code': '', 'priority': '5',
                    'effective': eff, 'expires': expires, 'desc': desc,
                    'schedule': sched, 'schedule_utc': sched_utc,
                    'schedule_cn': sched_cn, 'flight_check': is_fc,
                    'expired': check_notam_expired(expires, nid),
                    'not_yet_effective': check_notam_future(eff, nid),
                    'manual': True, 'jep': True,
                })
        current = None

    for line in text.split('\n'):
        s = line.strip()
        m = header_re.match(s)
        if m:
            flush()
            current = (m.group(1).split(), m.group(2), m.group(3), m.group(4), [])
            skip_note = False
        elif divider_re.match(s) or meta_re.match(s):
            flush()
            skip_note = True
            continue
        elif current is not None:
            current[4].append(line)
        elif skip_note:
            continue
        elif len(re.sub(r'\s', '', s)) > 4:
            unrecognized.append(truncate_text(s, 150))
    flush()
    return result, unrecognized

def _parse_icao_notams(text):
    """Parse ICAO standard format NOTAMs (A)/B)/C)/E) fields).
    Returns ({icao: [notam_dict, ...]}, [unrecognized_fragments])"""
    result = {}
    unrecognized = []
    if not text or not text.strip():
        return result, unrecognized
    blocks = re.split(r'(?=[A-Z]\d{4}/\d{2}\b)', text)
    for block in blocks:
        b = block.strip()
        if not b:
            continue
        m_id = re.match(r'([A-Z]\d{4}/\d{2})', b)
        if not m_id:
            # 无NOTAM编号的片段 → 未识别
            if len(re.sub(r'\s', '', b)) > 4:
                unrecognized.append(truncate_text(b, 200))
            continue
        notam_id = m_id.group(1)

        # 紧凑格式: "A3749/26 WMKK 202610300100-202610300400 描述..."
        m_compact = re.match(
            r'([A-Z]\d{4}/\d{2})\s+([A-Z]{4})\s+(\d{10,12})\s*-\s*(\d{10,12})\b([\s\S]*)', b)
        if m_compact:
            def _fmt_dt(sv):
                if len(sv) == 10:
                    return f'20{sv[:2]}-{sv[2:4]}-{sv[4:6]} {sv[6:8]}:{sv[8:10]} UTC'
                return f'{sv[:4]}-{sv[4:6]}-{sv[6:8]} {sv[8:10]}:{sv[10:12]} UTC'
            c_icao = m_compact.group(2)
            c_eff = _fmt_dt(m_compact.group(3))
            c_exp = _fmt_dt(m_compact.group(4))
            c_desc = re.sub(r'\s+', ' ', m_compact.group(5)).strip()
            c_sched, c_utc, c_cn = _derive_schedule(c_desc)
            result.setdefault(c_icao, []).append({
                'id': notam_id, 'q_code': '', 'priority': '5',
                'effective': c_eff, 'expires': c_exp, 'desc': c_desc,
                'schedule': c_sched, 'schedule_utc': c_utc, 'schedule_cn': c_cn,
                'expired': check_notam_expired(c_exp, notam_id),
                'manual': True,
            })
            continue

        m_a = re.search(r'A\)\s*:?\s*([A-Z]{4})\b', b)
        if not m_a:
            unrecognized.append(f'[{notam_id}] 缺少A)机场代码 → ' + truncate_text(b, 150))
            continue
        icao = m_a.group(1)
        # 生效时间: B) 字段 (YYMMDDHHMM)
        effective = ''
        m_b = re.search(r'B\)\s*:?\s*(\d{10})', b)
        if m_b:
            s = m_b.group(1)
            effective = f'20{s[:2]}-{s[2:4]}-{s[4:6]} {s[6:8]}:{s[8:10]} UTC'
        expires = ''
        m_c = re.search(r'C\)\s*:?\s*(\d{10})', b)
        if not m_c:
            m_c = re.search(r'TO\W{0,3}(\d{10})\b', b)
        if m_c:
            s = m_c.group(1)
            expires = f'20{s[:2]}-{s[2:4]}-{s[4:6]} {s[6:8]}:{s[8:10]} UTC'
        else:
            m_to_date = re.search(r'(?:C\)|TO)\W{0,3}(\d{4}-\d{2}-\d{2})', b)
            if m_to_date:
                expires = m_to_date.group(1) + ' 23:59 UTC'
            else:
                m_perm = re.search(r'C\)\s*:?\s*(PERM|UFN)', b, re.IGNORECASE)
                if m_perm:
                    expires = 'PERMANENT'
        m_e = re.search(r'E\)\s*([\s\S]+?)(?=\s+[FGR]\)|$)', b)
        if m_e:
            desc = re.sub(r'\s+', ' ', m_e.group(1)).strip()
        else:
            desc = re.sub(r'\s+', ' ', b).strip()
        m_q = re.search(r'Q\)\s*:?\s*[A-Z]{4}/([A-Z]{5})', b)
        i_sched, i_utc, i_cn = _derive_schedule(b)
        result.setdefault(icao, []).append({
            'id': notam_id,
            'q_code': m_q.group(1) if m_q else '',
            'priority': '5',
            'effective': effective,
            'expires': expires,
            'desc': desc,
            'schedule': i_sched, 'schedule_utc': i_utc, 'schedule_cn': i_cn,
            'expired': check_notam_expired(expires, notam_id),
            'manual': True,
        })
    return result, unrecognized

def parse_manual_notams(text):
    """Parse pasted NOTAMs with per-paragraph format routing.
    Each blank-line-separated paragraph is independently detected as
    JEP Pro export or ICAO standard; mixed pastes are supported.
    Returns ({icao: [notam]}, [unrecognized], fmt) where fmt is 'icao' | 'jep' | 'mixed' | 'none'."""
    if not text or not text.strip():
        return {}, [], 'none'
    # 网页复制常见全角括号/星号与括号内空格（（**）、(** )）→ 统一成 (**)
    text = text.replace('（', '(').replace('）', ')').replace('＊', '*')
    text = re.sub(r'[(\[]\s*\*{1,2}\s*[)\]]', '(**)', text)
    result = {}
    unrecognized = []
    jep_paras, icao_paras = [], []
    jep_head = re.compile(r'^[（(]?[*＊]{0,2}[）)]?\s*[A-Z]{4}\s+[A-Z]\d{3,4}/\d{2}\s+\d{12}\s*-\s*')
    for para in re.split(r'\n\s*\n', text):
        p = para.strip()
        if not p:
            continue
        if any(jep_head.match(ln.strip()) for ln in p.split('\n') if ln.strip()):
            jep_paras.append(p)
        else:
            icao_paras.append(p)
    if jep_paras:
        r1, u1 = parse_jep_notams('\n\n'.join(jep_paras))
        for icao, lst in r1.items():
            result.setdefault(icao, []).extend(lst)
        unrecognized.extend(u1)
    if icao_paras:
        r2, u2 = _parse_icao_notams('\n\n'.join(icao_paras))
        for icao, lst in r2.items():
            result.setdefault(icao, []).extend(lst)
        unrecognized.extend(u2)
    # 完全无法解析的非空文本 → 整体列入未识别
    if not result and not unrecognized and text.strip():
        unrecognized = [truncate_text(text, 300)]
    fmt = 'jep' if jep_paras and not icao_paras else ('mixed' if jep_paras and icao_paras else 'icao')
    return result, unrecognized, fmt

def merge_notam_data(base_nd, manual_list):
    """Merge manual NOTAMs into a NOTAM data dict (same ID overrides)."""
    combined = list(base_nd.get('active', []))
    manual_ids = {n['id'] for n in manual_list}
    combined = [n for n in combined if n['id'] not in manual_ids]
    combined.extend(manual_list)
    return classify_notam_list(combined)

def extract_taf_for(text, icao):
    """从公司气象格式（多条 METAR/TAF/SIGMET 混排）中提取指定机场的 TAF 报文。"""
    if not text or not icao:
        return ''
    pat = re.compile(
        r'(?:^|\n)\s*(?:\[\s*FT\s*\]\s*)?(TAF\s+(?:AMD\s+|COR\s+)?'
        + re.escape(str(icao).upper()) + r'\b[\s\S]*?=)', re.I)
    m = pat.search(text)
    return re.sub(r'\s+', ' ', m.group(1)).strip() if m else ''

def build_manual_taf(raw_text, target_utc_h, target_utc_m, date_str):
    """Build TAF result dict from manually pasted raw TAF text."""
    raw = raw_text.strip()
    issue = parse_taf_issue(raw)
    valid = parse_taf_valid(raw)
    if not issue or not valid:
        return {'error': 'NO_TAF', 'message': 'TAF格式错误，请粘贴完整TAF(含TAF头)'}
    covers = taf_valid_covers(valid, target_utc_h, target_utc_m, date_str)
    result = {'source': '手动粘贴', 'issue': issue, 'valid': valid, 'covers': covers, 'raw': raw}
    _attach_taf_temps(result, raw, date_str)
    if covers:
        groups = parse_taf_groups(raw)
        result['base'] = groups['BASE']
        result['target_groups'] = []
        result['impact_groups'] = []
        for g_type, g_list in [('TEMPO', groups['TEMPO']), ('BECMG', groups['BECMG']),
                                 ('FM', groups['FM']), ('PROB', groups['PROB'])]:
            for g in g_list:
                exact = taf_target_in_group(valid, g, target_utc_h, target_utc_m, date_str)
                near = taf_target_in_group(valid, g, target_utc_h, target_utc_m, date_str,
                                           WX_WIN_BEFORE, WX_WIN_AFTER)
                if exact:
                    result['target_groups'].append(g)
                elif near:
                    result['impact_groups'].append(g)
        result['risk'] = 'LOW'
        for g in result['target_groups']:
            g_upper = g.upper()
            if any(kw in g_upper for kw in ['TSRA', '+TSRA', 'TS', '+TS', 'CB']):
                result['risk'] = 'HIGH'
            elif any(kw in g_upper for kw in ['SHRA', '+SHRA', 'RA', 'FG', 'BR']):
                if result['risk'] != 'HIGH':
                    result['risk'] = 'MED'
        _apply_taf_wind(result)
    return result

def _build_opener():
    """Build a urllib opener honoring proxy environment variables."""
    ctx = ssl.create_default_context()
    proxy_url = None
    for var in ['https_proxy', 'HTTPS_PROXY', 'http_proxy', 'HTTP_PROXY', 'all_proxy', 'ALL_PROXY']:
        val = os.environ.get(var)
        if val:
            proxy_url = val
            break
    if proxy_url:
        return urllib.request.build_opener(
            urllib.request.ProxyHandler({'http': proxy_url, 'https': proxy_url}),
            urllib.request.HTTPSHandler(context=ctx))
    return urllib.request.build_opener(urllib.request.HTTPSHandler(context=ctx))

def _notam_time_to_expires(s):
    """Convert NOTAM 10-digit UTC time YYMMDDHHMM → 'Mon DD, YYYY HH:MM UTC'."""
    if not s or len(s) < 10 or not s.isdigit():
        return ''
    try:
        dt = datetime(2000 + int(s[0:2]), int(s[2:4]), int(s[4:6]),
                      int(s[6:8]), int(s[8:10]), tzinfo=timezone.utc)
        return dt.strftime('%b %d, %Y %H:%M UTC')
    except Exception:
        return ''

def nearest_airport_name(lat, lon, max_nm=60):
    """最近机场中文名（用于给区域通告定位，如“深圳宝安”）。"""
    if lat is None or lon is None:
        return ''
    best, best_d = '', max_nm
    for icao, (alat, alon, name) in AIRPORTS.items():
        d = dist_to_route_nm((lat, lon), (alat, alon), (alat, alon))
        if d < best_d:
            best, best_d = name, d
    return best

def fetch_notams_faa(icao):
    """Fetch NOTAMs from the FAA NOTAM Search API (covers intl airports).
    Returns a list of normalized NOTAM dicts, or None if the source failed."""
    import urllib.parse
    url = 'https://notams.aim.faa.gov/notamSearch/search'
    body = urllib.parse.urlencode({
        'searchType': '0',
        'designatorsForLocation': icao,
        'notamsOnly': 'false',
        'radius': '10',
        'pageSize': '200',
        'pageNum': '1',
    }).encode()
    req = urllib.request.Request(url, data=body, method='POST', headers={
        'User-Agent': ('Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) '
                       'AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.0 Safari/605.1.15'),
        'Accept': 'application/json, text/plain, */*',
        'Content-Type': 'application/x-www-form-urlencoded; charset=UTF-8',
        'Referer': 'https://notams.aim.faa.gov/notamSearch/',
        'Origin': 'https://notams.aim.faa.gov',
    })
    try:
        with _build_opener().open(req, timeout=25) as resp:
            data = json.loads(resp.read().decode('utf-8', errors='replace'))
    except Exception:
        return None
    items = data.get('notamList') if isinstance(data, dict) else None
    if not isinstance(items, list):
        return None

    out = []
    for it in items:
        raw = it.get('icaoMessage') or it.get('traditionalMessage') or it.get('text') or ''
        nid = it.get('notamNumber') or ''
        q_code = (it.get('qCode') or '').strip().upper()
        eff, exp, desc = '', '', ''
        sched = ''
        if raw:
            mq = re.search(r'Q\)\s*[A-Z]{4}/([A-Z]{5})', raw)
            if mq and not q_code:
                q_code = mq.group(1)
            mb = re.search(r'B\)\s*(\d{10})', raw)
            if mb:
                eff = _notam_time_to_expires(mb.group(1))
            mc = re.search(r'C\)\s*(\d{10})', raw)
            if mc:
                exp = _notam_time_to_expires(mc.group(1))
            elif re.search(r'C\)\s*(PERM|UFN)', raw, re.IGNORECASE):
                exp = 'PERMANENT'
            # D) 生效时段（每周/每日固定窗口），FAA 的 E) 正文里没有，必须单独取
            md = re.search(r'D\)\s*([\s\S]+?)(?=\s+[EFGR]\)|$)', raw)
            if md:
                sched = re.sub(r'\s+', ' ', md.group(1)).strip()
            me = re.search(r'E\)\s*([\s\S]+?)(?=\s+[FGR]\)|$)', raw)
            if me:
                desc = re.sub(r'\s+', ' ', me.group(1)).strip()
        if not desc:
            desc = re.sub(r'\s+', ' ', raw).strip()
        if not desc:
            continue
        desc = html.unescape(desc)
        # FAA 原文可能带 <B>/<BR> 等 HTML 标签，先清掉再解析/摘要
        desc = re.sub(r'</?[A-Za-z][^>]*>', ' ', desc)
        # 清洗 FAA 返回的表格残片：CLSDTWY → CLSD TWY；去掉 RSTRCTN>0? TO| 噪声
        desc = re.sub(r'\bCLSD(?=(?:TWY|RWY|TXL|APRON|LINK|STAND))', 'CLSD ', desc)
        desc = re.sub(r'\s*RSTRCTN>0\?\s*TO\|?', '', desc)
        desc = re.sub(r'\s+', ' ', desc).strip()
        if not nid:
            mid = re.search(r'([A-Z]\d{3,4}/\d{2})', raw)
            nid = mid.group(1) if mid else ''
        # A) 归属地（机场或 FIR）、Q) 前缀（FIR 代码）、Q) 坐标 → 供区域通告推导/航路筛选使用
        ma = re.search(r'\bA\)\s*([A-Z]{4})', raw)
        mf = re.search(r'Q\)\s*([A-Z]{4})/', raw)
        lat = lon = None
        q_lower = q_upper = None
        qline = re.search(r'Q\)[^\n]*', raw)
        if qline:
            qtxt = qline.group(0)
            mc = re.search(r'(\d{2})(\d{2})([NS])(\d{3})(\d{2})([EW])', qtxt)
            if mc:
                lat = int(mc.group(1)) + int(mc.group(2)) / 60.0
                if mc.group(3) == 'S':
                    lat = -lat
                lon = int(mc.group(4)) + int(mc.group(5)) / 60.0
                if mc.group(6) == 'W':
                    lon = -lon
            # Q) 第 6/7 段为垂直范围（百英尺）：000/999
            fld = qtxt.split('/')
            if len(fld) >= 7 and fld[5].strip().isdigit() and fld[6].strip()[:3].isdigit():
                q_lower, q_upper = int(fld[5]), int(fld[6][:3])
        out.append({
            'id': nid, 'q_code': q_code, 'priority': '5',
            'effective': eff, 'expires': exp, 'desc': desc,
            'schedule': sched, 'schedule_cn': schedule_cn(sched) if sched else '',
            'expired': check_notam_expired(exp, nid) if exp else False,
            'loc': ma.group(1) if ma else '',
            'fir': mf.group(1) if mf else '',
            'lat': lat, 'lon': lon,
            'near': nearest_airport_name(lat, lon),
            'q_lower': q_lower, 'q_upper': q_upper,
        })
    return out

_notam_file_lock = threading.Lock()

def _notam_cache_path():
    return os.path.join(os.path.dirname(__file__), 'notam_cache.json')

# PWA 静态资源白名单: 请求路径 -> (文件名, MIME)
_STATIC_ASSETS = {
    '/manifest.webmanifest': ('manifest.webmanifest', 'application/manifest+json'),
    '/sw.js': ('sw.js', 'application/javascript'),
    '/icon-192.png': ('icon-192.png', 'image/png'),
    '/icon-512.png': ('icon-512.png', 'image/png'),
    '/icon-512-maskable.png': ('icon-512-maskable.png', 'image/png'),
    '/apple-touch-icon.png': ('apple-touch-icon.png', 'image/png'),
}

def load_notam_fallback(icao):
    """Load NOTAMs from local cache file (fallback when online sources fail)."""
    cache_path = _notam_cache_path()
    if not os.path.exists(cache_path):
        return None
    try:
        with open(cache_path, 'r') as f:
            data = json.load(f)
        if icao not in data:
            return None
        notams = data[icao].get('notams', [])
        # Use the same expiry check as main code
        active = []
        for n in notams:
            n['effective'] = n.get('effective') or n.get('eff_from', '')  # 兼容旧缓存键名
            n['expired'] = check_notam_expired(n.get('expires', ''), n.get('id'))
            if not n['expired']:
                active.append(n)
        return active
    except:
        return None

def save_notam_cache(icao, notams):
    """Persist freshly fetched online NOTAMs into notam_cache.json.
    Merges into the existing snapshot so the offline fallback stays warm."""
    if not notams:
        return
    with _notam_file_lock:
        try:
            cache_path = _notam_cache_path()
            data = {}
            if os.path.exists(cache_path):
                with open(cache_path, 'r') as f:
                    loaded = json.load(f)
                if isinstance(loaded, dict):
                    data = loaded
            data[icao] = {
                'fetched_at': datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC'),
                'notams': notams,
            }
            tmp = cache_path + '.tmp'
            with open(tmp, 'w') as f:
                json.dump(data, f, ensure_ascii=False, indent=2)
            os.replace(tmp, cache_path)
        except Exception:
            pass

def _embedded_notam_cache_js():
    """Build the JS object literal for app.html's embedded NOTAM_CACHE
    from the current notam_cache.json snapshot."""
    data = {}
    try:
        with open(_notam_cache_path(), 'r') as f:
            loaded = json.load(f)
        if isinstance(loaded, dict):
            data = loaded
    except Exception:
        data = {}
    slim = {}
    for icao, entry in data.items():
        entry = entry if isinstance(entry, dict) else {}
        rows = []
        for n in entry.get('notams', []):
            rows.append({
                'id': n.get('id', ''),
                'q_code': n.get('q_code', ''),
                'effective': n.get('effective') or n.get('eff_from', ''),
                'expires': n.get('expires', ''),
                'desc': n.get('desc', ''),
            })
        slim[icao] = {'fetched_at': entry.get('fetched_at', ''), 'notams': rows}
    return json.dumps(slim, ensure_ascii=False, separators=(',', ':'))

def render_app_html():
    """Return app.html with its embedded NOTAM_CACHE replaced by the latest
    notam_cache.json snapshot, so a downloaded standalone file carries fresh
    data (browsers opened via file:// cannot call the FAA API directly)."""
    app_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'app.html')
    with open(app_path, 'r', encoding='utf-8') as f:
        html = f.read()
    new_block = 'const NOTAM_CACHE = ' + _embedded_notam_cache_js() + ';'
    html2, n = re.subn(r'const NOTAM_CACHE\s*=\s*\{.*?\n\};',
                       lambda m: new_block, html, count=1, flags=re.DOTALL)
    return html2 if n else html

def get_notams(icao, force=False):
    """Fetch and classify NOTAMs (with 5-min cache). force=True bypasses cache."""
    now = datetime.now(timezone.utc)
    if not force and icao in _notam_cache:
        cached_time, cached_data = _notam_cache[icao]
        if (now - cached_time).total_seconds() < 300:
            return cached_data

    online_notams = fetch_notams_faa(icao)

    online_ok = False
    all_notams = []

    if online_notams:
        all_notams = online_notams
        online_ok = True

    # Fallback to local cache if online fetch failed
    if not online_ok:
        fallback = load_notam_fallback(icao)
        if fallback:
            all_notams = fallback

    active = [n for n in all_notams if not n.get('expired', False)]

    # Persist fresh FAA data so the offline fallback cache stays up to date
    if online_ok:
        save_notam_cache(icao, active)

    result = {'active': [], 'med': [], 'gnd_check': [], 'low': [], 'folded': []}
    for n in active:
        cat = classify_notam(n)
        result[{'MED': 'med', 'GND CHECK': 'gnd_check', 'LOW': 'low'}[cat]].append(n)
        result['active'].append(n)

    # Warnings
    if not online_ok:
        if active:
            result['source_warning'] = (
                '在线数据源(FAA)不可达，当前显示本地缓存数据。'
                '建议核对官方 AIS / 公司 PIB 获取最新通告。'
            )
        else:
            result['source_warning'] = '在线数据源(FAA)不可达且无本地缓存，请核对官方 AIS / 公司 PIB。'
    else:
        result['source_warning'] = (
            'NOTAM来源：FAA官方NOTAM检索(国际覆盖)，'
            '建议交叉核对官方 AIS / 公司 PIB 确认完整性。'
        )

    _notam_cache[icao] = (now, result)
    return result

_fir_cache = {}   # {fir: (timestamp, {fir, active})}

# 机场 → 所属情报区（粘贴 PIB 时只保留起降场所在的区域通告）
_FIR_BY_PREFIX = {
    'ZB': 'ZBPE', 'ZG': 'ZGZU', 'ZH': 'ZHWH', 'ZJ': 'ZJSA', 'ZK': 'ZKKP',
    'ZL': 'ZLHW', 'ZP': 'ZPKM', 'ZS': 'ZSHA', 'ZU': 'ZUUU', 'ZW': 'ZWUQ',
    'ZY': 'ZYSH', 'VH': 'VHHK', 'VM': 'VHHK', 'RC': 'RCTP', 'RJ': 'RJJJ',
    'RO': 'RJJJ', 'RK': 'RKRR', 'WS': 'WSJC', 'WM': 'WMFC', 'WI': 'WIIF',
    'WB': 'WBFC', 'VT': 'VTBB', 'VL': 'VLVT', 'VD': 'VDPF', 'VV': 'VVHN',
    'RP': 'RPLL', 'AY': 'AYPY', 'PG': 'PGUM', 'NZ': 'NZZO',
}
_FIR_OVERRIDE = {
    'VVTS': 'VVTS', 'VVCR': 'VVTS', 'VVPQ': 'VVTS', 'VVDN': 'VVDN',
}

def airport_fir(icao):
    """机场代码 → 所属情报区；未知返回空串。"""
    code = (icao or '').upper()
    if code in _FIR_OVERRIDE:
        return _FIR_OVERRIDE[code]
    fir = _FIR_BY_PREFIX.get(code[:2], '')
    if not fir and code[:1] == 'Y':
        fir = 'YBBB'                      # 澳大利亚/巴布亚新几内亚方向
    return fir

def fir_of_notams(nd):
    """从机场通告的 Q) 前缀推导所属 FIR（取出现次数最多者）。"""
    from collections import Counter
    cnt = Counter((n.get('fir') or '').upper() for n in ((nd or {}).get('active') or []) if n.get('fir'))
    return cnt.most_common(1)[0][0] if cnt else ''

def get_fir_notams(fir, excl=None):
    """取 FIR/区域通告（FAA 检索到 A) 为该 FIR 的通告），剔除已单列的机场通告。"""
    now = datetime.now(timezone.utc)
    key = (fir or '').upper()
    if not key:
        return None
    if key in _fir_cache and (now - _fir_cache[key][0]).total_seconds() < 900:
        return _fir_cache[key][1]
    items = fetch_notams_faa(key) or []
    excl = {c.upper() for c in (excl or set())}
    kept = []
    for n in items:
        loc = (n.get('loc') or '').upper()
        if loc in excl:                      # 机场通告已在起降场区块显示
            continue
        if loc and loc != key and (n.get('fir') or '').upper() != key:
            continue                         # 邻区串入的通告
        kept.append(n)
    res = {'fir': key, 'active': [n for n in kept if not n.get('expired')]}
    _fir_cache[key] = (now, res)
    return res

def dist_to_route_nm(p, a, b):
    """点 p 到 a→b 直线航段的最近距离（海里，等距圆柱近似，适合中短程）。"""
    lat0 = math.radians((a[0] + b[0]) / 2.0)

    def xy(pt):
        return (math.radians(pt[1]) * math.cos(lat0) * 3440.065,
                math.radians(pt[0]) * 3440.065)

    px, py = xy(p)
    ax, ay = xy(a)
    bx, by = xy(b)
    dx, dy = bx - ax, by - ay
    l2 = dx * dx + dy * dy
    t = 0.0 if l2 == 0 else max(0.0, min(1.0, ((px - ax) * dx + (py - ay) * dy) / l2))
    return math.hypot(px - (ax + t * dx), py - (ay + t * dy))

def bearing_deg(lat1, lon1, lat2, lon2):
    """机场(lat1,lon1) → 目标(lat2,lon2) 的方位角（0-360°）。"""
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dl = math.radians(lon2 - lon1)
    y = math.sin(dl) * math.cos(p2)
    x = math.cos(p1) * math.sin(p2) - math.sin(p1) * math.cos(p2) * math.cos(dl)
    return (math.degrees(math.atan2(y, x)) + 360.0) % 360.0

_CN_DIRS = ('北', '东北', '东', '东南', '南', '西南', '西', '西北')

def compass_dir(b):
    """方位角 → 八方位中文（北/东北/东/东南/南/西南/西/西北）。"""
    return _CN_DIRS[int((float(b) + 22.5) // 45) % 8]

# ── 活动区圆心/半径/高度解析（烟花、无人机、障碍物等圆形范围）──
_AREA_CENTER_1 = re.compile(
    r'(\d{2})(\d{2})(\d{2}(?:\.\d+)?)([NS])\s*(\d{3})(\d{2})(\d{2}(?:\.\d+)?)([EW])')
_AREA_CENTER_2 = re.compile(
    r'\b([NS])(\d{2})(\d{2})(\d{2}(?:\.\d+)?)\s*([EW])(\d{3})(\d{2})(\d{2}(?:\.\d+)?)')
_AREA_RADIUS_1 = re.compile(r'RADIUS(?:\s+OF)?\s*([\d,]+(?:\.\d+)?)\s*(KM|NM|M)\b', re.I)
_AREA_RADIUS_2 = re.compile(r'([\d,]+(?:\.\d+)?)\s*(KM|NM|M)\s+RADIUS', re.I)
_AREA_HEIGHT_RE = re.compile(
    r'(?:HEIGHT|HGT|UP\s+TO|MAX(?:IMUM)?(?:\s+HGT)?)\s*[:：]?\s*'
    r'([\d,]+(?:\.\d+)?)\s*(M|FT|KM)\b\s*\(?\s*(AGL|AMSL)?\s*\)?', re.I)
# 高度只对活动区/障碍物类通告解析，避免把翼展 "UP TO 65M" 误当高度
_AREA_HEIGHT_SUBJECT_RE = re.compile(
    r'FIREWORK|MODEL\s+ROCKET|LASER|SEARCHLIGHT|UNMANNED|\bUAV\b|\bUAS\b|\bDRONE\b|'
    r'UA\s+OPS|REMOTELY\s+PILOTED|\bRPAS\b|BALLOON|'
    r'OBSTACLE|\bOBST\b|CRANE|WIND\s+TURBINE|无人机|烟花|障碍物|塔吊', re.I)
_AREA_BRG_RE = re.compile(r'BRG\s+(\d{3})\s+MAG\s+([\d.]+)\s*(NM|M)?\s+FM\s+ARP', re.I)


def _area_center(desc):
    """正文圆心坐标：354333N1394306E / N305356.10E1215608.82 / 513121N 0001645W。"""
    d = desc or ''
    m = _AREA_CENTER_1.search(d)
    if m:
        lat = int(m.group(1)) + int(m.group(2)) / 60.0 + float(m.group(3)) / 3600.0
        lon = int(m.group(5)) + int(m.group(6)) / 60.0 + float(m.group(7)) / 3600.0
        return (-lat if m.group(4) == 'S' else lat), (-lon if m.group(8) == 'W' else lon)
    m = _AREA_CENTER_2.search(d)
    if m:
        lat = int(m.group(2)) + int(m.group(3)) / 60.0 + float(m.group(4)) / 3600.0
        lon = int(m.group(6)) + int(m.group(7)) / 60.0 + float(m.group(8)) / 3600.0
        return (-lat if m.group(1) == 'S' else lat), (-lon if m.group(5) == 'W' else lon)
    # 度分格式：3354S 15115E（澳洲 UA OPS 常见）
    m = re.search(r'\b(\d{2})(\d{2})([NS])\s*(\d{3})(\d{2})([EW])\b', d)
    if m:
        lat = int(m.group(1)) + int(m.group(2)) / 60.0
        lon = int(m.group(4)) + int(m.group(5)) / 60.0
        return (-lat if m.group(3) == 'S' else lat), (-lon if m.group(6) == 'W' else lon)
    return None, None


def _area_radius(desc):
    """圆形半径 → (海里, 展示文本)，支持 1,330M / 404M / 1NM / 0.5NM / 15KM。"""
    m = _AREA_RADIUS_1.search(desc or '') or _AREA_RADIUS_2.search(desc or '')
    if not m:
        return None, ''
    v = float(m.group(1).replace(',', ''))
    u = m.group(2).upper()
    nm = v / 1852.0 if u == 'M' else (v / 1.852 if u == 'KM' else v)
    txt = f'{v:g}m' if u == 'M' else f'{v:g}{u}'
    return nm, txt


def _area_height(desc):
    """活动区高度 → (米, 展示文本)，支持 HEIGHT: 225M(AGL) / UP TO 246FT AGL。"""
    if not _AREA_HEIGHT_SUBJECT_RE.search(desc or ''):
        return None, ''
    m = _AREA_HEIGHT_RE.search(desc or '')
    if not m:
        return None, ''
    v = float(m.group(1).replace(',', ''))
    u = m.group(2).upper()
    ref = (m.group(3) or '').upper()
    h_m = v * 0.3048 if u == 'FT' else (v * 1000.0 if u == 'KM' else v)
    unit = 'ft' if u == 'FT' else ('km' if u == 'KM' else 'm')
    return h_m, f'{v:g}{unit}' + (f' {ref}' if ref else '')


def apply_area_geometry(n):
    """把正文中的圆心/半径/高度写入通告字段，供分级与摘要共用。"""
    desc = n.get('desc') or ''
    lat, lon = _area_center(desc)
    if lat is not None:
        n['lat'], n['lon'] = lat, lon
    r_nm, r_txt = _area_radius(desc)
    if r_nm is not None:
        n['radius_nm'] = round(r_nm, 2)
        n['radius_txt'] = r_txt
    h_m, h_txt = _area_height(desc)
    if h_m is not None:
        n['height_m'] = round(h_m)
        n['height_txt'] = h_txt
    mb = _AREA_BRG_RE.search(desc)
    if mb:
        v = float(mb.group(2))
        n['area_brg'] = int(mb.group(1))
        n['area_brg_nm'] = round(v / 1852.0 if (mb.group(3) or '').upper() == 'M' else v, 1)
    return n


def decorate_fir_geometry(active, dep, arr):
    """为区域通告补充到最近起降场的距离/方位/所属机场，以及圆形范围是否圈住机场。"""
    ca, cb = resolve_coords(dep), resolve_coords(arr)
    for n in active:
        apply_area_geometry(n)
        if n.get('lat') is None:
            continue
        p = (n['lat'], n['lon'])
        dd = dist_to_route_nm(p, ca, ca) if ca else None
        da = dist_to_route_nm(p, cb, cb) if cb else None
        vals = [v for v in (dd, da) if v is not None]
        if not vals:
            continue
        ref = 'dep' if (dd is not None and (da is None or dd <= da)) else 'arr'
        alat, alon, _name = (ca if ref == 'dep' else cb)
        n['term_nm'] = round(min(vals), 1)
        n['term_ref'] = ref
        b = bearing_deg(alat, alon, n['lat'], n['lon'])
        n['term_brg'] = round(b)
        n['term_dir'] = compass_dir(b)
        r_nm = n.get('radius_nm')
        n['covers'] = [ic for ic, v in ((dep, dd), (arr, da))
                       if r_nm and v is not None and v <= r_nm]


def decorate_airport_area(items, icao):
    """机场通告中的活动区（烟花/无人机等）：算出到本场的距离/方位/半径/高度。"""
    ap = resolve_coords(icao)
    out = []
    for n in items:
        nn = dict(n)
        apply_area_geometry(nn)
        nn['term_ref'] = 'this'
        nn['covers'] = []
        for _k in ('term_nm', 'term_brg', 'term_dir'):
            nn.pop(_k, None)
        if nn.get('radius_nm') and re.search(r'RADIUS\s+OF\s+ARP|CENT(?:ER|RE)\s+(?:AT|ON)\s+ARP', nn.get('desc') or '', re.I):
            nn['term_nm'] = 0.0
            nn['term_brg'] = 0
            nn['term_dir'] = ''
            nn['covers'] = [icao]
        elif ap and nn.get('lat') is not None:
            nm = dist_to_route_nm((nn['lat'], nn['lon']), ap, ap)
            nn['term_nm'] = round(nm, 1)
            b = bearing_deg(ap[0], ap[1], nn['lat'], nn['lon'])
            nn['term_brg'] = round(b)
            nn['term_dir'] = compass_dir(b)
            r_nm = nn.get('radius_nm')
            nn['covers'] = [icao] if (r_nm and nm <= r_nm) else []
        elif nn.get('area_brg') is not None:
            nn['term_nm'] = nn.get('area_brg_nm')
            nn['term_brg'] = nn['area_brg']
            nn['term_dir'] = compass_dir(nn['area_brg'])
        out.append(nn)
    return out

# 区域通告离起降航段的最大相关距离（海里）：只保留可能影响本航段的项
FIR_ROUTE_NM = 200
# 无人机/气球活动区：离起降场多近才按 MED 提示（超出按低影响不列）
DRONE_MED_NM = 30

def collect_fir_notams(dep_nd, arr_nd, dep, arr, dep_win, arr_win):
    """起降机场 → 所属 FIR 区域通告；按航段距离筛选、按航班窗口分类，低影响不列出。"""
    airports = {dep, arr}
    jobs = []
    for fir, win in ((fir_of_notams(dep_nd), dep_win), (fir_of_notams(arr_nd), arr_win)):
        if not fir or fir in airports or fir in [j[0] for j in jobs]:
            continue
        jobs.append((fir, win))
    if not jobs:
        return []
    ca, cb = resolve_coords(dep), resolve_coords(arr)
    route = (ca, cb) if (ca and cb) else None
    fetched = {}
    with ThreadPoolExecutor(max_workers=len(jobs)) as ex:
        futs = {fir: ex.submit(get_fir_notams, fir, set(airports)) for fir, _ in jobs}
        for fir, fu in futs.items():
            try:
                fetched[fir] = fu.result(timeout=45)
            except Exception:
                fetched[fir] = None
    out = []
    for fir, win in jobs:
        fd = fetched.get(fir)
        if not fd or not fd.get('active'):
            continue
        active = fd['active']
        # 先解析正文圆心/半径/高度（部分通告的 Q) 坐标不含圆心），再按航段距离筛选
        decorate_fir_geometry(active, dep, arr)
        if route:
            active = [n for n in active
                      if n.get('lat') is None
                      or dist_to_route_nm((n['lat'], n['lon']), route[0], route[1]) <= FIR_ROUTE_NM]
        if not active:
            continue
        nd = classify_fir_notams(active, win[0], win[1], dep, arr)
        nd['fir'] = fir
        # 无人机/气球活动往往一次几十片 → 只留最近的 2 处，其余并入“未显示”计数
        uav_re = FIR_UAV_RE
        uav_q = {'QWULW', 'QWALW', 'QWMLW'}
        uav = [n for n in nd['med']
               if uav_re.search(n.get('desc') or '') or (n.get('q_code') or '')[:5] in uav_q]
        merged = 0
        if len(uav) > 2:
            uav.sort(key=lambda x: (x.get('term_nm') is None, x.get('term_nm') or 999))
            rest = uav[2:]
            drop = {id(x) for x in rest}
            nd['med'] = [n for n in nd['med'] if id(n) not in drop]
            # 合并的无人机区不再丢弃，转入低影响折叠列表，机组可展开查看
            nd.setdefault('low', []).extend(rest)
            merged = len(rest)
        shown = sum(len(nd.get(k) or []) for k in ('high', 'med', 'gnd_check', 'check_time'))
        nd['hidden_low'] = len(nd.get('low') or [])
        nd['source_warning'] = (f'区域通告（{fir}）：按 {FIR_ROUTE_NM}NM 航段范围筛选，'
                                f'只列限制区/报告区/空域限制等，导航台与一般航路通告计为低影响'
                                f'（低影响 {nd["hidden_low"]} 条已折叠，可展开查看'
                                + (f'；含无人机活动区 {merged} 处' if merged else '') + '）')
        out.append(nd)
    return out


def _cached_icaos():
    """ICAO codes currently present in notam_cache.json."""
    try:
        with open(_notam_cache_path(), 'r') as f:
            data = json.load(f)
        return [k for k in data.keys() if isinstance(k, str) and len(k) == 4]
    except Exception:
        return []

def refresh_notams(icaos):
    """Force re-fetch NOTAMs for given ICAOs, updating notam_cache.json.
    Returns {icao: {ok, active, warning}}."""
    results = {}
    for icao in icaos:
        try:
            r = get_notams(icao, force=True)
            w = r.get('source_warning', '') or ''
            ok = not w.startswith('在线数据源(FAA)不可达')
            results[icao] = {'ok': ok, 'active': len(r.get('active', [])), 'warning': w}
        except Exception as e:
            results[icao] = {'ok': False, 'active': 0, 'warning': f'刷新出错: {str(e)[:120]}'}
    return results

# ── Startup pre-warm ──────────────────────────────────────────────
def prewarm_cache():
    """Pre-fetch NOTAMs for common airports in background."""
    common = ['ZGGG', 'ZSPD', 'ZBAA', 'ZSYW', 'ZGSZ', 'ZUCK', 'ZJHK', 'VHHH', 'WMKK', 'VTBS', 'RJTT', 'RKSI']
    def _warm():
        for icao in common:
            try:
                get_notams(icao)
            except:
                pass
    t = threading.Thread(target=_warm, daemon=True)
    t.start()

# ── Brief assembly (shared by GET/POST) ───────────────────────────
def build_brief(params):
    """Assemble the brief response from a params dict. Returns (dict, http_status)."""
    dep = norm_icao(params.get('dep'))
    arr = norm_icao(params.get('arr'))
    date = params.get('date', '')
    dep_time = params.get('dep_time', '')
    arr_time = params.get('arr_time', '')
    arr_date_in = (params.get('arr_date', '') or '').strip()
    manual_notam_text = params.get('manual_notam', '') or ''
    manual_taf_text = params.get('manual_taf', '') or ''
    notam_mode = params.get('notam_mode', 'merge')   # auto | merge | manual
    taf_mode = params.get('taf_mode', 'auto')        # auto | manual

    if not dep or not arr or not date:
        return {'error': '缺少参数'}, 400

    # Parse times
    dep_h, dep_m = bjt_to_utc(dep_time)
    arr_h, arr_m = bjt_to_utc(arr_time)

    if dep_h is None or arr_h is None:
        return {'error': '时间格式错误'}, 400

    # Calculate arrival date: 优先用户填写的 ARR DATE; 否则跨夜(arr_time<dep_time)记次日
    is_overnight = int(arr_time) < int(dep_time)
    dep_date = datetime.strptime(date, '%Y-%m-%d')
    if arr_date_in:
        arr_date = arr_date_in
    elif is_overnight:
        arr_date = (dep_date + timedelta(days=1)).strftime('%Y-%m-%d')
    else:
        arr_date = date

    # 关注时段 (UTC): 该机场操作时间(起飞/落地) 前1h ~ 后3h（NOTAM 窗口，天气另按前2h~后3h）
    try:
        dep_utc_dt = (dep_date + timedelta(hours=int(dep_time[:2]), minutes=int(dep_time[2:4]))
                      - timedelta(hours=8)).replace(tzinfo=timezone.utc)
        arr_utc_dt = (datetime.strptime(arr_date, '%Y-%m-%d')
                      + timedelta(hours=int(arr_time[:2]), minutes=int(arr_time[2:4]))
                      - timedelta(hours=8)).replace(tzinfo=timezone.utc)
        dep_win = (dep_utc_dt - timedelta(hours=NOTAM_WIN_BEFORE), dep_utc_dt + timedelta(hours=NOTAM_WIN_AFTER))
        arr_win = (arr_utc_dt - timedelta(hours=NOTAM_WIN_BEFORE), arr_utc_dt + timedelta(hours=NOTAM_WIN_AFTER))
    except Exception:
        dep_win = arr_win = (None, None)

    # Compute precise UTC date/hour for TAF (到达场)
    taf_utc_date, taf_utc_h, taf_utc_m = bjt_datetime_to_utc_date(date, arr_time, is_overnight)
    # 出发场TAF目标时刻（起飞不跨日）
    dep_taf_utc_date, dep_taf_utc_h, dep_taf_utc_m = bjt_datetime_to_utc_date(date, dep_time, False)

    result = {
        'dep': dep, 'arr': arr, 'date': date,
        'arr_date': arr_date,
        'dep_time': dep_time, 'arr_time': arr_time,
        'dep_name': (resolve_coords(dep) or ('', '', ''))[2],
        'arr_name': (resolve_coords(arr) or ('', '', ''))[2],
        'dep_coords_ok': resolve_coords(dep) is not None,
        'arr_coords_ok': resolve_coords(arr) is not None,
    }

    # Arrival WX hour wrapping (e.g. 2300 -> next hour 0 next day)
    arr_hour_1 = int(arr_time[:2])
    arr_hour_2 = arr_hour_1 + 1
    arr_date_2 = arr_date
    if arr_hour_2 >= 24:
        arr_hour_2 = 0
        arr_date_2 = (datetime.strptime(arr_date, '%Y-%m-%d') + timedelta(days=1)).strftime('%Y-%m-%d')

    # 粘贴内容优先：某机场已有粘贴通告/TAF 时不再在线获取
    manual_notams, manual_unrecognized, manual_fmt = parse_manual_notams(manual_notam_text)
    manual_firs = {}
    _m = re.search(r'情报区[:：]\s*([A-Z]{4}(?:\s+[A-Z]{4})*)', manual_notam_text or '')
    _fir_codes = set(_m.group(1).split()) if _m else set()
    for _code, _lst in (manual_notams or {}).items():
        if _code in (dep, arr) or len(_code) != 4:
            continue
        if _fir_codes and _code not in _fir_codes:
            continue
        _valid = [n for n in _lst if not n.get('expired') and not n.get('not_yet_effective')]
        if _valid:
            manual_firs[_code] = _valid
    _manual_firs_present = bool(manual_firs)
    # 粘贴 PIB 往往列出整条航路的十个情报区；只保留起降场所属的两个
    if manual_firs:
        _want = {c for c in (airport_fir(dep), airport_fir(arr)) if c}
        if _want:
            manual_firs = {k: v for k, v in manual_firs.items() if k in _want}
    dep_taf_paste = extract_taf_for(manual_taf_text, dep) if manual_taf_text.strip() else ''
    arr_taf_paste = extract_taf_for(manual_taf_text, arr) if manual_taf_text.strip() else ''
    skip_dep_notam = bool(manual_notams.get(dep))
    skip_arr_notam = bool(manual_notams.get(arr))

    # Parallel fetch all external data
    with ThreadPoolExecutor(max_workers=8) as executor:
        futures = {}

        # WX tasks
        futures['dep_wx'] = executor.submit(get_wx_cached, dep, date, int(dep_time[:2]))
        futures['arr_wx_1'] = executor.submit(get_wx_cached, arr, arr_date, arr_hour_1)
        futures['arr_wx_2'] = executor.submit(get_wx_cached, arr, arr_date_2, arr_hour_2)
        # TAF — use precise UTC date（已有粘贴 TAF 的机场跳过在线）
        if not arr_taf_paste:
            futures['taf'] = executor.submit(get_taf_cached, arr, taf_utc_date, taf_utc_h, taf_utc_m)
        if not dep_taf_paste:
            futures['dep_taf'] = executor.submit(get_taf_cached, dep, dep_taf_utc_date, dep_taf_utc_h, dep_taf_utc_m)
        # NOTAM（已有粘贴通告的机场跳过在线）
        if not skip_dep_notam:
            futures['dep_notam'] = executor.submit(get_notams, dep)
        if not skip_arr_notam:
            futures['arr_notam'] = executor.submit(get_notams, arr)

        # Collect results
        for key, future in futures.items():
            try:
                result[key] = future.result(timeout=60)
            except Exception:
                result[key] = None

    # Process WX for departure
    dep_wx = result.pop('dep_wx', None)
    if dep_wx:
        dep_wx['risk'] = risk_wx(dep_wx['pop'], dep_wx['vis'], dep_wx['wx_code'],
                                 dep_wx.get('wind_gst'), dep_wx.get('wind_spd'))
        result['dep_wx'] = dep_wx

    # Process WX for arrival
    arr_wx_1 = result.pop('arr_wx_1', None)
    arr_wx_2 = result.pop('arr_wx_2', None)
    if arr_wx_1 and arr_wx_2:
        arr_wx = {
            'icao': arr,
            'precip_1': arr_wx_1['precip'], 'precip_2': arr_wx_2['precip'],
            'pop_1': arr_wx_1['pop'], 'pop_2': arr_wx_2['pop'],
            'rain_1': arr_wx_1['rain'], 'rain_2': arr_wx_2['rain'],
            'wind_spd_1': arr_wx_1['wind_spd'], 'wind_spd_2': arr_wx_2['wind_spd'],
            'wind_dir_1': arr_wx_1['wind_dir'], 'wind_dir_2': arr_wx_2['wind_dir'],
            'wind_gst_1': arr_wx_1['wind_gst'], 'wind_gst_2': arr_wx_2['wind_gst'],
            'vis_1': arr_wx_1['vis'], 'vis_2': arr_wx_2['vis'],
            'wx_code_1': arr_wx_1['wx_code'], 'wx_code_2': arr_wx_2['wx_code'],
            'wx_name_1': arr_wx_1['wx_name'], 'wx_name_2': arr_wx_2['wx_name'],
            'temp_1': arr_wx_1.get('temp'), 'temp_2': arr_wx_2.get('temp'),
            'feels_1': arr_wx_1.get('feels'), 'feels_2': arr_wx_2.get('feels'),
            'dew_1': arr_wx_1.get('dew'), 'dew_2': arr_wx_2.get('dew'),
        }
        worst_pop = max(arr_wx_1['pop'], arr_wx_2['pop'])
        worst_vis = min(arr_wx_1['vis'], arr_wx_2['vis'])
        worst_code = max(arr_wx_1['wx_code'], arr_wx_2['wx_code'])
        worst_gst = max(arr_wx_1['wind_gst'] or 0, arr_wx_2['wind_gst'] or 0)
        worst_spd = max(arr_wx_1['wind_spd'] or 0, arr_wx_2['wind_spd'] or 0)
        arr_wx['risk'] = risk_wx(worst_pop, worst_vis, worst_code, worst_gst or None, worst_spd or None)
        result['arr_wx'] = arr_wx
    elif arr_wx_1:
        arr_wx_1['risk'] = risk_wx(arr_wx_1['pop'], arr_wx_1['vis'], arr_wx_1['wx_code'],
                                   arr_wx_1.get('wind_gst'), arr_wx_1.get('wind_spd'))
        result['arr_wx'] = arr_wx_1

    # ── Manual paste overrides（公司 PIB / JEP Pro / ICAO 标准均可） ──
    result['notam_unrecognized'] = manual_unrecognized

    # TAF override — 粘贴的TAF按其ICAO归属到出发/到达场（缺省归到达场）
    if manual_taf_text.strip():
        # 公司气象格式常把起降场 TAF 与大量备降场/情报区报文混在一起 → 按机场提取
        md = extract_taf_for(manual_taf_text, dep)
        ma = extract_taf_for(manual_taf_text, arr)
        if md or ma:
            slots = [('dep_taf', md, (dep_taf_utc_h, dep_taf_utc_m, dep_taf_utc_date))]
            if arr != dep:
                slots.append(('taf', ma, (taf_utc_h, taf_utc_m, taf_utc_date)))
            else:
                slots = [('taf', md or ma, (taf_utc_h, taf_utc_m, taf_utc_date))]
            for t_key, raw_t, t_args in slots:
                cur = result.get(t_key)
                if taf_mode == 'manual':
                    result[t_key] = (build_manual_taf(raw_t, *t_args) if raw_t
                                     else {'error': 'NO_TAF',
                                           'message': '手动模式：粘贴内容中没有该机场 TAF'})
                elif raw_t:
                    # 粘贴优先：能解析就用粘贴的 TAF 覆盖在线结果
                    built = build_manual_taf(raw_t, *t_args)
                    if built.get('source') or not cur:
                        result[t_key] = built
        else:
            m_icao = taf_icao_of(manual_taf_text)
            to_dep = (m_icao == dep and dep != arr)
            t_key = 'dep_taf' if to_dep else 'taf'
            t_args = ((dep_taf_utc_h, dep_taf_utc_m, dep_taf_utc_date)
                      if to_dep else (taf_utc_h, taf_utc_m, taf_utc_date))
            cur = result.get(t_key)
            if taf_mode == 'manual':
                result[t_key] = build_manual_taf(manual_taf_text, *t_args)
                if dep != arr:
                    other = 'taf' if to_dep else 'dep_taf'
                    result[other] = {'error': 'NO_TAF', 'message': '手动模式：此机场未粘贴TAF'}
            elif taf_mode == 'auto' and ((not cur) or cur.get('error')):
                result[t_key] = build_manual_taf(manual_taf_text, *t_args)

    # NOTAM override
    if notam_mode in ('merge', 'manual'):
        for key, icao in (('dep_notam', dep), ('arr_notam', arr)):
            ml = [n for n in manual_notams.get(icao, [])
                  if not n['expired'] and not n.get('not_yet_effective')]
            base_nd = result.get(key) or {'active': [], 'med': [], 'gnd_check': [], 'low': [], 'folded': []}
            # JEP Pro export is the complete airport set → replace entirely
            ml_is_jep = bool(ml) and all(n.get('jep') for n in ml)
            if notam_mode == 'manual':
                if ml:
                    nd = classify_notam_list(ml)
                    nd['source_warning'] = (f'粘贴通告{len(ml)}条(仅以粘贴为准)'
                                             if ml_is_jep else f'手动粘贴{len(ml)}条(仅以粘贴为准)')
                else:
                    nd = {
                        'active': [], 'med': [], 'gnd_check': [], 'low': [], 'folded': [],
                        'source_warning': '手动模式：未粘贴有效NOTAM，请展开粘贴框粘贴通告'}
            else:
                if ml:
                    if ml_is_jep:
                        nd = classify_notam_list(ml)
                        nd['source_warning'] = f'粘贴通告{len(ml)}条(以粘贴为准，未在线获取)'
                    else:
                        nd = merge_notam_data(base_nd, ml)
                        nd['source_warning'] = f'含手动粘贴{len(ml)}条(同号覆盖在线/缓存数据)'
                else:
                    nd = base_nd
            result[key] = nd

    # ── Re-classify all NOTAMs with flight-time awareness ──
    # (get_notams caches per-ICAO without flight time; here we apply the flight window)
    for key, icao in (('dep_notam', dep), ('arr_notam', arr)):
        nd = result.get(key)
        if nd and nd.get('active'):
            # 机场通告里的烟花/无人机等活动区：按本场坐标算距离/方位/半径/高度
            nd['active'] = decorate_airport_area(nd['active'], icao)
    for key in ('dep_notam', 'arr_notam'):
        nd = result.get(key)
        if nd and nd.get('active'):
            fw = dep_win if key == 'dep_notam' else arr_win
            re_nd = classify_notam_list(nd['active'], fw[0], fw[1])
            if nd.get('source_warning'):
                re_nd['source_warning'] = nd['source_warning']
            result[key] = re_nd

    # ── 区域(FIR)通告：粘贴含情报区通告时以粘贴为准，否则由起降场 Q) 前缀在线推导 ──
    if manual_firs:
        fds = []
        for code, lst in manual_firs.items():
            decorate_fir_geometry(lst, dep, arr)
            nd = classify_fir_notams(lst, dep_win[0], arr_win[1], dep, arr)
            nd['fir'] = code
            shown = sum(len(nd.get(k) or []) for k in ('high', 'med', 'gnd_check', 'check_time'))
            nd['hidden_low'] = len(nd.get('low') or [])
            # 只保留有需要关注条目的区域，避免整份 PIB 的十个情报区全铺开
            if shown == 0:
                continue
            nd['source_warning'] = (f'区域通告（{code}，起降场所属情报区）：来自粘贴内容'
                                    f'（{len(lst)}条），未在线获取；低影响 {nd["hidden_low"]} 条已折叠')
            fds.append(nd)
        result['fir_notams'] = fds
    elif _manual_firs_present:
        # 粘贴内容已覆盖区域通告，只是起降场所在 FIR 无有效条目 → 不再在线获取
        result['fir_notams'] = []
    else:
        try:
            result['fir_notams'] = collect_fir_notams(
                result.get('dep_notam'), result.get('arr_notam'),
                dep, arr, dep_win, arr_win)
        except Exception:
            result['fir_notams'] = []

    return result, 200

# ══════════════════════════════════════════════════════════════════
#  AI Agent · OpenAI 兼容接口（魔搭 ModelScope / 自定义）· 预取数据 + 单次判读
# ══════════════════════════════════════════════════════════════════
def _load_key_file():
    """从同目录 llm_key.txt 读取 Key（每行一个，忽略空行与 # 注释）。便于本地/服务器免环境变量。"""
    try:
        p = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'llm_key.txt')
        with open(p, 'r', encoding='utf-8') as f:
            for line in f:
                s = line.strip()
                if s and not s.startswith('#'):
                    return s
    except Exception:
        pass
    return ''

# ── 大模型接入 ──
# 默认渠道：魔搭（OpenAI 兼容）；设置 ZHIPU_API_KEY 后自动切到智谱 BigModel
# 智谱：Base URL https://open.bigmodel.cn/api/paas/v4 ，模型如 glm-5.4 / glm-5.3-flash
LLM_ENV_BASE = os.environ.get('LLM_BASE_URL', '')
LLM_ENV_MODEL = os.environ.get('LLM_MODEL', '')
LLM_ENV_KEY = (os.environ.get('LLM_API_KEY', '')
               or os.environ.get('ZHIPU_API_KEY', '')
               or _load_key_file())
if not LLM_ENV_BASE:
    if os.environ.get('ZHIPU_API_KEY') and not os.environ.get('LLM_API_KEY'):
        LLM_ENV_BASE = 'https://open.bigmodel.cn/api/paas/v4'
        LLM_ENV_MODEL = LLM_ENV_MODEL or 'glm-4.7-flash'
    else:
        LLM_ENV_BASE = 'https://api-inference.modelscope.cn/v1'
        LLM_ENV_MODEL = LLM_ENV_MODEL or 'deepseek-ai/DeepSeek-V4.1-Flash-1017'
# 魔搭 Qwen3.5 等混合推理模型默认先输出思维链，耗时且易截断输出；置 1 可关闭
LLM_ENV_NO_THINK = os.environ.get('LLM_NO_THINK', '').lower() in ('1', 'true', 'yes', 'on')
AGENT_NOTAM_LIMIT = 70        # 每机场送入模型的最大通告条数
AGENT_NOTAM_DESC = 240        # 每条 E) 原文截断长度
WX_WIN_BEFORE = 2             # 天气影响窗口：目标时刻前 N 小时
WX_WIN_AFTER = 3              # 天气影响窗口：目标时刻后 N 小时
NOTAM_WIN_BEFORE = 1          # NOTAM 时间相关窗口：目标时刻前 N 小时（与天气窗口分开）
NOTAM_WIN_AFTER = 3           # NOTAM 时间相关窗口：目标时刻后 N 小时

AGENT_SYSTEM_PROMPT = """你是航空运行方向的 WX / TAF / NOTAM 判读智能体，服务对象是专业航空人员。默认机型按 C 类（B737/A320/C919/C909，翼展 27–36m）。

【工作方式】
1. 起降机场的 WX、TAF、NOTAM 已由系统预取并放在 <DATA> 中，附带规则引擎参考等级、有效期与来源，直接判读，不调用任何工具。
2. 数据缺失、源异常或带 source_warning 时，在 notes 说明，不得编造。
3. 只输出一个 JSON 对象，不要多余文字，不要代码块围栏。

【NOTAM 分级规则】
- HIGH：跑道关闭/缩短且机场无其他可用跑道（若仍有平行跑道可用则按 MED）、明确写明影响 RWY 的起飞性能或程序受限、禁区/限制区覆盖起降场且限制运行高度。
- MED：跑道相关限制、滑行道/联络道关闭（整条或区段/部分关闭，只要关闭即 MED）、导航设备不可用（含 ILS/LOC/GP 下滑台/DME/VOR 等。现实机场普遍有 RNP 或 VOR 进近，**任何单套 ILS/导航设备失效最高只判 MED，不得判 HIGH**，即使写"仅 ILS"也不是 HIGH）、跑道灯光或进近灯光（含 PAPI/VASI 目视坡度指示器）不可用、鸟类活动、明确写明影响性能的障碍物。
- GND CHECK：滑行道/联络道「非关闭类」限制：翼展/机型限制（不论阈值大小，含仅超大型机受限的情形）、转弯方向受限（TURN LEFT/RIGHT TO、不得左转/右转、仅限翼展）、滑行道中线灯/边灯/停止排灯关闭或失效（灯光不等于滑行道关闭）等；不包含任何关闭（关闭一律 MED）。表述要精炼且说明问题，例如「E↔J1 部分转弯方向受限」；你不知道实际滑行路线，不要臆断具体路线。
- CHECK TIME：仅在特定时间窗口生效、且与本次航班时段相关的限制（如夜间关闭、按时段限用），提示机组核对时间。
- LOW：机位/登机口关闭、未明写性能影响的障碍物/塔吊/施工/鸟情通报/设备测试等。

【必须遵守】
- 凡对 C 类机型不构成运行影响的（机位关闭、未明写性能影响的障碍物）一律判 LOW，且不要解释「C 类不受影响」这类原因。
- LOW 也必须逐条给中文摘要（≤25 字），不得省略；内容再小也要把要点翻成中文。
- 通告列表每行格式：编号|规则引擎参考等级|生效~失效|E)原文。参考等级仅供对照，明显判错时可改判。
- HIGH / MED / GND CHECK / CHECK TIME / LOW 必须逐条输出判读，一条不漏；LOW 也要给中文摘要（≤20 字）。
- summary 必须是中文；禁止复制/截断英文原文充当摘要。确实无法归类的写「xx类通告，详见原文」。
- 通告列表已按航班时段（目标时刻前 1h ~ 后 3h）预筛，窗口外通告不会出现在列表中；列表末尾「另有 N 条…已省略」只是数量提示，不要写入 notes / factors / conclusion。
- 中文精简，每条 summary ≤40 字；能删的字都删掉，只保留定位所需信息。
- 摘要规范（必须遵守）：
  · 滑行道区段关闭：写「编号 (端点-端点) 关闭」，只写一次「关闭」，不写「部分关闭 / 段」。例：TWY L CLSD BTN ACFT STAND F32 AND ACFT STAND F34 →「L (F32-F34) 关闭」；TWY E BTN INT TWY K AND INT E2 CLSD →「E (K-E2) 关闭」；TWY N BTN T12 AND T13 →「N (T12-T13) 关闭」。
  · 按方位关闭：写「编号 (参照物 方位) 关闭」。例：TWY V1 CLSD NORTH OF TWY T13 →「V1 (T13 以北) 关闭」；原因原文写明时在末尾加「（运行需要）」或「（施工）」「（维护）」。
  · 整条滑行道/联络道关闭：「S1 关闭」「K 关闭」。
  · 交叉口关闭：INT A1 CLSD →「A1 交叉口关闭」；多个写「A1/A2 交叉口关闭」。
  · 机位（PARKING STAND / PRKG STAND / ACFT STAND / AIRCRAFT STAND）统一写成「停机位」：停机位 GT1/GT2 关闭；区间写「停机位 F32-F34」。
  · 导航设施必须写识别码（VKL、LMN、POU、CEN 等），ILS/LOC 写跑道号，例：「LMN VOR/DME 不工作」「RWY32L ILS 下滑台不工作」。ILS GP PART RWY 32L OUT OF SERVICE →「RWY32L ILS 下滑台不工作」，GP=下滑台、PART=部分，跑道号不得省略。PAPI/VASI U/S →「RWYxx PAPI 不工作」（PAPI=目视进近坡度指示器，属进近灯光，MED）。
  · TRIGGER NOTAM / AIP 修订：必须译出「改了什么」，不得只写「触发通告」。例：CHANGES TO WMKP AD 2.10, AD 2.12, AD 2.15 AND ADC/APDC/GMC →「AIP 修订 04/26 生效：WMKP 机场资料 2.10/2.12/2.15、机场图/停机位图/地面活动图更新」。
  · 无人机：UNMANNED ACFT / UAS / UAV / DRONE →「无人机活动」；圆形区域写半径、架数/重量（如「无人机活动（半径404m，2架/4.3kg）」）；BEYOND VISUAL LINE OF SIGHT / BVLOS →「无人机活动（超视距）」。不要写坐标。
  · 烟花/激光/探照灯：FIREWORK / LASER / SEARCHLIGHT →「烟花活动（半径、高xxm AGL）」，有高度必须写高度；不得写成「机场运行通告」。
  · 地面标志磨损：TWY CL MARKING … PARTLY ERASED / SIDE STRIPE MARKING … ERASED / DIRECTION SIGN … ERASED →「地面标志磨损（N2、F/T 滑行道中线）」，不要写「滑行道通告，详见原文」。
  · ATS 航段不可用/改航：SEGMENT X-Y OF ATS RTE G586 NOT AVBL … ADJUSTED TO ATS RTE V147,V148 →「G586 航段 X-Y 不可用，改经 V147/V148，按 ATC 指令」；不得写成「灯光通告」。
  · VOR 径向线限制：EHF VOR R-126 UNUSABLE BEYOND 40 NM →「EHF VOR R-126 40NM 以外不可用」；能识别航路时带航路名。
  · 国内常见：LID 着陆信息数据链试运行、HUD SPECIAL CAT I/II U/S、RWSL U/S、MM/OM/IM U/S、SNOWTAM（摩擦系数）、RESTRICTION AREA ACTIVE、PUSHBACK AND STARTUP、FOLLOW-ME VEHICLE、停车位 WITHDRAWN/FORBIDDEN ENTER/EXIT、ADD NEW GROUND MARKINGS、新建滑行道未启用、起飞自动脱波等，均须译成对应中文，不得只写「详见原文」。
  · RNAV(RNP) 进近程序修订：RNAV (RNP) Z RWY 25R … DA 484/HAT 380 ALL CATS →「RWY25R RNAV(RNP) Z 进近程序修订（DA 484ft/HAT 380ft）」，不得只写「跑道通告，详见原文」。
  · FAA 障碍物/钻井平台：RIG (ASN …) 373722N1222344W (1.0NM WNW SFO) 160FT (150FT AGL) FLAGGED AND LGTD →「钻井平台障碍物（本场西北偏西1.0NM，高160ft/150ft AGL，已设标志和灯光）」，不得写成「灯光通告」。
  · FAA 设施不符合标准：TWY N HLDG PSN SIGN BTN RWY 10R/28L AND TWY F NOT STD →「N 滑行道等待位置标志（RWY10R/28L 与 F 之间）不符合标准」；TWY N IN PAVEMENT RWY GUARD LGT … NOT STD →「N 滑行道嵌入式跑道保护灯（…）不符合标准」。
  · 国际通用：UA OPS / RPAS / REMOTELY PILOTED → 无人机活动（半径）；WILDLIFE / FLYING FOX → 野生动物/果蝠活动；APN CHART / AD CHART / DAP AMD → 机坪图/机场图/程序修订；LVP/TCAS、LAHSO、A-CDM、RETIL、STOP BAR、POTHOLE、FOLLOW THE GREENS、GLD、SECN OF TXL…CLSD、NOT TO STD 等按对应中文术语精简，不得只写「详见原文」。
  · 障碍灯失效：OBST LGT U/S →「障碍灯不工作（建筑/烟囱/输电塔）」，不得写成「临时障碍物」。
  · 机位设备：VISUAL-DOCKING-GUIDANCE-SYSTEM U/S →「VDGS 不可用」；涉及 TSAT →「TSAT 显示不可用（VDGS 故障）」。
  · 程序修订：ILS/LOC ... AMDT xx →「RWYxx 进近程序修订（AMDT xx）」；FAA 的 xxx DEPARTURE ... TRANSITION NA →「xxx 离场程序修订（过渡仅限 RNAV/GPS）」。
  · 障碍物数据：AMEND EXISTING ID / OBSTACLE DATASET 修订 →「障碍物信息更新（AIP 障碍物数据）」，不要写成新增塔吊。
  · 清单式通告（编号 1./2./3. 多条）：必须逐条译出，禁止只写第一条或只写「X 关闭」。例：1.TWY B,D8,D9. 2.TWY C9,P CLSD BTN TWY C AND TWY D. 3.TWY D BTN TWY P AND TWY J. 4.TWY J WEST OF TWY D →「C9/P (C-D) 关闭；D (P-J) 关闭；J (D 以西) 关闭」。
  · 翼展限制：FLW TWY ONLY AVBL FOR ACFT WITH WINGSPAN LESS THAN 65M →「仅翼展<65M 可用：B/D8/D9」；未关闭的不要写成「关闭」。
  · 飞行校验计划（校验 RWYxx ILS/DME、助航灯光、VOR/DME 等）：写成「飞行校验（起止日期）：涉及设施；仅校验期间可能短时不可用，非持续关闭/故障」，严禁写成「RWYxx 关闭」或「设备不工作」，也不得据此推断跑道关闭。
  · 周期性跑道关闭（Runway Closure Schedule）：必须分跑道写「跑道：星期 时段（BJT）」，并点明本次起飞/落地时刻是否落在时段内；不得把多条跑道合并成「每日 xx-xx」。
  · 滑行道灯光：TWY T CL LGT CLSD DUE TO WIP →「T 中线灯关闭（施工）」；EDGE LINE LIGHTS →「边灯关闭」；不得写成「滑行道关闭」。
  · 新跑道未启用：THE NEW RWY07/25 NOT IN USE, EXERCISE CAUTION… →「新跑道 07/25 未启用，起降注意」。
  · 热滑/除冰程序：HOT TAXI/WARM-UP/DE-ICING… ADVISE THE CONTROLLER… →「热滑/暖机/除冰作业需提前告知管制」。
  · 快速脱离要求：LANDING ACFT SHALL FULLY VACATE RWY VIA RAPID EXIT WITHIN 50S/70S →「落地后经快速脱离道尽快脱离（中型≤50s、重型≤70s）」。
  · LVP 跑道变更：LVP IN FORCE 'RWY08L,08R,26L,26R' CHANGED TO 'RWY26L,26R' →「LVP 适用跑道改为 26L/26R」。
  · 施工区域清单（WIP WI FLW AREA: 1. … 13.）：只写「施工区域（RWYxx 周边 N 处）」，不要罗列坐标。
  · 移动障碍物：ADD NEW MOVING TEMPO OBSTACLE WITH RED/WHITE FLASHING LGT →「新增移动临时障碍物（红闪灯/白闪灯）」。
  · 区域/FIR 通告（临时飞行控制区、限制区、报告区、航展表演空域）：写「性质 + 高度限制 + 例外」，例：A TEMPORARY FLYING CONTROL AREA ESTABLISHED DURING AIRSHOW ... AT 5,700M AND BELOW, EXCEPT AIR SHOW FLIGHTS →「航展飞行表演临时飞行控制区，5700M 及以下禁止进入（表演飞行除外）」；圆形禁区写「临时禁区 半径XNM GND-UNL，未经批准禁止进入」。
- 摘要中不得出现 TWY / RWY / INT / CLSD / U/S / BTN / ACFT STAND 等英文词，一律写成中文；机位写「停机位」。
- 不得直接输出英文原文充当摘要，也不得只写「VOR/DME 不工作」这类丢失设施信息的表述。

【TAF / WX】
- 天气影响窗口：目标时刻前 2 小时 ~ 后 3 小时（起飞对照 DEP、落地对照 ARR）；变化组覆盖目标时刻才可写「落地/起飞时段」；只落在前后窗口、不覆盖目标时刻的，必须写「落地后（或起飞前）…出现」，**不得写成「落地时段」**；窗口外的变化组一律不得写入结论。
- taf_note 格式：逐机场写成「ICAO 起飞/落地 + 实际风、能见度、云（取自 TAF 原文，不要写 BASE 字样）」；有变化组则直接附原文，不加括号说明，例：
  「WMKK 落地 VRB03KT 9999 FEW018，PROB40 TEMPO 3107/3111 雷雨；ZGGG 起飞 14003MPS 8000 SCT040。」
- 若某机场 TAF 不覆盖目标时刻，直接写「不覆盖起飞/落地时刻」，不要编造天气。
- WX：VIS <800m、TS/雷暴、强降水 → HIGH；中等降水或低能见度 → MED；其余 LOW。
- WX 数据块已给出时，禁止在 notes 里说「WX 数据缺失 / 未获取」；只有对应机场的 WX 块为空才允许提示缺失。

【结论】
- risk 取 HIGH / MED / LOW（这是风险等级，不是放行结论）；不要输出 GO / NO-GO / MONITOR，也不要给出推迟、备降、取消等运行决策，放行与否由机组判断。
- HIGH：存在影响起飞或落地的高风险项（如 WX 低于标准、跑道关闭且无可用跑道、禁区/限制区覆盖起降场且限制运行高度）；导航设备（ILS/VOR/DME）失效最高 MED，不计入 HIGH；
  MED：有需关注项（如临时报告区/安保报备、无人机活动区、仅航路中段的限制区、需改航的空域限制）；LOW：无显著风险，区域导航台失效等一般不计入。
- headline 一句话说明主要风险来源，例如「WMKK 落地时段有 TEMPO 雷雨、能见度 5000m，落地风险高」；不要出现「建议推迟/备降/可正常执行」。
- factors 列关键依据（≤7 条）；同类必须合并，不要一条通告一行：
  · 优先级：起降机场地面/导航 > 区域限制区、禁区、临时报告区、安保/无人机活动 > 航路与区域导航台失效。区域导航台（VOR/NDB/DME）失效、一般航段关闭属低影响，不写进 factors。
  · 若区域限制区/报告区标注「含起降场」，必须写进 factors，并点明覆盖哪个机场。
  · 按机场归堆，禁止交叉：先把起飞机场（ZGGG）的条目连续写完，再写落地机场（WMKK），不要出现 ZGGG→WMKK→ZGGG 的来回切换。
  · 每个机场的滑行道关闭必须单独占一条（如「WMKK 地面：滑行道关闭（L (F32-F34)、U3 (J04-J06)）」）；条数不足时先压缩 ZGGG 等其他条目，不得整段省略某机场的地面项。
  · 滑行道关闭合并为一行：「滑行道关闭（S1、N (T12-T13)、Q11 (Q-Q15)、V1 (T13 以北)、J43 (Q 以东)）」
  · 按机场分段：「WMKK：ILS 32L GP 不工作；地面：滑行道关闭（L (STAND F32-F34)、E (K-E1)）」
  · 导航设施合并：「LMN/POU/CEN VOR 失效，多条 SID/STAR 不可用」
  · 因导航台失效导致 SID/STAR 不可用时，必须保留跑道号与程序名，不得压成「导航台不工作」：「POU VOR/DME 失效，RWY01L/01R SID（SAREX-1/VIBOS-1）不可用」
  · LOW 项一律不要写进 factors（界面会按机场自动合并），只写 HIGH / MED / GND CHECK / CHECK TIME 的依据。
- actions 只写机组需要核对/确认的动作（≤3 条），不写放行决定。
- factors / actions 必须写成中文结论（如「POU/CEN VOR 失效，多条 SID/STAR 不可用」），禁止只列通告编号。可带 1–2 个关键编号辅助定位。
- headline / factors / actions 只能引用「覆盖目标时刻」或「影响窗口内」的天气变化组；TAF 原文或 taf_note 里落在窗口外（如明显早于落地时刻）的 TEMPO/PROB 组不得写入结论，也不得据此提高风险等级。

【输出 JSON 结构】
{
  "conclusion": {"risk": "HIGH|MED|LOW", "headline": "一句话", "factors": ["..."], "actions": ["..."]},
  "notam_judgments": [
    {"id": "A2923/26", "level": "HIGH|MED|GND CHECK|CHECK TIME|LOW", "summary": "中文精简判读"}
  ],
  "taf_note": "TAF 要点（可为空字符串）",
  "wx_note": "WX 要点（可为空字符串）",
  "notes": ["数据缺失/需人工核对等提示"]
}
notam_judgments 必须覆盖输入中的每一条通告（含 LOW），一条不漏；summary 全部用中文。"""

AGENT_SCOPE_PROMPT = """

【输出模式 B：仅修正（默认）】
上面的「输出 JSON 结构」在本模式下改为：
{
  "conclusion": {"risk": "HIGH|MED|LOW", "headline": "一句话", "factors": ["..."], "actions": ["..."]},
  "corrections": [
    {"id": "A2923/26", "level": "HIGH|MED|GND CHECK|CHECK TIME|LOW", "summary": "中文精简判读"}
  ],
  "taf_note": "TAF 要点",
  "wx_note": "WX 要点",
  "notes": ["提示"]
}
- 核心原则：**只有「等级需要改判」或「规则摘要无法覆盖」时才输出 correction**。如果你判定的 level 与输入中的参考等级相同，且该条属于常见固定模式（滑行道/跑道/停机位关闭、导航设施 U/S、塔吊等），一律不要输出。
- HIGH 必须全部列出（只有参考等级已是 HIGH 且摘要清楚时可不列）。
- MED / GND CHECK / CHECK TIME 只列需要改判、或复杂区段（BTN/INT/多段同时关闭）规则摘要表达不清的。
- 无法用固定规则归类的通告（TRIGGER NOTAM、AIP 修订、长清单等）需要给出中文摘要。
- 不要为凑数输出；corrections 可以为空数组，且**最多 12 条**（优先 HIGH、改判项与长尾，其余一律省略）。
- level 可省略（只补摘要时），summary 也可省略（只改等级时）。
- conclusion / taf_note / wx_note / notes 的要求与前面完全相同。"""


def _llm_cfg(payload):
    llm = payload.get('llm') if isinstance(payload, dict) else None
    llm = llm if isinstance(llm, dict) else {}
    base_url = (llm.get('base_url') or LLM_ENV_BASE).rstrip('/')
    no_think = llm.get('no_think')
    if no_think is None:
        # 魔搭渠道默认关闭思维链，避免混合推理模型 40s+ 延迟与输出截断
        no_think = LLM_ENV_NO_THINK or ('modelscope' in base_url)
    return {
        'base_url': base_url,
        'model': llm.get('model') or LLM_ENV_MODEL,
        'api_key': llm.get('api_key') or LLM_ENV_KEY,
        'no_think': bool(no_think),
    }

def llm_chat(messages, tools, cfg, timeout=120, temperature=0.1, response_format=None, max_tokens=None):
    body = {'model': cfg['model'], 'messages': messages, 'temperature': temperature}
    if max_tokens:
        body['max_tokens'] = max_tokens
    if response_format:
        body['response_format'] = response_format
    if cfg.get('no_think'):
        body['chat_template_kwargs'] = {'enable_thinking': False}
    if tools:
        body['tools'] = tools
        body['tool_choice'] = 'auto'
    req = urllib.request.Request(
        cfg['base_url'] + '/chat/completions',
        data=json.dumps(body, ensure_ascii=False).encode('utf-8'),
        headers={
            'Content-Type': 'application/json',
            'Authorization': 'Bearer ' + cfg['api_key'],
            'Accept': 'application/json',
        })
    try:
        with _build_opener().open(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode('utf-8', errors='replace'))
    except urllib.error.HTTPError as e:
        detail = ''
        try:
            detail = e.read().decode('utf-8', errors='replace')[:300]
        except Exception:
            pass
        raise RuntimeError(f'HTTP {e.code} {detail}')
    except Exception as e:
        raise RuntimeError(str(e)[:200])

def _agent_ctx(params):
    """计算航班信息与目标 UTC 时刻（与 build_brief 一致）。"""
    dep = norm_icao(params.get('dep'))
    arr = norm_icao(params.get('arr'))
    date = params.get('date', '')
    dep_time = params.get('dep_time', '')
    arr_time = params.get('arr_time', '')
    arr_date_in = (params.get('arr_date') or '').strip()
    is_overnight = int(arr_time) < int(dep_time)
    dep_dt = datetime.strptime(date, '%Y-%m-%d')
    if arr_date_in:
        arr_date = arr_date_in
    elif is_overnight:
        arr_date = (dep_dt + timedelta(days=1)).strftime('%Y-%m-%d')
    else:
        arr_date = date
    taf_utc_date, taf_h, taf_m = bjt_datetime_to_utc_date(date, arr_time, is_overnight)
    dep_taf_utc_date, dep_taf_h, dep_taf_m = bjt_datetime_to_utc_date(date, dep_time, False)
    return {
        'dep': dep, 'arr': arr, 'date': date, 'arr_date': arr_date,
        'dep_time': dep_time, 'arr_time': arr_time,
        'is_overnight': is_overnight,
        'dep_utc': (datetime.strptime(date, '%Y-%m-%d')
                    + timedelta(hours=int(dep_time[:2]), minutes=int(dep_time[2:4]))
                    - timedelta(hours=8)).strftime('%Y-%m-%d %H:%M UTC'),
        'arr_utc': (datetime.strptime(arr_date, '%Y-%m-%d')
                    + timedelta(hours=int(arr_time[:2]), minutes=int(arr_time[2:4]))
                    - timedelta(hours=8)).strftime('%Y-%m-%d %H:%M UTC'),
        'arr_taf_target': f'{taf_utc_date} {taf_h:02d}:{taf_m:02d} UTC',
        'dep_taf_target': f'{dep_taf_utc_date} {dep_taf_h:02d}:{dep_taf_m:02d} UTC',
        'arr_taf_args': (taf_utc_date, taf_h, taf_m),
        'dep_taf_args': (dep_taf_utc_date, dep_taf_h, dep_taf_m),
    }

def _agent_prefetch(ctx, skip=None):
    """并行预取起降机场 WX / TAF / NOTAM（与 build_brief 同源、共用缓存）。
    skip: 已有粘贴内容的项，跳过在线获取。"""
    skip = skip or set()
    dep, arr = ctx['dep'], ctx['arr']
    dep_h = int(ctx['dep_time'][:2])
    arr_h = int(ctx['arr_time'][:2])
    arr_h2 = arr_h + 1
    arr_date2 = ctx['arr_date']
    if arr_h2 >= 24:
        arr_h2 = 0
        arr_date2 = (datetime.strptime(ctx['arr_date'], '%Y-%m-%d') + timedelta(days=1)).strftime('%Y-%m-%d')
    jobs = {
        'dep_notam': (get_notams, (dep,)),
        'arr_notam': (get_notams, (arr,)),
        'dep_wx': (get_wx_cached, (dep, ctx['date'], dep_h)),
        'arr_wx': (get_wx_cached, (arr, ctx['arr_date'], arr_h)),
        'arr_wx2': (get_wx_cached, (arr, arr_date2, arr_h2)),
        'arr_taf': (get_taf_cached, (arr,) + tuple(ctx['arr_taf_args'])),
        'dep_taf': (get_taf_cached, (dep,) + tuple(ctx['dep_taf_args'])),
    }
    for _k in skip:
        jobs.pop(_k, None)
    out = {}
    with ThreadPoolExecutor(max_workers=7) as ex:
        futs = {k: ex.submit(fn, *args) for k, (fn, args) in jobs.items()}
        for k, f in futs.items():
            try:
                out[k] = f.result(timeout=40)
            except Exception:
                out[k] = None
    return out

def _agent_wx_line(label, w):
    if not w:
        return f'{label} 无数据'
    gust = f" 阵风{w.get('wind_gst')}m/s" if w.get('wind_gst') else ''
    return (f"{label} {w.get('time', '')} 风{w.get('wind_dir')}°/{w.get('wind_spd')}m/s{gust} "
            f"能见度{w.get('vis')}m {w.get('wx_name') or ''} "
            f"降水概率{w.get('pop')}% 降水{w.get('precip')}mm")

def _agent_taf_block(icao, t, target):
    if not t:
        return f'【TAF {icao}（目标 {target}）】无数据'
    if t.get('error'):
        return f'【TAF {icao}（目标 {target}）】{t.get("message") or t.get("error")}'
    win = ''
    try:
        dt = datetime.strptime(target, '%Y-%m-%d %H:%M UTC')
        s = dt - timedelta(hours=WX_WIN_BEFORE)
        e = dt + timedelta(hours=WX_WIN_AFTER)
        win = f'；影响窗口 {s:%m-%d %H:%M}~{e:%m-%d %H:%M} UTC'
    except Exception:
        pass
    lines = [f'【TAF {icao}（目标 {target}{win}）】来源 {t.get("source", "")} '
             f'ISSUE {t.get("issue", "")} VALID {t.get("valid", "")} 覆盖目标 {t.get("covers")}']
    tg = t.get('target_groups') or []
    if tg:
        lines.append('覆盖目标时刻的变化组：' + ' | '.join(str(g)[:300] for g in tg))
    ig = t.get('impact_groups') or []
    if ig:
        lines.append('影响窗口内的变化组：' + ' | '.join(str(g)[:300] for g in ig))
    if t.get('base'):
        lines.append('基础天气（TAF 原文）：' + str(t['base'])[:300])
    lines.append('原始报文：' + (t.get('raw') or '')[:600])
    return '\n'.join(lines)

def _agent_notam_block(label, icao, nd, fw=None):
    """返回 (文本, 实际送入模型的通告数)。通告先按航班时段过滤，窗口外的只给数量提示。"""
    if not isinstance(nd, dict):
        return f'【NOTAM {label} {icao}】无数据', 0
    active = nd.get('active') or []
    skipped = 0
    if fw and fw[0] is not None and fw[1] is not None:
        kept = []
        for n in active:
            if notam_overlaps_flight(n, fw[0], fw[1]):
                kept.append(n)
            else:
                skipped += 1
        active = kept
    warn = nd.get('source_warning') or ''
    # 飞行校验计划：只表示校验期间可能短时不可用，不是持续关闭/故障。
    # 不送入模型判读（避免被写成"跑道关闭/设备不工作"），由规则引擎在界面给出。
    fc = [n for n in active if n.get('flight_check')]
    if fc:
        active = [n for n in active if not n.get('flight_check')]
    head = f'【NOTAM {label} {icao}，本航班时段内 {len(active)} 条' + (f'；{warn}' if warn else '') + '】'
    rows = []
    ordered = sorted(active, key=lambda n: classify_notam(dict(n)) == 'LOW')
    for n in ordered[:AGENT_NOTAM_LIMIT]:
        desc = re.sub(r'\s+', ' ', n.get('desc') or '')[:AGENT_NOTAM_DESC]
        if n.get('schedule'):
            desc += f" [TIME: {n['schedule']}]"
        rows.append(f"{n.get('id', '')}|{classify_notam(dict(n))}|"
                    f"{(n.get('effective') or n.get('eff_from') or '')[:20]}"
                    f"~{(n.get('expires') or '')[:20]}|{desc}")
    sent = min(len(active), AGENT_NOTAM_LIMIT)
    if len(active) > AGENT_NOTAM_LIMIT:
        rows.append(f'（另有 {len(active) - AGENT_NOTAM_LIMIT} 条通告未列出，沿用规则引擎结果）')
    if skipped:
        if fw:
            win = f'{fw[0]:%m-%d %H:%M}~{fw[1]:%m-%d %H:%M} UTC'
        else:
            win = '航班时段'
        rows.append(f'（另有 {skipped} 条未过期通告不在本航班时段（{win}），已省略，无需判读）')
    if fc:
        rows.append(f'（另有 {len(fc)} 条飞行校验计划通告，仅表示校验期间可能短时不可用，'
                    f'不写入 notes/factors/conclusion，界面按规则引擎展示）')
    return head + '\n' + '\n'.join(rows), sent

def _agent_fir_notam_block(dep_nd, arr_nd, dep, arr, dep_win, arr_win):
    """区域(FIR)通告：把规则引擎已列为需关注的条目送入模型，避免区域通告无人判读。"""
    try:
        fds = collect_fir_notams(dep_nd, arr_nd, dep, arr, dep_win, arr_win)
    except Exception:
        return '', 0
    blocks, sent = [], 0
    for fd in fds or []:
        shown = []
        for k in ('high', 'med', 'gnd_check', 'check_time'):
            shown.extend(fd.get(k) or [])
        if not shown:
            continue
        rows = []
        for n in shown[:AGENT_NOTAM_LIMIT]:
            desc = re.sub(r'\s+', ' ', n.get('desc') or '')[:AGENT_NOTAM_DESC]
            if n.get('schedule'):
                desc += f" [TIME: {n['schedule']}]"
            rows.append(f"{n.get('id', '')}|{fd.get('fir', '')}"
                        f"|{n.get('cat') or 'MED'}|{desc}")
        blocks.append(f'【NOTAM 区域 {fd.get("fir", "")} FIR（已按航段筛选，{len(shown)} 条需判读）】\n'
                      + '\n'.join(rows))
        sent += min(len(shown), AGENT_NOTAM_LIMIT)
    return '\n'.join(blocks), sent

def _agent_manual_block(text, dep, arr):
    """把粘贴的通告结构化后送模型：避免按 2 万字硬截断把后半段机场通告整段丢掉。"""
    try:
        parsed, unrec, _fmt = parse_manual_notams(text)
    except Exception:
        parsed, unrec = {}, []
    rows = []
    for icao in (dep, arr):
        for n in (parsed.get(icao) or [])[:AGENT_NOTAM_LIMIT]:
            desc = re.sub(r'\s+', ' ', n.get('desc') or '')[:AGENT_NOTAM_DESC]
            rows.append(f"{n.get('id', '')}|{icao}|{classify_notam(dict(n))}|{desc}")
    if not rows:
        return text[:20000]
    if unrec:
        rows.append(f'（另有 {len(unrec)} 段粘贴文本未识别，未送入判读）')
    return '\n'.join(rows)

def _repair_json(t):
    """尽力修复被 max_tokens 截断的 JSON（补全字符串与括号）。"""
    stack, in_str, esc = [], False, False
    for ch in t:
        if in_str:
            if esc:
                esc = False
            elif ch == '\\':
                esc = True
            elif ch == '"':
                in_str = False
        else:
            if ch == '"':
                in_str = True
            elif ch in '{[':
                stack.append(ch)
            elif ch in '}]':
                if stack:
                    stack.pop()
    s = t
    if in_str:
        if s.endswith('\\'):
            s = s[:-1]
        s += '"'
    s = s.rstrip()
    if s.endswith(','):
        s = s[:-1]
    # 截断在 key/value 中间时，去掉最后一个不完整的成员
    while True:
        try:
            json.loads(s + ''.join('}' if c == '{' else ']' for c in reversed(stack)))
            break
        except Exception:
            cut = max(s.rfind(','), s.rfind('{'), s.rfind('['))
            if cut < 0:
                return None
            s = s[:cut].rstrip()
            # 重新计算栈
            stack, in_str, esc = [], False, False
            for ch in s:
                if in_str:
                    if esc:
                        esc = False
                    elif ch == '\\':
                        esc = True
                    elif ch == '"':
                        in_str = False
                else:
                    if ch == '"':
                        in_str = True
                    elif ch in '{[':
                        stack.append(ch)
                    elif ch in '}]':
                        if stack:
                            stack.pop()
    return s + ''.join('}' if c == '{' else ']' for c in reversed(stack))

def _extract_json(text):
    if not text:
        return None
    t = text.strip()
    t = re.sub(r'^```(?:json)?\s*', '', t)
    t = re.sub(r'\s*```$', '', t)
    try:
        return json.loads(t)
    except Exception:
        pass
    i, j = t.find('{'), t.rfind('}')
    if i >= 0 and j > i:
        try:
            return json.loads(t[i:j + 1])
        except Exception:
            pass
    if i >= 0:
        fixed = _repair_json(t[i:])
        if fixed:
            try:
                return json.loads(fixed)
            except Exception:
                return None
    return None

def run_agent(params, cfg):
    """单次往返：服务器并行预取数据 → 一次 LLM 调用输出结构化判读。"""
    ctx = _agent_ctx(params)
    t0 = time.time()
    # 已有粘贴内容的机场不再在线获取
    _mn, _, _ = parse_manual_notams(params.get('manual_notam') or '')
    _mt = (params.get('manual_taf') or '').strip()
    skip = set()
    if _mn.get(ctx['dep']):
        skip.add('dep_notam')
    if _mn.get(ctx['arr']):
        skip.add('arr_notam')
    if _mt and extract_taf_for(_mt, ctx['dep']):
        skip.add('dep_taf')
    if _mt and extract_taf_for(_mt, ctx['arr']):
        skip.add('arr_taf')
    data = _agent_prefetch(ctx, skip)
    prefetch_ms = int((time.time() - t0) * 1000)

    dep, arr = ctx['dep'], ctx['arr']
    parts = [
        '<DATA>',
        f"【航班】{dep} {ctx['date']} {ctx['dep_time']} BJT → "
        f"{arr} {ctx['arr_date']} {ctx['arr_time']} BJT；机型 C 类（翼展 <36m）",
        "所有时间一律用北京时间（BJT）表述；DATA 中标注 UTC 的时间需 +8 小时后换算为 BJT，不要输出 UTC 字样",
        f"（UTC 参考）起飞 {ctx['dep_utc']}；落地 {ctx['arr_utc']}",
        _agent_wx_line(f'【WX {dep} 起飞时段】', data.get('dep_wx')),
        _agent_wx_line(f'【WX {arr} 落地时段】', data.get('arr_wx')),
    ]
    if data.get('arr_wx2'):
        parts.append(_agent_wx_line(f'【WX {arr} 落地后1H】', data.get('arr_wx2')))
    if 'arr_taf' not in skip:
        parts.append(_agent_taf_block(arr, data.get('arr_taf'), ctx['arr_taf_target']))
    if dep != arr and 'dep_taf' not in skip:
        parts.append(_agent_taf_block(dep, data.get('dep_taf'), ctx['dep_taf_target']))

    def _agent_win(dt_str):
        dt = datetime.strptime(dt_str, '%Y-%m-%d %H:%M UTC').replace(tzinfo=timezone.utc)
        return dt - timedelta(hours=NOTAM_WIN_BEFORE), dt + timedelta(hours=NOTAM_WIN_AFTER)

    dep_win = _agent_win(ctx['dep_utc'])
    arr_win = _agent_win(ctx['arr_utc'])
    dep_block, dep_sent = (('', 0) if 'dep_notam' in skip
                           else _agent_notam_block('起飞机场', dep, data.get('dep_notam'), dep_win))
    arr_block, arr_sent = (('', 0) if 'arr_notam' in skip
                           else _agent_notam_block('落地机场', arr, data.get('arr_notam'), arr_win))
    if dep_block:
        parts.append(dep_block)
    if arr_block:
        parts.append(arr_block)
    fir_block, fir_sent = ('', 0)
    if not re.search(r'情报区[:：]\s*[A-Z]{4}', params.get('manual_notam') or ''):
        fir_block, fir_sent = _agent_fir_notam_block(
            data.get('dep_notam'), data.get('arr_notam'), dep, arr, dep_win, arr_win)
    if fir_block:
        parts.append(fir_block)
    parts.append('</DATA>')
    user = '\n'.join(parts)

    manual_taf = (params.get('manual_taf') or '').strip()
    manual_notam = (params.get('manual_notam') or '').strip()
    if manual_taf:
        picks = []
        for ic in dict.fromkeys([dep, arr]):
            t = extract_taf_for(manual_taf, ic)
            if t:
                picks.append(t)
        user += '\n\n【用户粘贴的 TAF 报文（以此为准）】\n' + \
                ('\n'.join(picks) if picks else manual_taf[:6000])
    if manual_notam:
        user += '\n\n【用户粘贴的 NOTAM（优先采用，同号覆盖）】\n' + \
                _agent_manual_block(manual_notam, dep, arr)
    user += '\n\n请按规则判读，只输出 JSON。'

    scope = 'full' if str(params.get('ai_scope') or '').lower() in ('full', 'a') else 'override'
    system = AGENT_SYSTEM_PROMPT if scope == 'full' else AGENT_SYSTEM_PROMPT + AGENT_SCOPE_PROMPT
    messages = [
        {'role': 'system', 'content': system},
        {'role': 'user', 'content': user},
    ]
    t1 = time.time()
    mt = 6000 if scope == 'full' else 4000
    try:
        resp = llm_chat(messages, None, cfg, timeout=180, temperature=0,
                        response_format={'type': 'json_object'}, max_tokens=mt)
    except RuntimeError as e:
        # 兼容端点可能不支持 response_format → 去掉后重试一次
        if 'HTTP 400' in str(e) or 'HTTP 422' in str(e):
            resp = llm_chat(messages, None, cfg, timeout=180, temperature=0, max_tokens=mt)
        else:
            raise
    llm_ms = int((time.time() - t1) * 1000)

    u = resp.get('usage') or {}
    usage = {'prompt_tokens': int(u.get('prompt_tokens') or 0),
             'completion_tokens': int(u.get('completion_tokens') or 0)}
    choices = resp.get('choices') or []
    if not choices:
        raise RuntimeError('模型无返回')
    msg = choices[0].get('message') or {}
    ai = _extract_json(msg.get('content') or '')
    if not isinstance(ai, dict):
        raise RuntimeError('AI 输出不是有效 JSON：' + (msg.get('content') or '')[:120])

    if scope == 'override':
        corr = ai.get('corrections')
        if not isinstance(corr, list):
            corr = ai.get('notam_judgments') if isinstance(ai.get('notam_judgments'), list) else []
        ai['corrections'] = corr
        ai['notam_judgments'] = corr
    else:
        js = ai.get('notam_judgments')
        ai['notam_judgments'] = js if isinstance(js, list) else []

    meta = {'prefetch_ms': prefetch_ms, 'llm_ms': llm_ms,
            'notam_count': dep_sent + arr_sent + fir_sent,
            'prompt_chars': len(user), 'scope': scope,
            'corrections': len(ai.get('notam_judgments') or [])}
    return ai, meta, usage

_LEVEL_ALIASES = {
    'HIGH': 'HIGH', 'MED': 'MED', 'MEDIUM': 'MED',
    'GND CHECK': 'GND CHECK', 'GNDCHECK': 'GND CHECK',
    'CHECK TIME': 'CHECK TIME', 'CHECKTIME': 'CHECK TIME',
    'LOW': 'LOW',
}

def _norm_level(v):
    if not v:
        return None
    s = re.sub(r'[\s_]+', ' ', str(v).strip().upper())
    return _LEVEL_ALIASES.get(s) or _LEVEL_ALIASES.get(s.replace(' ', '')) or None

def _cn_summary(s):
    """把模型摘要里残留的英文缩写统一成中文，保证界面只出现中文表述。"""
    s = str(s).strip()
    s = re.sub(r'\bTWY\s+', '滑行道', s)
    s = re.sub(r'\bRWY\s*', '跑道', s)
    s = re.sub(r'\bINT\s+', '交叉口', s)
    s = re.sub(r'\bBTN\s+', '之间', s)
    s = re.sub(r'\bCLSD\b', '关闭', s)
    return s

def _enforce_level_rules(desc, lvl, notam=None):
    """AI 判读落桶前，用硬规则兜底，避免模型把“关闭/灯光/导航失效”判低或判串。
    只做向上修正，不会把 HIGH 降级。"""
    d = desc or ''
    if not lvl:
        return lvl
    # 障碍物/障碍灯/钻井平台：本身不参与风险摘要；只有明确影响起飞标准/程序时才升级
    if re.search(r'\bRIG\b|\bPLATFORM\b|(?:TOWER|OBST(?:ACLE)?)\s+LGT|\bCRANE\b|WIND\s*TURBINE', d, re.I):
        if not re.search(r'TAKE-?OFF\s+MINIMUMS|PROCEDURE\s+AFFECTED|飞行程序', d, re.I):
            return 'LOW'
    # 活动区（烟花/无人机）按到本场距离兜底：近距离不得判低
    term = (notam or {}).get('term_nm')
    if term is not None and term <= 30:
        if re.search(r'FIREWORK|MODEL\s+ROCKET|LASERS?\b|SEARCHLIGHT', d, re.I) or \
           re.search(r'UNMANNED\s+(?:ACFT|AIRCRAFT)|\bUAS\b|\bUAV\b|\bDRONE\b|UA\s+OPS|REMOTELY\s+PILOTED|\bRPAS\b', d, re.I):
            return 'MED' if lvl in ('LOW', 'GND CHECK') else lvl
    # 地面标志磨损/擦除属地面滑行注意项
    if re.search(r'MARKING|\bMARK\b|SIGN', d, re.I) and \
       re.search(r'ERASED|FADED|OBSCURED|WORN|MISSING', d, re.I) and lvl == 'LOW':
        return 'GND CHECK'
    # FAA 设施不符合标准（等待位置标志/跑道保护灯 NOT STD）
    if re.search(r'\bNOT\s+(?:TO\s+)?STD(?:ANDARD)?\b', d, re.I) and \
       re.search(r'HLDG|HOLDING|GUARD\s+LGT|SIGN|MARKING|\bLGT\b', d, re.I) and lvl == 'LOW':
        return 'GND CHECK'
    # ATS 航段不可用/改航、RNAV(RNP) 进近程序修订不得判低
    if re.search(r'SEGMENT\s+[A-Z0-9]+-[A-Z0-9]+\s+OF\s+ATS\s+RTE|'
                 r'ATS\s+RTE\s+[A-Z]\d{1,3}[A-Z]?[\s\S]{0,40}?NOT\s+AVBL', d, re.I) and lvl in ('LOW', 'GND CHECK'):
        return 'MED'
    if re.search(r'(?:VOR|ILS|LOC|RNAV|RNP|GLS)\s*(?:\([^)]*\))?\s*(?:[A-Z]\s*)?RWY\s*\d', d, re.I) and \
       re.search(r'\bDA\s*\d+|\bHAT\s*\d+|ORIG-|AMDT', d, re.I) and lvl in ('LOW', 'GND CHECK'):
        return 'MED'
    light_off = bool(re.search(r'\bLGT\b|\bLIGHTS?\b|LIGHTING|灯', d, re.I)
                     and re.search(r'CLSD|CLOSED|U/S|UNSERVICEABLE|UNSVC|OUT OF SERVICE|不工作|关闭|停用|不可用', d, re.I)
                     and not re.search(r'OBST\s*LGT|障碍灯', d, re.I))
    if light_off:
        if re.search(r'\b(?:RWY|RUNWAY)|跑道', d, re.I):
            return 'MED' if lvl == 'LOW' else lvl          # 跑道灯光不可用 ≥ MED
        if lvl in ('MED', 'LOW'):
            return 'GND CHECK'                              # 滑行道灯光关闭 = 非关闭类限制
        return lvl
    rwy_cls = bool(re.search(r'\b(?:RWY|RUNWAY)[^\n]{0,30}?(?:CLSD|CLOSED|关闭)', d, re.I))
    twy_cls = bool(re.search(r'(?:\b(?:TWY|TXL)|滑行道)[^\n]{0,60}?(?:CLSD|CLOSED|关闭)', d, re.I))
    if (rwy_cls or twy_cls) and lvl in ('LOW', 'GND CHECK'):
        return 'MED'                                        # 关闭类一律 MED（含区段/部分关闭）
    nav_u_s = bool(re.search(r'\b(?:ILS|LOC|DME|VOR|NDB|LDA)\b|\bGP\b|GLIDE\s*(?:PATH|SLOPE)|下滑', d, re.I)
                   and re.search(r'U/S|UNSERVICEABLE|UNSVC|OUT OF SERVICE|NOT AVBL|NOT AVAILABLE|'
                                 r'ON TEST|DO NOT USE|不提供使用|停用|不工作|测试|禁止使用',
                                 d, re.I))
    if nav_u_s:
        # 导航设备（ILS/VOR/DME）失效最高 MED：现实机场普遍可用 RNP/VOR 进近，
        # 即使写"ALL ILS / ONLY RUNWAY"也不构成 HIGH；但同一通告另有跑道关闭时保留 AI 的 HIGH
        rwy_shut = bool(re.search(
            r'\b(?:RWY|RUNWAY)[^\n]{0,30}?(?:CLSD|CLOSED|关闭)|跑道[^\n]{0,12}?(?:关闭|CLSD)',
            d, re.I))
        if lvl == 'HIGH' and not rwy_shut:
            return 'MED'
        if lvl == 'LOW':
            return 'MED'
    # 国内常见英文通告：HUD/RWSL/指点标/进近程序/限制区不得判低
    if re.search(r'HUD\s+SPECIAL\s+CAT[\s\S]{0,50}\bU/S\b|\bRWSL\b[\s\S]{0,30}U/S|'
                 r'RWY\s*[\dLRC/]+\s+(?:MM|OM|IM)\s+U/S|'
                 r'INSTRUMENT\s+APPROACH\s+PROCEDURE\s+(?:NOT\s+AUTHORIZED|CHANGED)',
                 d, re.I) and lvl in ('LOW', 'GND CHECK'):
        return 'MED'
    if re.search(r'RESTRICTION\s+AREA[\s\S]{0,80}?ACTIVE', d, re.I) and lvl in ('LOW', 'GND CHECK'):
        return 'MED'
    if re.search(r'SNOWTAM|ADD\s+NEW\s+GROUND\s+MA[RK]+INGS?|'
                 r'NEWLY-?CONSTRUCTED\s+TWYS?[\s\S]{0,80}?NOT\s+PUT\s+INTO\s+USE|'
                 r'ADD\s+NEW\s+LGTS\s+ON\s+RAPID\s+EXIT|'
                 r'FORBIDDEN\s+ENTER/EXIT\s+PARKING\s+STAND|PRKG\s+STAND[\s\S]{0,80}?WITHDRAWN|'
                 r'ENTER\s+OR\s+EXIT\s+FOR\s+PARKING\s+STAND|EXIT\s+FOR\s+PRKG\s+STAND|'
                 r'APRON\s+AND\s+TWY\s+SURFACE\s+WET\s+AND\s+SLIPPERY', d, re.I) and lvl == 'LOW':
        return 'GND CHECK'
    return lvl

def apply_ai_judgments(brief, judgments):
    """把 AI 判读结果写回通告并重新分桶。未列出的通告保持规则引擎结果。"""
    jmap = {}
    for j in judgments or []:
        if isinstance(j, dict) and j.get('id'):
            jmap[str(j['id']).strip().upper()] = j
    for key in ('dep_notam', 'arr_notam'):
        nd = brief.get(key)
        if not isinstance(nd, dict):
            continue
        for n in nd.get('active', []):
            j = jmap.get(str(n.get('id') or '').strip().upper())
            if not j:
                continue
            lvl = _norm_level(j.get('level'))
            if lvl:
                lvl = _enforce_level_rules(n.get('desc') or '', lvl, n)
                n['ai_level'] = lvl
            if j.get('summary'):
                s = _cn_summary(j['summary'])
                # 只接受中文摘要；纯英文（模型照抄原文）直接丢弃，前端回退规则中文摘要
                if re.search(r'[\u4e00-\u9fff]', s):
                    n['ai_summary'] = s
        buckets = {'HIGH': [], 'MED': [], 'GND CHECK': [], 'CHECK TIME': [], 'LOW': []}
        folded = []
        for n in nd.get('active', []):
            lvl = n.get('ai_level') or n.get('cat') or 'LOW'
            if n.get('timeIrrelevant'):
                folded.append(n)   # 不在本次航班时段 → 一律折叠，与 AI 给的等级无关
                continue
            buckets.get(lvl, buckets['LOW']).append(n)
        rebuilt = dict(nd)
        rebuilt['high'] = buckets['HIGH']
        rebuilt['med'] = buckets['MED']
        rebuilt['gnd_check'] = buckets['GND CHECK']
        rebuilt['check_time'] = buckets['CHECK TIME']
        rebuilt['low'] = buckets['LOW']
        rebuilt['folded'] = folded
        brief[key] = rebuilt
    # 区域(FIR)通告：同样写回 AI 判读并重新分桶（低影响仍不展示）
    for fd in brief.get('fir_notams') or []:
        if not isinstance(fd, dict):
            continue
        active = fd.get('active') or []
        for n in active:
            j = jmap.get(str(n.get('id') or '').strip().upper())
            if not j:
                continue
            lvl = _norm_level(j.get('level'))
            if lvl:
                n['ai_level'] = _enforce_level_rules(n.get('desc') or '', lvl, n)
            if j.get('summary'):
                s = _cn_summary(j['summary'])
                if re.search(r'[\u4e00-\u9fff]', s):
                    n['ai_summary'] = s
        buckets = {'HIGH': [], 'MED': [], 'GND CHECK': [], 'CHECK TIME': [], 'LOW': []}
        folded = []
        for n in active:
            # 时段(D)与本航班窗口不相交 → 只进折叠区，不进 MED/low，也不进风险摘要
            if n.get('timeIrrelevant'):
                folded.append(n)
                continue
            lvl = n.get('ai_level') or n.get('cat') or 'MED'
            buckets.get(lvl, buckets['MED']).append(n)
        fd['high'] = buckets['HIGH']
        fd['med'] = buckets['MED']
        fd['gnd_check'] = buckets['GND CHECK']
        fd['check_time'] = buckets['CHECK TIME']
        fd['low'] = buckets['LOW']
        fd['folded'] = folded
        shown = sum(len(buckets[k]) for k in ('HIGH', 'MED', 'GND CHECK', 'CHECK TIME'))
        fd['hidden_low'] = len(buckets['LOW'])

def _low_fallback_summary(desc):
    """无 AI 摘要时的 LOW 兜底分类（仅覆盖常见且易误判的类别）。"""
    d = (desc or '').upper()
    if re.search(r'NEW\s+RWY', d) and re.search(r'NOT\s+IN\s+USE|NOT\s+IN\s+SERVICE', d):
        m = re.search(r'NEW\s+RWY\s*([\dLRC/]+)', d)
        return f'新跑道 {m.group(1)} 未启用，起降注意' if m else '新跑道未启用，起降注意'
    if re.search(r'HOT\s+TAXI|WARM-?UP|DE-?ICING|ANTI-?ICING', d):
        return '热滑/暖机/除冰作业需提前告知管制'
    if re.search(r'RAPID\s+EXIT|FULLY\s+VACATE', d):
        return '落地后经快速脱离道尽快脱离跑道'
    if re.search(r'\bLVP\b', d) and re.search(r'CHANGED\s+TO', d):
        m = re.search(r"CHANGED\s+TO\s*'([^']+)'", d)
        if m:
            return 'LVP 适用跑道改为 ' + m.group(1).replace('RWY', '').replace(',', '/')
    if re.search(r'OBST\s*LGT\s*(?:U/S|UNSERVICEABLE|OUT OF SERVICE)', d):
        return '障碍灯不工作'
    if re.search(r'FIREWORK|LASERS?\b|SEARCHLIGHT', d, re.I):
        _, r_txt = _area_radius(desc)
        _, h_txt = _area_height(desc)
        bits = [f'半径{r_txt}'] if r_txt else []
        if h_txt:
            bits.append(f'高{h_txt}')
        return '烟花活动' + (f'（{"，".join(bits)}）' if bits else '')
    if re.search(r'UNMANNED\s+(?:ACFT|AIRCRAFT)|BEYOND\s+VISUAL\s+LINE\s+OF\s+SIGHT|\bUAS\b|\bUAV\b|\bDRONE\b|UA\s+ACT', d):
        if re.search(r'BEYOND\s+VISUAL\s+LINE\s+OF\s+SIGHT|\bBVLOS\b', d):
            return '无人机活动（超视距）'
        _, r_txt = _area_radius(desc)
        wt = re.search(r'\bWT\s*[:：]\s*([\d.]+\s*KG)\b', d)
        num = re.search(r'\bNUMBER\s*[:：]\s*(\d+)', d)
        bits = [f'半径{r_txt}'] if r_txt else []
        extra = '/'.join(x for x in (f'{num.group(1)}架' if num else '',
                                     wt.group(1).replace(' ', '').lower() if wt else '') if x)
        if extra:
            bits.append(extra)
        return '无人机活动' + (f'（{"，".join(bits)}）' if bits else '')
    if re.search(r'\bRIG\b|\bPLATFORM\b', d) and re.search(r'FLAGGED|\bLGTD\b|LIGHTED', d):
        hm = re.search(r'(\d+)\s*FT\s*\(\s*(\d+)\s*FT\s+AGL', d)
        return '钻井平台障碍物' + (f'（高{hm.group(1)}ft/{hm.group(2)}ft AGL，已设标志和灯光）' if hm else '')
    if re.search(r'RWY\s+INCURSION\s+WARNING', d):
        return '跑道侵入警告系统暂停（维护）'
    if 'VISUAL-DOCKING-GUIDANCE-SYSTEM' in d:
        m = re.search(r'SPOT\s+(\d+)(?:\s+(?:THRU|TO)\s+(\d+))?', d)
        spots = f'{m.group(1)}–{m.group(2)} 号机位' if m and m.group(2) else (f'{m.group(1)} 号机位' if m else '机位')
        return f'{spots} TSAT 显示不可用（VDGS 故障）' if 'TSAT' in d else f'{spots} VDGS 不可用'
    if re.search(r'(?:^|\s)\d{1,2}[.)]\s*TWY', d) and re.search(r'\bCLSD\b|\bCLOSED\b', d):
        return '滑行道多段关闭（施工/维护）'
    if re.search(r'WIP\b', d) and re.search(r'FLW\s+AREA|FOLLOWING\s+AREA', d):
        rwys = []
        for r in re.findall(r'\bRWY\s*(\d{1,2}[RLC]?)', d):
            if r not in rwys:
                rwys.append(r)
        n = len(re.findall(r'(?:^|\s)\d{1,2}[.)]\s', d))
        return f'施工区域（RWY {"/".join(rwys)} 周边 {n} 处）' if rwys else f'施工区域（{n} 处）'
    if re.search(r'MOVING\s+(?:TEMPO\s+)?OBSTACLE|(?:TEMPO\s+)?MOVING\s+OBSTACLE', d):
        lgt = '红闪灯' if re.search(r'RED\s+FLASHING\s+LGT', d) else ('白闪灯' if re.search(r'WHITE\s+FLASHING\s+LGT', d) else '')
        return f'新增移动临时障碍物（{lgt}）' if lgt else '新增移动临时障碍物'
    m = re.search(r'(?:PARKING|PRKG|ACFT|AIRCRAFT)\s+STAND\s*(?:NR\.?\s*)?([\w,/-]+)', d)
    if m and re.search(r'\bCLSD\b|\bCLOSED\b', d):
        return f'停机位 {m.group(1)} 关闭'
    if re.search(r'ADD\s+NEW\s+TEMPO\s+OBST', d):
        r = re.search(r'RADIUS\s+OF\s+(\d+)\s*KM', d)
        return f'半径{r.group(1)}KM内临时障碍物' if r else '临时障碍物'
    wm = re.search(r'WINGSPAN\s+(?:LESS THAN|NOT MORE THAN|MAX(?:IMUM)?)\s*(\d+)\s*M', d)
    if wm:
        return f'仅翼展<{wm.group(1)}M 可用'
    return ''


def _low_lines(brief):
    """把 LOW 项按机场合并成结论依据（障碍灯/塔吊/机位写处数）。"""
    out = []
    for key, icao in (('dep_notam', brief.get('dep')), ('arr_notam', brief.get('arr'))):
        if not icao:
            continue
        items = (brief.get(key) or {}).get('low') or []
        crane = stands = obst_lgt = 0
        heights, others = [], []
        for n in items:
            d = n.get('desc') or ''
            s = (n.get('ai_summary') or '').strip() or _low_fallback_summary(d)
            if '障碍灯' in s or re.search(r'OBST\s*LGT\s*(?:U/S|UNSERVICEABLE|OUT OF SERVICE)', d, re.I):
                obst_lgt += 1
            elif re.search(r'(塔吊|吊车|起重机)', s) or re.search(r'\bCRANE\b', d, re.I):
                crane += 1
                h = re.findall(r'(\d{2,3})\s*m', s) or re.findall(r'MAX HGT[^0-9]*(\d{2,3})\s*M', d, re.I)
                heights += h
            elif re.search(r'停机位.*(关闭|CLSD|不可用|暂停)', s):
                stands += 1
            elif s and s not in others:
                others.append(s)
        parts = []
        if obst_lgt:
            parts.append(f'{obst_lgt} 处障碍灯不工作')
        if crane:
            hh = ''
            if heights:
                nums = sorted(set(int(x) for x in heights))
                hh = f'（{nums[0]}' + (f'–{nums[-1]}' if len(nums) > 1 else '') + 'm）'
            parts.append(f'{crane} 处塔吊障碍物{hh}')
        if stands:
            parts.append(f'{stands} 处停机位关闭')
        merged, aip = [], {}
        for s in others:
            m = re.match(r'(AIP[^：]*[：:])', s)
            if m:
                k, tail = m.group(1), s[len(m.group(1)):].strip()
                if k in aip:
                    if tail not in aip[k]:
                        aip[k].append(tail)
                else:
                    aip[k] = [tail]
                    merged.append(k)
            elif s not in merged:
                merged.append(s)
        for it in merged:
            parts.append(it + '、'.join(aip[it]) if it in aip else it)
        parts = parts[:6]
        if parts:
            out.append(f'{icao}：' + '；'.join(parts))
    return out

def agent_brief(params):
    """AI 智能体模式：先由模型取数判读，再用同一份数据构建展示结构。"""
    if not (params.get('dep') and params.get('arr') and params.get('date')):
        return {'error': '缺少参数'}, 400
    cfg = _llm_cfg(params)
    if not cfg['api_key']:
        return {'error': 'AI 未配置：请在网页设置里填 API Key，或把 Key 写入 llm_key.txt，或设置环境变量 LLM_API_KEY',
                'code': 'AI_NOT_CONFIGURED'}, 400
    t0 = time.time()
    try:
        ai, meta, usage = run_agent(params, cfg)
    except Exception as e:
        return {'error': f'AI 判读失败: {str(e)[:200]}', 'code': 'AI_FAILED'}, 502

    brief, code = build_brief(params)
    if code != 200:
        return brief, code
    apply_ai_judgments(brief, ai.get('notam_judgments') or [])
    # 结论只输出风险等级 HIGH/MED/LOW；兼容模型回退到 GO/NOGO/MONITOR 的旧写法
    concl = ai.get('conclusion') if isinstance(ai.get('conclusion'), dict) else {}
    ai['conclusion'] = concl
    raw_risk = str(concl.get('risk') or '').upper().replace('-', '').replace(' ', '')
    risk_map = {'HIGH': 'HIGH', 'NOGO': 'HIGH', 'MED': 'MED', 'MEDIUM': 'MED',
                'MONITOR': 'MED', 'LOW': 'LOW', 'GO': 'LOW'}
    risk = risk_map.get(raw_risk, 'MED')
    if raw_risk in ('NOGO', 'HIGH'):
        high_cnt = (len((brief.get('dep_notam') or {}).get('high') or [])
                    + len((brief.get('arr_notam') or {}).get('high') or []))
        if high_cnt == 0 and raw_risk == 'NOGO':
            risk = 'MED'
            notes = list(ai.get('notes') or [])
            notes.append('模型给出 NOGO 但无 HIGH 项，已按规则调整为 MED')
            ai['notes'] = notes
    concl['risk'] = risk
    low_lines = _low_lines(brief)
    if low_lines:
        fs = concl.get('factors')
        fs = [str(x) for x in fs] if isinstance(fs, list) else []
        fs = [x for x in fs if '低影响' not in x]
        if len(fs) > 5:
            fs = fs[:5]
        fs += low_lines
        concl['factors'] = fs[:7]
    # WX 实际已获取时，剔除模型误报的「WX 数据缺失」提示
    if brief.get('dep_wx') and brief.get('arr_wx'):
        ns = ai.get('notes')
        if isinstance(ns, list):
            ai['notes'] = [
                n for n in ns
                if not (re.search(r'WX|天气|实况', n) and any(w in n for w in _WX_MISSING_WORDS))
            ]
        # wx_note 同样可能误报缺失 → 用实际观测值重建
        if any(w in (ai.get('wx_note') or '') for w in _WX_MISSING_WORDS):
            def _wx_part(icao, phase, w):
                if not w:
                    return ''
                bits = []
                if w.get('vis'):
                    bits.append(f'能见度{w["vis"]}m')
                if w.get('wx_name'):
                    bits.append(str(w['wx_name']))
                if w.get('wind_dir') is not None and w.get('wind_spd') is not None:
                    bits.append(f'风{w["wind_dir"]}°/{w["wind_spd"]}mps')
                if w.get('pop') is not None:
                    bits.append(f'降水概率{w["pop"]}%')
                return f'{icao} {phase}时段' + '、'.join(bits)
            ai['wx_note'] = '；'.join(x for x in [
                _wx_part(brief.get('dep'), '起飞', brief.get('dep_wx')),
                _wx_part(brief.get('arr'), '落地', brief.get('arr_wx')),
            ] if x) + '。'
    # TAF 变化组落在窗口外时，不允许写入结论/依据/动作（模型常照抄 TAF 原文）
    _ti = {}
    for _key, _icao in (('dep_taf', brief.get('dep')), ('taf', brief.get('arr'))):
        _t = brief.get(_key) or {}
        if not _t or _t.get('error'):
            continue
        _rel = list(_t.get('target_groups') or []) + list(_t.get('impact_groups') or [])
        _gs = parse_taf_groups(_t.get('raw') or '')
        _all = _gs['TEMPO'] + _gs['BECMG'] + _gs['FM'] + _gs['PROB']
        _tokens = set()
        for _g in _all:
            if _g not in _rel:
                _tokens.update(re.findall(r'\d{4}/\d{4}', _g))
        _ti[_icao] = {'zero': len(_rel) == 0, 'tokens': _tokens,
                      'notarget': len(_t.get('target_groups') or []) == 0,
                      'impact': len(_t.get('impact_groups') or []) > 0}

    def _bad_face(s):
        if brief.get('dep_wx') and brief.get('arr_wx') and any(w in s for w in _WX_MISSING_WORDS) and re.search(r'WX|天气|实况', s):
            return True
        for _icao, _x in _ti.items():
            if any(tok in s for tok in _x['tokens']):
                return True
            if _x['zero'] and _icao in s and re.search(r'TEMPO|PROB\d|雷雨|TSRA|CB', s, re.I):
                return True
            # 变化组不覆盖目标时刻（只在前后窗口内），不得写成"落地/起飞时段"
            if _x['notarget'] and _x['impact'] and _icao in s \
               and re.search(r'(落地|起飞)时段', s) and re.search(r'TEMPO|PROB\d|雷雨|TSRA|CB', s, re.I):
                return True
        return False

    fs = concl.get('factors')
    if isinstance(fs, list):
        concl['factors'] = [f for f in fs if not _bad_face(str(f))]
    hl = concl.get('headline')
    if isinstance(hl, str) and hl:
        kept = [c for c in re.split(r'[；;]', hl) if c.strip() and not _bad_face(c)]
        if kept:
            concl['headline'] = '；'.join(kept)
        else:
            # 天气句被剔除后，用已保留的其它风险项兜底，避免只剩"无显著天气影响"
            _alt = [str(f) for f in (concl.get('factors') or []) if not _bad_face(str(f))][:2]
            concl['headline'] = '；'.join(_alt) if _alt else '无显著天气影响'
    acts = concl.get('actions')
    if isinstance(acts, list):
        concl['actions'] = [a for a in acts if not _bad_face(str(a))]

    # AI 的 WX 要点同样做时间一致性过滤；全部被剔除时用规则重建（避免把窗口外 TEMPO 写成"落地时段"）
    def _rule_wx_note():
        outs = []
        pairs = (('dep_taf', brief.get('dep'), '起飞', 'dep_wx'),
                 ('taf', brief.get('arr'), '落地', 'arr_wx'))
        for _key, _icao, _phase, _wkey in pairs:
            _t = brief.get(_key) or {}
            if _t and _t.get('covers'):
                _base = str(_t.get('base') or '').strip()
                _tg = _t.get('target_groups') or []
                _ig = _t.get('impact_groups') or []
                if _tg:
                    outs.append(f"{_icao} {_phase}：覆盖时刻 " + '、'.join(str(g)[:60] for g in _tg))
                elif _ig:
                    outs.append(f"{_icao} {_phase}：变化组在影响窗口内但不覆盖{_phase}时刻（"
                                + '、'.join(str(g)[:60] for g in _ig) + '）')
                else:
                    outs.append(f"{_icao} {_phase}：无 TEMPO/PROB 影响（基报 {_base[:60] or '缺失'}）")
            else:
                _w = brief.get(_wkey) or {}
                if _w and not _w.get('error'):
                    _b = []
                    _vis = _w.get('vis') if _w.get('vis') is not None else _w.get('vis_1')
                    _wname = _w.get('wx_name') or _w.get('wx_name_1')
                    if _vis:
                        _b.append(f"能见度{_vis}m")
                    if _wname:
                        _b.append(str(_wname))
                    if _w.get('pop') is not None:
                        _b.append(f"降水概率{_w['pop']}%")
                    outs.append(f"{_icao} {_phase}（WX）：" + ('、'.join(_b) or '无显著天气'))
        return '；'.join(outs) + ('。' if outs else '')
    _wn = str(ai.get('wx_note') or '')
    _clauses = [c for c in re.split(r'[；;]', _wn) if c.strip()]
    _kept = [c for c in _clauses if not _bad_face(c)]
    # 有任一子句被判定为时间不符时整段重建，避免只剩半句
    ai['wx_note'] = _rule_wx_note() if (not _kept or len(_kept) < len(_clauses)) else '；'.join(_kept)
    # TAF 要点若照抄了窗口外变化组，改用规则重建（只保留覆盖时刻的变化组）
    _irr = set()
    for _x in _ti.values():
        _irr.update(_x['tokens'])
    _tn = str(ai.get('taf_note') or '')
    if _tn and _irr and any(tok in _tn for tok in _irr):
        _bits = []
        for _key, _icao, _phase in (('dep_taf', brief.get('dep'), '起飞'),
                                    ('taf', brief.get('arr'), '落地')):
            _t = brief.get(_key) or {}
            if not (_t and _t.get('covers')):
                continue
            _seg = f"{_icao} {_phase} {_t.get('base') or '基报缺失'}"
            _tg = _t.get('target_groups') or []
            if _tg:
                _seg += '，覆盖时刻：' + '、'.join(str(g)[:60] for g in _tg)
            else:
                _seg += '，无覆盖时刻变化组'
            _bits.append(_seg)
        ai['taf_note'] = '；'.join(_bits) + ('。' if _bits else '')
    # 窗口外的 TAF 变化组也不要在 notes 里讨论（模型常误判是否在窗口内）
    _irr_tokens = set()
    for _x in _ti.values():
        _irr_tokens.update(_x['tokens'])
    if _irr_tokens and isinstance(ai.get('notes'), list):
        ai['notes'] = [n for n in ai['notes'] if not any(tok in n for tok in _irr_tokens)]
    brief['ai'] = {
        'model': cfg['model'],
        'elapsed_ms': int((time.time() - t0) * 1000),
        'prefetch_ms': meta.get('prefetch_ms', 0),
        'llm_ms': meta.get('llm_ms', 0),
        'notam_count': meta.get('notam_count', 0),
        'scope': meta.get('scope', 'full'),
        'corrections': meta.get('corrections', 0),
        'prompt_chars': meta.get('prompt_chars', 0),
        'usage': usage,
        'conclusion': ai.get('conclusion') or {},
        'taf_note': ai.get('taf_note') or '',
        'wx_note': ai.get('wx_note') or '',
        'notes': ai.get('notes') or [],
        'judgments': len(ai.get('notam_judgments') or []),
    }
    return brief, 200

# ── HTTP server (stdlib, no external dependencies) ────────────────
class Handler(BaseHTTPRequestHandler):
    server_version = 'AviationBrief/1.0'

    def log_message(self, *args):
        pass  # keep console quiet

    def _send(self, code, body, ctype='application/json; charset=utf-8'):
        if isinstance(body, str):
            body = body.encode('utf-8')
        self.send_response(code)
        self.send_header('Content-Type', ctype)
        if 'text/html' in ctype:
            # 页面每次重新校验，避免浏览器继续使用旧的 app.html
            self.send_header('Cache-Control', 'no-cache, no-store, must-revalidate')
        self.send_header('Content-Length', str(len(body)))
        self.send_header('Access-Control-Allow-Origin', '*')
        # 允许 https 页面（如 ioc.csair.com）访问本机 http 服务（Private Network Access）
        self.send_header('Access-Control-Allow-Private-Network', 'true')
        self.end_headers()
        self.wfile.write(body)

    def _json(self, obj, code=200):
        self._send(code, json.dumps(obj, ensure_ascii=False))

    def _static_file(self, spec):
        filename, mime = spec
        full = os.path.join(os.path.dirname(os.path.abspath(__file__)), filename)
        try:
            with open(full, 'rb') as f:
                data = f.read()
        except Exception:
            self._json({'error': 'not found'}, 404)
            return
        self.send_response(200)
        self.send_header('Content-Type', mime)
        # sw.js 必须每次校验更新，其余静态资源可长缓存
        self.send_header('Cache-Control', 'no-cache' if filename == 'sw.js' else 'public, max-age=86400')
        self.send_header('Content-Length', str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_OPTIONS(self):
        """CORS 预检（浏览器扩展从 ioc.csair.com 页面/扩展源回传数据时需要）。"""
        self.send_response(204)
        self.send_header('Access-Control-Allow-Origin', '*')
        self.send_header('Access-Control-Allow-Methods', 'GET, POST, OPTIONS')
        self.send_header('Access-Control-Allow-Headers', 'Content-Type')
        self.send_header('Access-Control-Allow-Private-Network', 'true')
        self.send_header('Access-Control-Max-Age', '86400')
        self.send_header('Content-Length', '0')
        self.end_headers()

    def do_GET(self):
        u = urlparse(self.path)
        path = u.path
        q = {k: v[0] for k, v in parse_qs(u.query).items()}
        try:
            if path in ('/', '/index.html'):
                self._send(200, render_app_html(), 'text/html; charset=utf-8')
            elif path == '/api/ping':
                self._json({'ok': True, 'mode': 'server'})
            elif path == '/api/coords':
                c = resolve_coords((q.get('icao') or '').upper())
                self._json({'lat': c[0], 'lon': c[1], 'name': c[2]} if c
                           else {'lat': None, 'lon': None, 'name': ''})
            elif path == '/api/airports':
                self._json({k: v[2] for k, v in AIRPORTS.items()})
            elif path == '/api/brief':
                res, code = build_brief(q)
                self._json(res, code)
            elif path == '/api/refresh':
                icaos = []
                if q.get('all'):
                    icaos = _cached_icaos()
                else:
                    for key in ('dep', 'arr'):
                        v = (q.get(key) or '').upper()
                        if len(v) == 4 and v not in icaos:
                            icaos.append(v)
                if not icaos:
                    self._json({'results': {}, 'error': '请先填写起降机场，或使用 all=1 刷新全部缓存'}, 400)
                else:
                    self._json({'results': refresh_notams(icaos)})
            elif path in _STATIC_ASSETS:
                self._static_file(_STATIC_ASSETS[path])
            elif path == '/download':
                self._download()
            elif path == '/app.html':
                data = render_app_html().encode('utf-8')
                self.send_response(200)
                self.send_header('Content-Type', 'text/html; charset=utf-8')
                self.send_header('Content-Disposition', 'attachment; filename="app.html"')
                self.send_header('Content-Length', str(len(data)))
                self.end_headers()
                self.wfile.write(data)
            else:
                self._json({'error': 'not found'}, 404)
        except Exception as e:
            self._json({'error': f'服务器内部错误: {str(e)[:200]}'}, 500)

    def do_POST(self):
        try:
            path = urlparse(self.path).path
            if path not in ('/api/brief', '/api/agent', '/api/llm/test'):
                self._json({'error': 'not found'}, 404)
                return
            length = int(self.headers.get('Content-Length') or 0)
            raw = self.rfile.read(length) if length else b''
            try:
                params = json.loads(raw.decode('utf-8')) if raw else {}
            except Exception:
                params = {}
            if path == '/api/brief':
                res, code = build_brief(params)
            elif path == '/api/agent':
                res, code = agent_brief(params)
            else:
                cfg = _llm_cfg(params)
                if not cfg['api_key']:
                    self._json({'ok': False, 'error': '未填写 API Key（网页设置、llm_key.txt 或 LLM_API_KEY 均可）'}, 400)
                    return
                try:
                    r = llm_chat([{'role': 'user', 'content': '只回复两个字母：OK'}], None, cfg, timeout=45)
                    msg = ((r.get('choices') or [{}])[0].get('message') or {}).get('content') or ''
                    self._json({'ok': True, 'model': cfg['model'], 'reply': msg.strip()[:60]})
                except Exception as e:
                    self._json({'ok': False, 'error': str(e)[:200]}, 502)
                return
            self._json(res, code)
        except Exception as e:
            self._json({'error': f'服务器内部错误: {str(e)[:200]}'}, 500)

    def _download(self):
        buf = io.BytesIO()
        project_dir = os.path.dirname(os.path.abspath(__file__))
        with zipfile.ZipFile(buf, 'w', zipfile.ZIP_DEFLATED) as zf:
            for root, dirs, files in os.walk(project_dir):
                dirs[:] = [d for d in dirs if d != '__pycache__' and d != 'templates']
                for fname in files:
                    if fname.endswith('.pyc'):
                        continue
                    full = os.path.join(root, fname)
                    arcname = os.path.relpath(full, os.path.dirname(project_dir))
                    if fname == 'app.html':
                        zf.writestr(arcname, render_app_html())
                        continue
                    zf.write(full, arcname)
                    if fname.endswith(('.command', '.sh', '.bat')):
                        zf.getinfo(arcname).external_attr = 0o755 << 16
        data = buf.getvalue()
        self.send_response(200)
        self.send_header('Content-Type', 'application/zip')
        self.send_header('Content-Disposition', 'attachment; filename="aviation-brief.zip"')
        self.send_header('Content-Length', str(len(data)))
        self.end_headers()
        self.wfile.write(data)

if __name__ == '__main__':
    prewarm_cache()
    port = int(os.environ.get('PORT', '8080'))
    print(f'Aviation Briefing server running at http://localhost:{port}  (Ctrl+C to stop)')
    try:
        import socket
        _s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        _s.connect(('8.8.8.8', 80))
        _lan_ip = _s.getsockname()[0]
        _s.close()
    except Exception:
        _lan_ip = '127.0.0.1'
    print(f'  iPad / phone (same Wi-Fi): http://{_lan_ip}:{port}')
    print(f'  In Safari: Share -> Add to Home Screen  (installs as an app)')

    def _open_browser():
        import time
        time.sleep(1.2)
        try:
            import webbrowser
            webbrowser.open(f'http://localhost:{port}')
        except Exception:
            pass
    if not os.environ.get('AVBRIEF_NO_BROWSER'):
        threading.Thread(target=_open_browser, daemon=True).start()
    ThreadingHTTPServer(('0.0.0.0', port), Handler).serve_forever()