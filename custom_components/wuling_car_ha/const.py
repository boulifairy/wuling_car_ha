"""常量定义：域名、接口路径、刷新间隔、MQTT 参数。

后期如需调整接口地址、轮询频率或 MQTT 订阅主题，只改本文件即可，
不要把这些值散落到各平台代码里。
"""
from __future__ import annotations

# 集成在 Home Assistant 中的唯一标识，必须与 custom_components 下的文件夹名一致
DOMAIN = "wuling_car_ha"
TITLE = "五菱汽车HA集成"
MANUFACTURER = "上汽通用五菱"

# ---------------- 轮询刷新 ----------------
DEFAULT_SCAN_INTERVAL = 60          # 主车况轮询间隔（秒）
SLOW_INTERVAL_MINUTES = 10          # 胎压 / 诊断 / 昨日里程等低频接口刷新周期（分钟）
PARKED_SCAN_INTERVAL = 3600         # 停车熄火（P 档 + 无钥匙）后的低频轮询间隔（秒）
REVERSE_SCAN_INTERVAL = 5           # 挂 R 档时临时加速轮询（秒）：更快发现已挂回 D/P/N，停止倒车提醒
REVERSE_FAST_SECONDS = 60           # R 档临时加速最多持续（秒），之后回到常规间隔
PUSH_REFRESH_COOLDOWN = 3           # MQTT 推送触发的刷新合并窗口（秒）：多条推送合并为一次
# 推送后若 collect_time 还没前进，依次等待这些秒数再补抓（最多 3 次，累计约 10 秒）；
# 一旦 collect_time 前进就停止，避免无上限轮询。
PUSH_FOLLOWUP_DELAYS = (2, 3, 5)

# ---------------- 账号 / 客户端凭据 ----------------
# 以下为 App 内置的公共客户端标识（非用户个人密钥），已由公开逆向资料交叉确认。
CLIENT_ID = "2019041810222516127"
CLIENT_SECRET = "c5ad2a4290faa3df39683865c2e10310"

APP_VERSION = "1920"
APP_CODE = "sgmw_llb"
API_VERSION = "V8.2.24"
API_VERSION_CODE = "1920"
DEVICE_IMEI = "a-895ecd09a317338c"
DEVICE_MODEL = "V1938CT"
DEVICE_BRAND = "vivo"

# ---------------- 服务端地址 ----------------
LLB_LOGIN_URL = "https://hapi.00bang.cn/llb/oauth/llb/ucenter/login"

# 读接口：主前缀失败时自动回退到 junApi 前缀再试一次（不同车系路由不同）
READ_BASE = "https://carc.baojun.net/sgmw"
READ_BASE_ALT = "https://carc.baojun.net/junApi/sgmw"

# 控车 / MQTT 凭证接口前缀
OPENAPI_BASE = "https://openapi.baojun.net/junApi/sgmw"
CONTROL_BASE = OPENAPI_BASE + "/car/control"

# 读接口路径
STATUS_PATH = "/userCarRelation/queryDefaultCarStatus"
CHECK_PATH = "/car/check/all"
TIRE_PATH = "/car/info/tire/pressure"
YESTERDAY_PATH = "/car/yesterday/mileage"
MQTT_AUTH_PATH = "/base/mqtt/auth"

# ---------------- 加解密 ----------------
AES_KEY = bytes.fromhex("F6F472F595B511EA9237685B35A8F866")
ZERO_IV = bytes(16)
TIMEOUT = 20

# ---------------- MQTT ----------------
# 默认 Broker；凭证接口若返回 brokerUrl 则以返回值为准
MQTT_BROKER_DEFAULT = "tcp://parkingdata.sgmwcloud.com.cn:1883"
MQTT_PORT_DEFAULT = 1883             # 明文 TCP 端口
MQTT_KEEPALIVE = 60                 # 心跳秒数
MQTT_QOS = 1

# 订阅主题模板，{vin} 在连接前替换为车辆 VIN
# 2026-12-22 实测：app/status 主题正常收到 protobuf 推送，
# 之前“收不到消息”是因为报文是 protobuf 不是 JSON，解析失败被丢弃。
MQTT_TOPIC_TEMPLATES = (
    "{vin}/prod/sgmw/vehicle/app/status",
    "{vin}/prod/sgmw/vehicle/control",
    "{vin}/prod/sgmw/vehicle/car_check_authorize/business",
    "{vin}/prod/sgmw/vehicle/car_parking_notify/business",
)

# ---------------- 配置项 key ----------------
CONF_SCAN_INTERVAL = "scan_interval"
CONF_ENABLE_MQTT = "enable_mqtt"


def mask_secret(value: str | None) -> str:
    """日志脱敏：只保留前两位，其余以 *** 代替并标注长度；空值返回 (空)。

    密码、令牌等敏感字段禁止以明文写入日志，统一走这个函数。
    """
    if not value:
        return "(空)"
    v = str(value)
    if len(v) <= 2:
        return f"***(len={len(v)})"
    return f"{v[:2]}***(len={len(v)})"
