"""车联网 REST 客户端：登录、加密、签名、读车况、发控车指令、换取 MQTT 凭据。

协议等价复刻自 Android 客户端 `com.open.wuling`：

1. 登录：灵灵邦 OAuth（`hapi.00bang.cn`），表单提交手机号 + 密码，
   返回的 `access_token` 是后续所有车厂接口的凭证，没有单独的「车厂登录」。
2. 请求体：`{"sd": "M<base64>"}`；明文为业务字段 + 设备字段拼成的 JSON，
   再追加 `checkcode`（对不含 checkcode 的明文求 MD5，按 8/16/8 重排）。
3. 签名：`SHA256(canonicalPath + token + nonce + timestamp + appVersion)`，
   放在 `sgmwsignature` 头里；canonicalPath 需要去掉 `junApi/` 前缀。
4. 响应：同样是 `{"sd": "M..."}`，解密后可能还是 `H4sI` 开头的 gzip 二次压缩。

注意：字段顺序写死，不要改成字典推导，顺序错误会被服务端判签名不合规。
"""
from __future__ import annotations

import base64
import gzip
import hashlib
import json
import logging
import random
import string
import time
import uuid
from typing import Any

import requests
from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes

from . import const

_LOGGER = logging.getLogger(__name__)


# ---------------------------------------------------------------- 异常类型

class WulingError(Exception):
    """业务失败：服务端明确返回了错误码或指令未执行。"""


class AuthError(WulingError):
    """账号密码错误，或登录态反复失效。配置流据此走重新认证流程。"""


class CannotConnect(WulingError):
    """网络层失败：超时、断网、网关无响应、响应无法解析。"""


# ---------------------------------------------------------------- 加解密工具

def _reordered_md5(plain: str) -> str:
    """按服务端规则重排 MD5：后 8 位 + 中 16 位 + 前 8 位。"""
    h = hashlib.md5(plain.encode()).hexdigest()
    return h[24:32] + h[8:24] + h[0:8]


def _pkcs7(data: bytes) -> bytes:
    pad = 16 - len(data) % 16
    return data + bytes([pad]) * pad


def encrypt_fields(fields: dict[str, Any]) -> str:
    """业务字段序列化为 AES-CBC 密文，返回 `M<base64>`。"""
    plain = json.dumps(fields, ensure_ascii=False, separators=(",", ":"))
    body = dict(fields)
    body["checkcode"] = _reordered_md5(plain)
    payload = _pkcs7(
        json.dumps(body, ensure_ascii=False, separators=(",", ":")).encode()
    )
    enc = Cipher(algorithms.AES(const.AES_KEY), modes.CBC(const.ZERO_IV)).encryptor()
    ct = enc.update(payload) + enc.finalize()
    return "M" + base64.b64encode(ct).decode()


def decrypt_payload(sd: str) -> str:
    """解出 `M<base64>` 密文；二次 gzip 压缩时自动解压。"""
    s = sd.replace("\\/", "/")
    if s.startswith("M"):
        s = s[1:]
    raw = base64.b64decode(s)
    dec = Cipher(algorithms.AES(const.AES_KEY), modes.CBC(const.ZERO_IV)).decryptor()
    plain = dec.update(raw) + dec.finalize()
    plain = plain[: -plain[-1]].decode("utf-8")
    if plain.startswith("H4sI"):
        return gzip.decompress(base64.b64decode(plain)).decode("utf-8")
    return plain


def decrypt_body(text: str) -> str:
    """响应体可能是加密报文，也可能是网关返回的明文错误体。"""
    text = text.strip()
    if '"sd"' not in text:
        return text
    return decrypt_payload(json.loads(text)["sd"])


def _canonical_path(url: str) -> str:
    """提取参与签名的路径：去掉 scheme://host 与 junApi/ 前缀。"""
    path = url.split("://", 1)[1].split("/", 1)[1]
    if path.startswith("junApi/"):
        path = path[len("junApi/"):]
    return "/" + path


def _action_of(url: str) -> str:
    """取 URL 末段作为动作名（doorLock / window / tailgate …），用于日志关联。"""
    return url.rstrip("/").rsplit("/", 1)[-1]


# ---------------------------------------------------------------- 客户端

class WulingAPI:
    """一个账号对应一个客户端实例；token 缓存在实例内，失效时自动重登一次。"""

    def __init__(self, mobile: str, password: str,
                 session: requests.Session | None = None) -> None:
        self.mobile = mobile
        self.password = password
        self.session = session or requests.Session()
        self.token = ""
        self.vin = ""
        self.car_name = ""
        self._read_base = const.READ_BASE

    # ---- 登录 ----

    def login(self) -> str:
        """表单登录，成功后把 access_token 存到实例并返回。"""
        _LOGGER.debug("发起登录：手机号尾号=%s", self.mobile[-4:])
        form = {
            "mobile": self.mobile,
            "password": self.password,
            "client_id": const.CLIENT_ID,
            "client_secret": const.CLIENT_SECRET,
            "response_type": "token",
            "state": uuid.uuid4().hex,
        }
        try:
            r = self.session.post(
                const.LLB_LOGIN_URL, data=form,
                headers=self._device_headers(), timeout=const.TIMEOUT,
            )
        except requests.RequestException as e:
            raise CannotConnect(str(e)) from e

        try:
            d = r.json()
        except ValueError as e:
            raise CannotConnect(f"登录响应不是 JSON：{r.text[:100]}") from e

        code = d.get("errorCode")
        if code not in (None, 0, "0"):
            raise AuthError(d.get("errorMessage") or f"登录失败（{code}）")
        token = ((d.get("data") or {}).get("access_token")) or ""
        if not token:
            raise AuthError("登录成功但没有拿到 token")
        self.token = token
        _LOGGER.debug("登录成功，access_token 长度=%d", len(token))
        return token

    def ensure_token(self) -> str:
        """供请求头调用：没有 token 时先登录。"""
        if not self.token:
            self.login()
        return self.token

    @staticmethod
    def _device_headers() -> dict[str, str]:
        """App 设备层基础头（登录表单与普通业务头共用）。"""
        return {
            "channel": "official",
            "platformNo": "Android",
            "appVersionCode": const.API_VERSION_CODE,
            "version": const.API_VERSION,
            "imei": "unknown",
            "imsi": "unknown",
            "deviceModel": const.DEVICE_MODEL,
            "deviceBrand": const.DEVICE_BRAND,
            "deviceType": "Android",
            "accessChannel": "1",
        }

    # ---- 请求头 / 签名 ----

    def _headers(self) -> dict[str, str]:
        ts = str(int(time.time() * 1000))
        nonce = "".join(random.choice(string.ascii_letters + string.digits)
                        for _ in range(10))
        return {
            "Content-Type": "application/json; charset=UTF-8",
            "Accept": "application/json",
            "User-Agent": "okhttp/4.9.0",
            "channel": "linglingbang",
            "platformNo": "Android",
            "appVersionCode": const.API_VERSION_CODE,
            "version": const.API_VERSION,
            "imei": const.DEVICE_IMEI,
            "imsi": "unknown",
            "deviceModel": const.DEVICE_MODEL,
            "deviceBrand": const.DEVICE_BRAND,
            "deviceType": "Android",
            "accessChannel": "1",
            "sgmwaccesstoken": self.ensure_token(),
            "sgmwtimestamp": ts,
            "sgmwnonce": nonce,
            "sgmwappcode": const.APP_CODE,
            "sgmwappversion": const.API_VERSION,
            "sgmwsystem": "android",
            "sgmwsystemversion": "10",
            "sgmwplatformno": "android",
            "safe-level": "1",
        }

    def _post(self, url: str, fields: dict[str, Any]) -> dict:
        """加密 POST。500009（会话失效）自动重登重试一次，其余业务错误抛出。"""
        for attempt in (0, 1):
            headers = self._headers()
            headers["sgmwsignature"] = hashlib.sha256(
                (
                    _canonical_path(url)
                    + headers["sgmwaccesstoken"]
                    + headers["sgmwnonce"]
                    + headers["sgmwtimestamp"]
                    + const.APP_VERSION
                ).encode()
            ).hexdigest()

            payload = dict(fields)
            payload.update(
                {
                    "ostype": "and",
                    "imei": const.DEVICE_IMEI,
                    "mac": const.DEVICE_IMEI,
                    "model": const.DEVICE_MODEL,
                    "sdk": "29",
                    "serviceTime": str(int(headers["sgmwtimestamp"]) + 1),
                    "mod": const.DEVICE_BRAND,
                }
            )
            body = {"sd": encrypt_fields(payload)}

            try:
                r = self.session.post(
                    url, data=json.dumps(body),
                    headers=headers, timeout=const.TIMEOUT,
                )
            except requests.RequestException as e:
                raise CannotConnect(str(e)) from e

            # 留痕 HTTP 状态与原始响应（密文 sd，不含明文敏感信息），便于定位
            # 控车指令是路径/字段不被识别，还是被车端条件拒绝。
            _LOGGER.debug(
                "接口响应 %s：HTTP %s，原文 %s",
                _action_of(url), r.status_code, r.text[:200],
            )

            if not r.text.strip():
                raise CannotConnect("响应体为空")
            try:
                data = json.loads(decrypt_body(r.text))
            except Exception:
                # 网关错误体可能没有加密，退回明文 JSON
                try:
                    data = r.json()
                except ValueError:
                    raise CannotConnect(f"无法解析响应：{r.text[:120]}")

            code = str(data.get("errorCode") or "0")
            _LOGGER.debug(
                "业务应答 %s：errorCode=%s result=%s notSuccess=%s message=%s",
                _action_of(url), code, data.get("result"),
                data.get("notSuccess"), data.get("errorMessage"),
            )
            if code == "500009" and attempt == 0:
                self.token = ""
                self.login()
                continue
            if data.get("errorCode") is not None and code not in ("0", "None"):
                raise WulingError(
                    data.get("errorMessage") or f"接口返回错误码 {code}"
                )
            if data.get("result") is False or data.get("notSuccess") is True:
                raise WulingError(data.get("errorMessage") or "指令未被执行")
            return data
        raise AuthError("登录态反复失效")

    def _post_plain(self, url: str, fields: dict[str, Any]) -> dict:
        """明文 JSON POST（openapi 网关口径：请求体直发 JSON，不套 sd 信封）。

        签名头与加密接口保持一致；响应优先按明文 JSON 解析，若仍是 sd 密文则解密兜底。
        500009（会话失效）自动重登重试一次。
        """
        for attempt in (0, 1):
            headers = self._headers()
            # 明文 openapi 网关口径对齐 APK：safeLevel=0，附带公共客户端 id/secret。
            headers["safe-level"] = "0"
            headers["sgmwclientid"] = const.CLIENT_ID
            headers["sgmwclientsecret"] = const.CLIENT_SECRET
            headers["sgmwsignature"] = hashlib.sha256(
                (
                    _canonical_path(url)
                    + headers["sgmwaccesstoken"]
                    + headers["sgmwnonce"]
                    + headers["sgmwtimestamp"]
                    + const.APP_VERSION
                ).encode()
            ).hexdigest()

            try:
                r = self.session.post(
                    url, json=fields, headers=headers, timeout=const.TIMEOUT,
                )
            except requests.RequestException as e:
                raise CannotConnect(str(e)) from e

            if not r.text.strip():
                raise CannotConnect("响应体为空")
            try:
                data = r.json()
            except ValueError:
                # 个别网关仍可能回 sd 密文，解密兜底
                try:
                    data = json.loads(decrypt_body(r.text))
                except Exception:
                    raise CannotConnect(f"无法解析响应：{r.text[:120]}")

            code = str(data.get("errorCode") or "0")
            if code == "500009" and attempt == 0:
                self.token = ""
                self.login()
                continue
            if data.get("errorCode") is not None and code not in ("0", "None"):
                _LOGGER.debug(
                    "凭据接口错误响应：HTTP %s，原文：%s", r.status_code, r.text[:300]
                )
                raise WulingError(
                    data.get("errorMessage") or f"接口返回错误码 {code}"
                )
            if data.get("result") is False or data.get("notSuccess") is True:
                raise WulingError(data.get("errorMessage") or "指令未被执行")
            return data
        raise AuthError("登录态反复失效")

    def _read(self, path: str, fields: dict[str, Any] | None = None) -> dict:
        """读接口：主前缀失败时换 junApi 前缀重试一次。"""
        try:
            return self._post(self._read_base + path, fields or {})
        except (WulingError, CannotConnect):
            alt = const.READ_BASE_ALT if self._read_base == const.READ_BASE else const.READ_BASE
            data = self._post(alt + path, fields or {})
            self._read_base = alt
            return data

    # ---- 车况读取 ----

    def get_status(self) -> dict:
        """主车况：返回 `{"info": carInfo, "status": carStatus, "raw": 原始报文}`。"""
        d = self._read(const.STATUS_PATH)
        data = d.get("data") or {}
        info = data.get("carInfo") or {}
        status = data.get("carStatus") or {}
        if not info or not status:
            raise WulingError("车况数据为空（车辆可能离线）")
        self.vin = info.get("vin") or self.vin
        self.car_name = info.get("carName") or info.get("carTypeName") or self.car_name
        _LOGGER.debug(
            "主车况返回：info 字段=%s，status 字段=%s",
            sorted(info.keys()), sorted(status.keys()),
        )
        return {"info": info, "status": status, "raw": d}

    def get_check(self) -> dict:
        """车辆诊断（发动机 / ABS / 转向 / 电池等自检项）。"""
        return (self._read(const.CHECK_PATH, {"vin": self.vin}).get("data")) or {}

    def get_tire(self) -> dict:
        """四轮胎压与温度。"""
        return (self._read(const.TIRE_PATH, {"vin": self.vin}).get("data")) or {}

    def get_yesterday_mileage(self) -> int | None:
        """昨日里程，取响应里的 `trip` 字段。"""
        trip = (self._read(const.YESTERDAY_PATH, {"vin": self.vin}).get("data") or {}).get("trip")
        try:
            return int(trip)
        except (TypeError, ValueError):
            return None

    # ---- MQTT 凭据 ----

    @staticmethod
    def _pick(data: dict[str, Any], *names: str) -> str:
        """按候选字段名依次取值，空串/None 视为未下发。"""
        for name in names:
            value = data.get(name)
            if value not in (None, ""):
                return str(value)
        return ""

    _MASK_KEYS = {
        "token", "accesstoken", "mqtttoken", "mqtt_token",
        "password", "mqttpwd", "mqttpassword", "pwd", "pass", "mqtt_pwd",
        "username", "mqttuser", "mqttusername", "user", "mqtt_user",
        "loginname", "account", "openid",
    }

    @classmethod
    def _masked_payload(cls, payload: Any) -> str:
        """递归把敏感字段替换成脱敏值，输出紧凑 JSON，供 DEBUG 排查嵌套结构。"""

        def walk(node: Any) -> Any:
            if isinstance(node, dict):
                return {
                    k: (const.mask_secret(str(v)) if str(k).lower() in cls._MASK_KEYS else walk(v))
                    for k, v in node.items()
                }
            if isinstance(node, list):
                return [walk(v) for v in node]
            return node

        try:
            return json.dumps(walk(payload), ensure_ascii=False, separators=(",", ":"))
        except (TypeError, ValueError):
            return str(payload)[:500]

    @staticmethod
    def _md5_hex(text: str) -> str:
        """小写十六进制 MD5，对齐 App 的 MessageDigest 派生。"""
        return hashlib.md5(text.encode("utf-8")).hexdigest()

    def get_mqtt_auth(self) -> dict[str, str]:
        """换取 MQTT 连接凭据。

        openapi 网关收明文 JSON（不套 sd 信封），响应明文 JSON、密文兜底解析。
        服务端只下发车辆级 `data.token`，用户名 / 密码 / ClientID 由客户端按
        App（MqttCredentialDeriver）同一套规则本地派生：

        - ClientID  = `{vin}_{手机号后4位}`
        - 用户名    = `MD5(vin 前 6 位 + token)`
        - 密码      = `MD5(ClientID 后 6 位 + token)`

        接口若显式下发了对应字段，优先使用下发值；否则走上面的派生规则。
        """
        url = const.OPENAPI_BASE + const.MQTT_AUTH_PATH
        _LOGGER.debug("请求 MQTT 凭据接口：%s，VIN=%s", const.MQTT_AUTH_PATH, self.vin)
        d = self._post_plain(url, {"vin": self.vin, "type": 3})
        data = d.get("data") or {}
        token = self._pick(data, "token", "accessToken")
        raw_username = self._pick(
            data, "username", "mqttUser", "mqttUsername", "user", "userName", "mqtt_user"
        )
        raw_password = self._pick(
            data, "password", "mqttPwd", "mqttPassword", "pwd", "pass", "mqtt_pwd"
        )
        raw_client_id = self._pick(
            data, "clientId", "client_id", "mqttClientId", "mqtt_client_id", "clientIdentifier"
        )

        mobile_tail = (self.mobile or "")[-4:]
        client_id = raw_client_id or f"{self.vin}_{mobile_tail}"
        username = raw_username or (
            self._md5_hex(self.vin[:6] + token) if token else ""
        )
        password = raw_password or (
            self._md5_hex(client_id[-6:] + token) if token else ""
        )
        auth = {
            "broker": self._pick(data, "brokerUrl", "broker") or const.MQTT_BROKER_DEFAULT,
            "client_id": client_id,
            "username": username,
            "password": password,
            "token": token,
        }
        # 诊断日志：只记字段名与脱敏后的取值，并标注哪些字段是接口显式下发的，
        # 便于定位凭据层是否取到值、Broker 拒绝到底发生在哪一层。
        _LOGGER.debug(
            "MQTT 凭据接口返回：顶层字段=%s，data 字段=%s",
            sorted(d.keys()), sorted(data.keys()),
        )
        # 完整原始报文（敏感值脱敏），用于排查是否存在被别名链漏掉的嵌套字段。
        _LOGGER.debug("MQTT 凭据原始响应（脱敏）：%s", self._masked_payload(d))
        _LOGGER.debug(
            "MQTT 凭据（脱敏）：broker=%s，client_id=%s，username=%s，password=%s，token=%s；"
            "显式下发 username=%s，password=%s，clientId=%s",
            auth["broker"],
            auth["client_id"] or "(本地拼接)",
            const.mask_secret(auth["username"]),
            const.mask_secret(auth["password"]),
            const.mask_secret(auth["token"]),
            bool(raw_username), bool(raw_password), bool(raw_client_id),
        )
        if not token:
            _LOGGER.warning("MQTT 凭据为空：服务端未下发 token，连接大概率被 Broker 拒绝")
        return auth

    # ---- 控车指令 ----

    def lock(self) -> None:
        self._control("/doorLock", {"vin": self.vin, "status": 1})

    def unlock(self) -> None:
        self._control("/doorLock", {"vin": self.vin, "status": 0})

    def climate_control(
        self,
        *,
        acc_on_off: int,
        status: int,
        temperature: int | float | None = None,
        blower_lvl: int | str | None = None,
        duration: int | str = "10",
    ) -> None:
        """空调通用控制。温度 / 风量缺省时不下发，保留车辆当前值。"""
        fields: dict[str, Any] = {
            "vin": self.vin,
            "accOnOff": str(acc_on_off),
            "status": str(status),
        }
        if temperature is not None:
            fields["temperature"] = str(temperature)
        if blower_lvl is not None:
            fields["blowerLvl"] = str(blower_lvl)
        fields["duration"] = str(duration)
        self._control("/acc", fields)

    def climate_on(self, temperature: int = 24, blower_lvl: int = 3) -> None:
        """空调开启：默认 24℃、3 档风量。"""
        self.climate_control(
            acc_on_off=1, status=1,
            temperature=temperature, blower_lvl=blower_lvl,
        )

    def climate_off(self) -> None:
        self.climate_control(acc_on_off=0, status=0)

    def search_car(self) -> None:
        self._control("/searchCar", {"vin": self.vin})

    def window(self, status: int) -> None:
        """车窗总控：status 1=降窗，0=升窗。"""
        self._control("/window", {"vin": self.vin, "status": status})

    def tailgate(self, status: int) -> None:
        """尾门：status 1=升起，0=关闭。"""
        self._control("/tailgate", {"vin": self.vin, "status": status})

    def authorize_ignition(self) -> None:
        """远程上电授权，一键启动的前置动作。"""
        self._control("/ignition/authorize", {"vin": self.vin})

    def _control(self, path: str, fields: dict[str, Any]) -> None:
        if not self.vin:
            self.get_status()
        # 控车字段里不含密码等敏感信息；VIN 保留便于区分多车账号
        _LOGGER.debug("下发控车指令 %s：%s", path, fields)
        try:
            self._post(const.CONTROL_BASE + path, fields)
        except (WulingError, CannotConnect) as err:
            # 仅留痕关联到具体动作，异常原样上抛；不自动重试，避免重复开锁/开尾门
            _LOGGER.debug("控车指令 %s 未成功送达或被拒：%s", path, err)
            raise
        _LOGGER.debug("控车指令 %s 服务端已受理", path)
