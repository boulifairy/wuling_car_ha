"""MQTT 推送通道：连接车厂 Broker，订阅车辆状态主题，收到推送后刷新实体。

对接流程（与 App 行为一致）：

1. 先调 REST 接口 `POST /base/mqtt/auth`（body `{"vin": ..., "type": 3}`）换取车辆级 token；
   用户名 / 密码 / ClientID 由客户端按 App 同一规则派生：
   ClientID=`{vin}_{手机号后4位}`，用户名=`MD5(vin前6位+token)`，密码=`MD5(ClientID后6位+token)`。
2. 连接默认 Broker `tcp://parkingdata.sgmwcloud.com.cn:1883`（明文 TCP），
   ClientID 优先用接口下发值，缺省时按 `{vin}_{手机号后4位}` 拼接。
   协议版本对齐官方 App 的 HiveMQ Mqtt3 客户端，使用 MQTT 3.1.1。
3. 连接成功后订阅 4 条主题（状态 / 控车回执 / 诊断授权 / 泊车通知），QoS=1，心跳 60 秒。
4. 推送报文可能仍是 `{"sd": "M..."}` 密文，先解密再解析；解析出的状态字段回喂协调器。

paho 的网络循环在独立线程里跑（`loop_start`），回调里只做轻量解析，
实体状态更新通过协调器提供的线程安全回调完成，不在 MQTT 线程里直接改 HA 状态。
"""
from __future__ import annotations

import json
import logging
from typing import Any, Callable
from urllib.parse import urlparse

import paho.mqtt.client as mqtt

from . import const
from .api import WulingAPI, decrypt_body

_LOGGER = logging.getLogger(__name__)


def _parse_broker(url: str) -> tuple[str, int]:
    """从 `tcp://host:1883` 这类地址里拆出主机和端口；paho 的 connect 不接受带协议的整串。"""
    parsed = urlparse(url)
    host = parsed.hostname or url
    port = parsed.port or const.MQTT_PORT_DEFAULT
    return host, port


def _read_varint(data: bytes, pos: int) -> tuple[int, int]:
    """读取 protobuf varint；越界或过长时抛出 ValueError。"""
    value = 0
    shift = 0
    while True:
        if pos >= len(data):
            raise ValueError("varint 越界")
        b = data[pos]
        pos += 1
        value |= (b & 0x7F) << shift
        if b < 0x80:
            return value, pos
        shift += 7
        if shift > 63:
            raise ValueError("varint 过长")


def decode_protobuf(data: bytes) -> dict[str, Any]:
    """无 schema 解析 protobuf wire 格式，返回 {字段号: 值}。

    实测车况推送（{vin}/prod/sgmw/vehicle/app/status）是 protobuf 二进制，
    不是 JSON：字段 1 是毫秒时间戳，其余字段多为 "0"/"1" 的状态值。
    这里只把报文解成非空 dict 供上层触发一次 REST 刷新，不猜字段语义，
    避免按未经确认的 schema 改实体状态。
    """
    result: dict[str, Any] = {}
    pos = 0
    while pos < len(data):
        key, pos = _read_varint(data, pos)
        field_no = key >> 3
        wire_type = key & 0x07
        if field_no <= 0:
            raise ValueError("无效字段号")
        if wire_type == 0:
            value, pos = _read_varint(data, pos)
        elif wire_type == 1:
            if pos + 8 > len(data):
                raise ValueError("fixed64 越界")
            value = data[pos:pos + 8].hex()
            pos += 8
        elif wire_type == 2:
            length, pos = _read_varint(data, pos)
            if pos + length > len(data):
                raise ValueError("length 越界")
            chunk = data[pos:pos + length]
            pos += length
            try:
                chunk_text = chunk.decode("utf-8")
                value = chunk_text if chunk_text.isprintable() else chunk.hex()
            except UnicodeDecodeError:
                value = chunk.hex()
        elif wire_type == 5:
            if pos + 4 > len(data):
                raise ValueError("fixed32 越界")
            value = data[pos:pos + 4].hex()
            pos += 4
        else:
            raise ValueError(f"不支持的 wire_type={wire_type}")
        result[str(field_no)] = value
    return result


class WulingMqttClient:
    """MQTT 连接封装。生命周期：`start()` 建立连接，`stop()` 断开并释放线程。"""

    def __init__(self, api: WulingAPI, on_push: Callable[[str, dict[str, Any]], None]) -> None:
        self._api = api
        self._on_push = on_push
        self._client: mqtt.Client | None = None
        self._topics: list[str] = []

    # ---- 生命周期 ----

    def start(self) -> None:
        """同步建立连接。应在线程池里调用，避免阻塞 HA 事件循环。"""
        auth = self._api.get_mqtt_auth()
        vin = self._api.vin
        mobile_tail = (self._api.mobile or "")[-4:]
        client_id = auth["client_id"] or f"{vin}_{mobile_tail}"

        self._topics = [t.format(vin=vin) for t in const.MQTT_TOPIC_TEMPLATES]

        # 协议版本：官方 App 的 HiveMQ Mqtt3 客户端实际跑 MQTT 3.1.1，这里显式对齐。
        protocol = mqtt.MQTTv311
        # paho 2.x 要求显式声明回调 API 版本；1.x 没有 CallbackAPIVersion，走兜底构造
        try:
            client = mqtt.Client(
                mqtt.CallbackAPIVersion.VERSION1,
                client_id=client_id,
                clean_session=True,
                protocol=protocol,
            )
        except AttributeError:
            client = mqtt.Client(
                client_id=client_id, clean_session=True, protocol=protocol
            )
        client.username_pw_set(username=auth["username"], password=auth["password"])
        client.on_connect = self._on_connect
        client.on_subscribe = self._on_subscribe
        client.on_message = self._on_message
        client.on_disconnect = self._on_disconnect

        self._client = client
        host, port = _parse_broker(auth["broker"])
        protocol_name = "3.1.1"
        _LOGGER.debug(
            "MQTT 连接 Broker：%s:%s，协议=%s，ClientID：%s，用户名：%s，密码：%s",
            host, port, protocol_name, client_id,
            const.mask_secret(auth["username"]), const.mask_secret(auth["password"]),
        )
        client.connect(host, port=port, keepalive=const.MQTT_KEEPALIVE)
        client.loop_start()

    def stop(self) -> None:
        """断开连接并停止后台循环；集成卸载时调用。"""
        if self._client is not None:
            try:
                self._client.loop_stop()
                self._client.disconnect()
            except Exception:  # 连接未建立时 disconnect 会抛错，忽略即可
                pass
            self._client = None

    # ---- paho 回调 ----

    def _on_connect(self, client: mqtt.Client, _userdata, flags, rc: int) -> None:
        # flags 为 paho 回调字典，session present 表示 Broker 是否保留了上次会话
        session_present = flags.get("session present") if isinstance(flags, dict) else None
        if rc != 0:
            # 返回码语义对齐官方 App：1=用户名密码错误，2=服务不可用，3=ClientID 不合法，
            # 4=协议版本不支持，5=未授权（账号无权限 / 来源受限）
            _LOGGER.warning(
                "MQTT 连接失败，返回码：%s（1=用户名密码错误，2=服务不可用，3=ClientID 不合法，"
                "4=协议版本不支持，5=未授权/账号无权限或来源受限），会话标志：%s",
                rc, session_present,
            )
            return
        _LOGGER.info(
            "MQTT 已连接（会话保留=%s），订阅 %d 条主题", session_present, len(self._topics)
        )
        for topic in self._topics:
            _LOGGER.debug("订阅主题：%s（QoS=%s）", topic, const.MQTT_QOS)
            client.subscribe(topic, qos=const.MQTT_QOS)

    def _on_subscribe(self, _client, _userdata, mid, granted_qos) -> None:
        """订阅回执：granted_qos 为每条主题批准的 QoS，128 表示该主题被拒绝。"""
        if any(q == 128 for q in granted_qos):
            _LOGGER.warning("MQTT 订阅被拒绝：mid=%s，批准 QoS=%s", mid, list(granted_qos))
        else:
            _LOGGER.debug("MQTT 订阅回执：mid=%s，批准 QoS=%s", mid, list(granted_qos))

    def _on_disconnect(self, _client, _userdata, rc: int) -> None:
        if rc != 0:
            _LOGGER.warning("MQTT 意外断开（返回码 %s），paho 将自动重连", rc)

    def _on_message(self, _client, _userdata, message: mqtt.MQTTMessage) -> None:
        topic = message.topic
        raw = message.payload or b""
        _LOGGER.debug(
            "收到 MQTT 报文 [%s]，%d 字节，前 64 字节 hex：%s",
            topic, len(raw), raw[:64].hex(),
        )
        try:
            payload = self._parse(raw)
        except Exception as err:  # 单条推送解析失败不影响连接
            _LOGGER.debug("MQTT 报文解析失败 [%s]：%s", topic, err)
            return
        if payload:
            # 回调异常绝不能冒泡到 paho 的收包线程，否则整个网络循环会退出（不再收推送）。
            try:
                self._on_push(topic, payload)
            except Exception:  # noqa: BLE001 - 保护 paho 网络线程
                _LOGGER.exception("MQTT 推送回调处理失败 [%s]", topic)
        else:
            _LOGGER.debug("MQTT 报文 [%s] 未能解析为结构化数据", topic)

    # ---- 报文解析 ----

    @staticmethod
    def _parse(raw: bytes) -> dict[str, Any]:
        """解密 / 解码推送报文，统一返回 dict。无法解析时返回空 dict。

        车况推送实测是 protobuf 二进制；先按 JSON / {"sd": 密文} 尝试，
        解不出来再按 protobuf wire 格式兜底解析，确保推送能触发刷新。
        """
        text = raw.decode("utf-8", errors="replace").strip()
        if text:
            try:
                plain = decrypt_body(text)
                _LOGGER.debug("报文首字符：%r，明文预览：%s", text[:1], plain[:80])
                return json.loads(plain)
            except (ValueError, KeyError, TypeError) as err:
                _LOGGER.debug("报文不是 JSON 格式，转 protobuf 兜底解析：%s", err)
        if raw:
            try:
                proto = decode_protobuf(raw)
            except ValueError as err:
                _LOGGER.debug("protobuf 解析失败：%s", err)
                return {}
            if proto:
                _LOGGER.debug("已按 protobuf 解析出 %d 个字段", len(proto))
                return proto
        return {}
