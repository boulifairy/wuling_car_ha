"""协调器：轮询 REST 车况，挂载 MQTT 推送通道，并把原始报文解码成实体字典。

数据来源：
- 主车况 `queryDefaultCarStatus`：按配置间隔轮询（默认 60 秒）。
- 诊断 / 胎压 / 昨日里程：低频接口，默认每 10 分钟刷一次，失败不影响主数据。
- MQTT：收到车辆推送后触发一次刷新，缩短状态延迟；推送本身只做触发，
  实体状态仍以 REST 解码结果为准，避免按未确认的推送 schema 猜字段。

解码后字典的 key 即各平台实体订阅的字段名；新增实体时先在这里补解码，
再到 sensor.py / binary_sensor.py 等平台文件里登记。
"""
from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone
from typing import Any, Callable

from homeassistant.core import HomeAssistant, callback
from homeassistant.exceptions import ConfigEntryAuthFailed
from homeassistant.helpers.debounce import Debouncer
from homeassistant.helpers.event import async_call_later
from homeassistant.helpers.update_coordinator import DataUpdateCoordinator, UpdateFailed

from . import const
from .api import AuthError, CannotConnect, WulingAPI, WulingError
from .mqtt import WulingMqttClient

_LOGGER = logging.getLogger(__name__)


def _f(v: Any) -> float | None:
    if v is None or v == "":
        return None
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def _i(v: Any) -> int | None:
    f = _f(v)
    return int(f) if f is not None else None


class WulingCoordinator(DataUpdateCoordinator[dict]):
    def __init__(self, hass: HomeAssistant, api: WulingAPI,
                 interval: int, enable_mqtt: bool) -> None:
        super().__init__(
            hass, _LOGGER, name=const.DOMAIN,
            update_interval=timedelta(seconds=interval), always_update=False,
        )
        self.api = api
        self.enable_mqtt = enable_mqtt
        self._original_interval = timedelta(seconds=interval)
        self._mqtt: WulingMqttClient | None = None
        self._last_slow = datetime.min
        self._slow: dict[str, Any] = {}
        self._reverse_since: datetime | None = None
        # MQTT 推送计数与最近推送时间（内存态，重启后归零；仅用于诊断链路是否在收推送）
        self._mqtt_push_count = 0
        self._mqtt_last_push: datetime | None = None
        # MQTT 推送触发的刷新：用独立 Debouncer 绕过默认 10 秒合并窗口，
        # 多条推送在 3 秒内合并成一次；若抓回的 collect_time 未前进，5 秒后再补抓一次。
        self._push_debouncer = Debouncer(
            hass, _LOGGER, cooldown=const.PUSH_REFRESH_COOLDOWN,
            immediate=True, function=self._async_push_refresh,
        )
        self._push_followup_unsub: Callable[[], None] | None = None
        self._push_followup_attempt = 0

    @property
    def mqtt_push_count(self) -> int:
        """本次运行以来收到的 MQTT 推送条数。"""
        return self._mqtt_push_count

    @property
    def mqtt_last_push(self) -> datetime | None:
        """最近一次 MQTT 推送的本地时间，未收到过推送则为 None。"""
        return self._mqtt_last_push

    # ---------------- 生命周期 ----------------

    async def async_setup_mqtt(self) -> None:
        """首次刷新拿到 VIN 后启动 MQTT；失败仅记日志，不影响轮询。"""
        if not self.enable_mqtt or self._mqtt is not None:
            return
        _LOGGER.debug("启动 MQTT 推送通道，VIN=%s", self.api.vin)
        try:
            self._mqtt = WulingMqttClient(self.api, self._handle_push)
            await self.hass.async_add_executor_job(self._mqtt.start)
        except Exception as err:  # MQTT 凭据 / 连接失败都不应阻断集成
            _LOGGER.exception("MQTT 启动失败，退回纯轮询：%s", err)
            self._mqtt = None

    async def async_shutdown(self) -> None:
        if self._push_followup_unsub is not None:
            self._push_followup_unsub()
            self._push_followup_unsub = None
        if self._mqtt is not None:
            await self.hass.async_add_executor_job(self._mqtt.stop)
            self._mqtt = None

    @callback
    def _handle_push(self, topic: str, payload: dict[str, Any]) -> None:
        """MQTT 消息回调（paho 线程）：记录报文后异步触发一次刷新。"""
        _LOGGER.debug("收到 MQTT 推送 [%s]，解析字段：%s", topic, sorted(payload.keys()))
        _LOGGER.debug("推送报文内容：%s", payload)
        self._mqtt_push_count += 1
        self._mqtt_last_push = datetime.now(timezone.utc)
        # 本回调运行在 paho-mqtt 网络线程里，不能用 hass.async_create_task（非线程安全，
        # HA 会直接抛 RuntimeError 并杀死 MQTT 线程）；hass.add_job 可从其他线程安全调度。
        self.hass.add_job(self._async_request_push_refresh)

    async def _async_request_push_refresh(self) -> None:
        """在 HA 事件循环里请求一次推送刷新（经 3 秒合并窗口）。"""
        await self._push_debouncer.async_call()

    async def _async_push_refresh(self) -> None:
        """MQTT 推送触发的立即刷新，绕过 DataUpdateCoordinator 默认 10 秒防抖。"""
        self._cancel_push_followup()
        self._push_followup_attempt = 0
        before = (self.data or {}).get("collect_time")
        await self.async_refresh()
        after = (self.data or {}).get("collect_time")
        if before is not None and after == before:
            # 推送已到但云端 REST 还没写入新数据：短间隔补抓几次，避免干等下一轮轮询。
            self._schedule_push_followup()

    @callback
    def _cancel_push_followup(self) -> None:
        """取消尚未执行的补抓计时器。"""
        if self._push_followup_unsub is not None:
            self._push_followup_unsub()
            self._push_followup_unsub = None

    @callback
    def _schedule_push_followup(self) -> None:
        """按 PUSH_FOLLOWUP_DELAYS 安排下一次补抓；次数用完就停。"""
        self._cancel_push_followup()
        delays = const.PUSH_FOLLOWUP_DELAYS
        if self._push_followup_attempt >= len(delays):
            _LOGGER.debug(
                "推送后补抓 %d 次 collect_time 仍未变化，停止补抓，等下次推送/轮询",
                len(delays),
            )
            self._push_followup_attempt = 0
            return
        delay = delays[self._push_followup_attempt]
        self._push_followup_attempt += 1
        _LOGGER.debug(
            "MQTT 推送后 collect_time 未变，%s 秒后补抓（第 %d/%d 次）",
            delay, self._push_followup_attempt, len(delays),
        )
        self._push_followup_unsub = async_call_later(
            self.hass, delay, self._run_push_followup
        )

    @callback
    def _run_push_followup(self, _now: datetime) -> None:
        """执行一次补抓；若 collect_time 仍没变且还有次数，则继续安排下一次。"""
        self._push_followup_unsub = None
        self.hass.async_create_task(self._async_push_followup_refresh())

    async def _async_push_followup_refresh(self) -> None:
        """补抓一次；只有 collect_time 前进或次数用完才结束补抓链。"""
        before = (self.data or {}).get("collect_time")
        await self.async_refresh()
        after = (self.data or {}).get("collect_time")
        if before is not None and after == before:
            self._schedule_push_followup()
        else:
            self._push_followup_attempt = 0

    # ---------------- 数据拉取 ----------------

    def _fetch(self) -> dict:
        """在线程池里跑：主车况 + 低频接口，然后解码。"""
        main = self.api.get_status()
        now = datetime.now()
        if now - self._last_slow >= timedelta(minutes=const.SLOW_INTERVAL_MINUTES):
            for key, fn in (
                ("check", self.api.get_check),
                ("tire", self.api.get_tire),
            ):
                try:
                    self._slow[key] = fn()
                except (WulingError, CannotConnect) as err:
                    _LOGGER.debug("低频接口 %s 失败（不影响主数据）：%s", key, err)
            try:
                self._slow["yesterday"] = self.api.get_yesterday_mileage()
            except (WulingError, CannotConnect) as err:
                _LOGGER.debug("昨日里程接口失败：%s", err)
            self._last_slow = now

        decoded = self.decode(main)
        _LOGGER.debug("车况原始报文：%s", main.get("status"))
        _LOGGER.debug("诊断原始报文：%s", self._slow.get("check"))
        _LOGGER.debug("胎压原始报文：%s", self._slow.get("tire"))
        # 解码明细逐字段打出，实体状态对不上时可直接在这里核对原始取值
        non_none = sum(v is not None for v in decoded.values())
        _LOGGER.debug(
            "车况刷新完成：VIN=%s，解码字段 %d 个，有效（非空）%d 个",
            decoded.get("vin") or self.api.vin, len(decoded), non_none,
        )
        _LOGGER.debug("解码后字段明细：%s", decoded)
        return decoded

    async def _async_update_data(self) -> dict:
        try:
            data = await self.hass.async_add_executor_job(self._fetch)
        except AuthError as err:
            raise ConfigEntryAuthFailed(str(err)) from err
        except (CannotConnect, WulingError) as err:
            raise UpdateFailed(str(err)) from err
        self._apply_interval(data)
        return data

    def _apply_interval(self, data: dict) -> None:
        """按车辆状态决定轮询间隔。

        常规：统一使用配置的轮询间隔（默认 60 秒），不再分“用车中”。
        停车熄火：档位在 P 且钥匙状态为“无钥匙”时，降为 1 小时一次，
        减少厂家接口调用；期间 MQTT 推送仍会触发即时刷新。
        挂 R 档：临时每 5 秒查一次、最多 60 秒，尽快发现已挂回 D/P/N，
        避免倒车语音提醒在车辆前进后还继续响（云端档位回传有延迟）。
        """
        now = datetime.now(timezone.utc)
        gear = str(data.get("gear") or "").strip().upper()
        key_status = data.get("key_status")
        parked_off = gear.startswith("P") and key_status == "无钥匙"
        reverse_fast = False
        if gear.startswith("R"):
            if self._reverse_since is None:
                self._reverse_since = now
            reverse_fast = (
                (now - self._reverse_since).total_seconds()
                < const.REVERSE_FAST_SECONDS
            )
        else:
            self._reverse_since = None
        if parked_off:
            target = timedelta(seconds=const.PARKED_SCAN_INTERVAL)
        elif reverse_fast:
            target = timedelta(seconds=const.REVERSE_SCAN_INTERVAL)
        else:
            target = self._original_interval
        if self.update_interval != target:
            _LOGGER.debug(
                "轮询间隔：%s 秒 → %s 秒（gear=%s，key_status=%s，停车熄火=%s，倒车加速=%s）",
                self.update_interval.total_seconds() if self.update_interval else None,
                target.total_seconds(), gear, key_status, parked_off, reverse_fast,
            )
            self.update_interval = target

    # ---------------- 报文解码 ----------------

    def decode(self, main: dict) -> dict[str, Any]:
        info = main.get("info") or {}
        st = main.get("status") or {}
        check = self._slow.get("check") or {}
        tire = self._slow.get("tire") or {}
        d: dict[str, Any] = {}

        # 车辆档案
        d["vin"] = info.get("vin") or ""
        d["car_name"] = info.get("carName") or "五菱汽车"
        d["car_type"] = f"{info.get('carTypeName', '')} {info.get('model', '')}".strip()
        d["plate"] = info.get("carPlate") or ""
        d["color"] = info.get("colorName") or ""
        d["car_image"] = info.get("image") or info.get("carImage") or ""
        d["collect_time"] = st.get("collectTime") or ""

        # 电池：SOH 优先 batSOH，缺失时回退 batHealth
        d["battery"] = _f(st.get("batterySoc"))
        d["battery_soh"] = (
            _f(st.get("batSOH")) if st.get("batSOH") not in (None, "")
            else _f(st.get("batHealth"))
        )
        d["battery_status"] = st.get("batteryStatus")
        d["left_battery_power"] = _f(st.get("leftBatteryPower"))
        d["battery_voltage"] = _f(st.get("voltage"))
        d["battery_current"] = _f(st.get("current"))
        d["charger_current"] = _f(st.get("obcOtpCur"))
        d["small_battery_voltage"] = _f(st.get("lowBatVol"))
        d["battery_temp_avg"] = _f(st.get("batAvgTemp"))
        d["battery_temp_min"] = _f(st.get("batMinTemp"))
        d["battery_temp_max"] = _f(st.get("batMaxTemp"))

        # 续航 / 里程
        d["left_mileage"] = _f(st.get("leftMileage"))
        d["left_mileage_oil"] = _f(st.get("oilLeftMileage"))
        d["oil_level"] = _f(st.get("leftFuel"))
        d["mileage"] = _f(st.get("mileage"))
        d["hybrid_mileage"] = _f(st.get("hybridMileage"))
        d["avg_fuel"] = _f(st.get("avgFuel"))
        d["car_owner_day"] = _i(info.get("carOwnerDay"))
        yesterday = self._slow.get("yesterday")
        d["yesterday_mileage"] = (
            _f(yesterday) if yesterday is not None else _f(st.get("yesterMileage"))
        )

        # 充电：charging=是否在充；vecChrgingSts=充电枪是否插好（与参考项目字段对齐）
        d["charging"] = _i(st.get("charging")) == 1
        d["plugged"] = _i(st.get("vecChrgingSts")) == 1
        d["vec_charge_sts"] = (
            _i(st.get("vecChargeSts")) == 1
            if st.get("vecChargeSts") is not None else None
        )
        d["left_charge_time"] = _f(st.get("leftChargeTime"))
        d["charge_power"] = self._estimate_charge_power(st)

        # 门 / 窗 / 尾门。锁定字段统一约定：0=已锁、1=未锁
        # （主锁 doorLockStatus、分门锁 door{i}LockStatus、尾门锁 tailDoorLockStatus 语义一致）。
        d["door_lock"] = _i(st.get("doorLockStatus"))
        d["door_lock_raw"] = st.get("doorLockStatus")
        d["ac_status"] = _i(st.get("acStatus"))
        d["door_any_open"] = _i(st.get("doorOpenStatus")) == 1
        d["trunk_open"] = _i(st.get("tailDoorOpenStatus")) == 1
        d["trunk_locked"] = None
        for i in range(1, 5):
            d[f"door{i}_open"] = _i(st.get(f"door{i}OpenStatus")) == 1
            door_lock_raw = st.get(f"door{i}LockStatus")
            d[f"door{i}_locked"] = (
                _i(door_lock_raw) == 0 if door_lock_raw is not None else None
            )
            d[f"door{i}_lock_raw"] = door_lock_raw
            d[f"window{i}_open"] = _i(st.get(f"window{i}Status")) == 1
            d[f"window{i}_degree"] = _f(st.get(f"window{i}OpenDegree"))
        trunk_lock_raw = st.get("tailDoorLockStatus")
        if trunk_lock_raw is not None:
            d["trunk_locked"] = _i(trunk_lock_raw) == 0
        d["trunk_lock_raw"] = trunk_lock_raw
        d["window_any_open"] = any(d.get(f"window{i}_open") for i in range(1, 5))

        # 温度 / 空调
        d["interior_temp"] = _f(st.get("interiorTemperature"))
        d["ac_target_temp"] = _f(st.get("accCntTemp"))
        # 车内当前温度以 interiorTemperature 为准；invActTemp 为逆变器/电机温度，不并入空调面板
        d["ac_current_temp"] = _f(st.get("interiorTemperature"))

        # 档位 / 钥匙 / 动力 / 哨兵
        d["gear"] = {"10": "P", "12": "D", "13": "N", "14": "R"}.get(
            str(st.get("autoGearStatus") or ""), None)
        d["key_status"] = {"0": "无钥匙", "1": "已连接", "2": "已启动"}.get(
            str(st.get("keyStatus") or ""), None)
        # physicsEngine 码表：1=纯电，2/3/4=混动/插混，5=氢燃料；其余归 unknown（保守，不据此删实体）
        d["_powertrain"] = {1: "ev", 2: "hev", 3: "hev", 4: "hev", 5: "fcev"}.get(
            _i(info.get("physicsEngine")), "unknown")
        d["energy_kind"] = {
            1: "纯电", 2: "混动", 3: "插混", 4: "插混", 5: "氢燃料"
        }.get(_i(info.get("physicsEngine")), "未知")
        d["sentry_mode"] = (
            _i(st.get("sentryModeStatus")) == 1
            if st.get("sentryModeStatus") is not None else None
        )

        # 灯光（1=开启）
        d["light_front_fog"] = str(st.get("frontFogLight")) == "1"
        d["light_left_turn"] = str(st.get("leftTurnLight")) == "1"
        d["light_right_turn"] = str(st.get("rightTurnLight")) == "1"
        d["light_position"] = str(st.get("positionLight")) == "1"
        d["light_dip_head"] = str(st.get("dipHeadLight")) == "1"
        d["light_low_beam"] = str(st.get("lowBeamLight")) == "1"

        # 胎压（>100 视为 kPa，转 bar）
        tire_positions = ("lf", "rf", "lr", "rr")
        tire_stat_map = {
            "lf": "lfTirPrStat", "rf": "rfTirPrStat",
            "lr": "lrTirPrStat", "rr": "rrTirPrStat",
        }
        tire_press_map = {
            "lf": "lfTirPrsVal", "rf": "rfTirPrVal",
            "lr": "lrTirPrVal", "rr": "rrTirPrVal",
        }
        for pos in tire_positions:
            v = _f(tire.get(tire_press_map[pos]))
            if v is not None and v > 100:
                v = round(v / 100, 2)
            d[f"tire_pressure_{pos}"] = v
            stat = tire.get(tire_stat_map[pos])
            d[f"tire_status_{pos}"] = None if stat is None else str(stat) == "1"

        # 胎温：接口只回传当前测温轮位（locTirTemp 0=左前 1=右前 2=左后 3=右后）和温度 tirTemp，
        # 把温度落到对应轮位上，其余轮位保持 None。
        tire_temp_val = _f(tire.get("tirTemp"))
        tire_pos = _i(tire.get("locTirTemp"))
        for idx, pos in enumerate(tire_positions):
            d[f"tire_temp_{pos}"] = tire_temp_val if tire_pos == idx else None
        d["tire_temp"] = tire_temp_val

        # 诊断：1=正常，0=异常；无数据保持 None，不假装「正常」
        diag_ok = (
            "engine_power_ok", "engine_temp_ok", "abs_ok",
            "power_steering_ok", "battery_check_ok", "battery_temp_ok",
        )
        if check:
            d["engine_power_ok"] = _i(check.get("enginePow")) in (None, 1)
            d["engine_temp_ok"] = _i(check.get("engineTemp")) in (None, 1)
            d["abs_ok"] = _i(check.get("absio")) in (None, 0)
            d["power_steering_ok"] = _i(check.get("pwrStrIo")) in (None, 0)
            d["battery_check_ok"] = _i(check.get("batVol")) in (None, 1)
            d["battery_temp_ok"] = _i(check.get("batTemp")) in (None, 1)
            d["battery_score"] = check.get("batScore")
            d["engine_score"] = check.get("engineScore")
            d["cdu_state"] = check.get("cduState")
        else:
            for key in diag_ok:
                d[key] = None
            d["battery_score"] = d["engine_score"] = d["cdu_state"] = None

        # 车辆档案扩展标识（统一转成布尔或 None）。
        # 报文 info 里是驼峰键（finishBind / supportMqtt …），这里显式映射，避免按蛇形键取不到值。
        info_flags = (
            ("has_more_car", "hasMoreCar"),
            ("finish_bind", "finishBind"),
            ("is_auth_identity", "isAuthIdentity"),
            ("support_mqtt", "supportMqtt"),
            ("support_hybrid_mileage", "supportHybridMileage"),
            ("support_auto_air", "supportAutoAir"),
        )
        for flag, raw_key in info_flags:
            raw = info.get(raw_key)
            d[flag] = None if raw is None else str(raw) in ("1", "true", "True", "yes", "Y")

        # 位置：0,0 视为没有定位
        lat, lon = _f(st.get("latitude")), _f(st.get("longitude"))
        d["latitude"] = lat if lat and abs(lat) > 0.0001 else None
        d["longitude"] = lon if lon and abs(lon) > 0.0001 else None
        return d

    @staticmethod
    def _estimate_charge_power(st: dict) -> float | None:
        """优先用下发的充电功率；缺省时用电压×电流估算，避开服务端占位值。"""
        power = _f(st.get("chargePower"))
        if power and power > 0:
            return power
        v, c = _f(st.get("voltage")), _f(st.get("current"))
        if not v or not c:
            return None
        v, c = abs(v), abs(c)
        # 340~360V 且 45~55A 是服务端默认占位值，不能拿来估算
        if 340 <= v <= 360 and 45 <= c <= 55:
            return None
        return round(v * c / 1000, 2)

    @property
    def vin(self) -> str:
        return (self.data or {}).get("vin") or self.api.vin

    @property
    def powertrain(self) -> str:
        """动力大类：ev 纯电 / hev 混动（含插混）/ fcev 氢燃料 / unknown 未知。"""
        return (self.data or {}).get("_powertrain", "unknown")
