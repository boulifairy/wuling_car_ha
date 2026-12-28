# 五菱汽车HA集成（wuling_car_ha）

面向 Home Assistant 的五菱车联网集成：手机号 + 密码登录，拉取车辆状态、
胎压、诊断、里程，并支持门锁 / 车窗 / 尾门 / 空调等远程控车；同时接入车厂
MQTT 推送通道，状态变化可实时刷新，不必只靠定时轮询。

> 仅用于个人自用接入，不存储、不上传账号密码；凭据只保存在 HA 本地配置条目里。

## 安装

### 手动安装

1. 把仓库里的 `custom_components/wuling_car_ha` 整个文件夹复制到
   `/config/custom_components/` 目录下。
2. 重启 Home Assistant。
3. 设置 → 设备与服务 → 添加集成 → 搜索「五菱汽车HA集成」。
4. 输入五菱 App 同一账号的手机号和密码，提交即可。

### HACS（可选）

将本仓库添加到 HACS 自定义仓库，类型选「Integration」，然后在 HACS 里下载并重启。

## 选项

添加条目后，在集成「选项」里可以调整：

- **轮询间隔（秒）**：主车况 REST 轮询周期，默认 60 秒，范围 30–3600；不再区分是否在用车辆。
- **停车熄火降频**：档位在 P 且钥匙状态为“无钥匙”时，轮询自动降为每 1 小时一次；期间收到 MQTT 推送仍会立即触发刷新。
- **倒车临时加速**：挂 R 档时临时每 5 秒轮询，最多 60 秒，尽快发现已挂回 D/P/N 并停止倒车提醒。
- **低频接口**：诊断、胎压、昨日里程每 10 分钟刷新一次（与官方 App 策略一致）。
- **启用 MQTT 实时推送**：默认开启；实测车厂推送较稀疏，推送到达时会立刻触发一次刷新。
- **推送刷新优化**：MQTT 推送触发的刷新有 3 秒合并窗口（多条推送合并为一次）；若抓回的 `collectTime` 没变，依次等 2/3/5 秒补抓（最多 3 次），时间前进即停止。

## 实体一览

所有实体统一挂在同一台车辆主设备下，按用途分成若干归类组（分组只用于界面归类与图标，
不拼进实体 ID）。方位顺序统一为左前 → 右前 → 左后 → 右后；纯电车不挂载燃油 / 混动专属实体。

实体 ID 形态为 `{平台}.{前6位_后6位}_{语义key}`（例：`sensor.<前6>_<后6>_battery`、`lock.<前6>_<后6>_door_lock`），
VIN 中段不在实体 ID 中明文出现；注册表锚点 unique_id 与设备标识仍保留完整 VIN。语义 key 在平台内唯一，便于跨项目迁移整合。

| 归类组 | 实体 |
|---|---|
| 主设备（车辆） | 电量、剩余电量 kWh、纯电续航、燃油续航、油量、总里程、昨日里程、充电功率、车内温度、档位、钥匙状态、车辆位置（GPS） |
| 远程车控 | 车门锁（lock）、空调（气候实体）、车窗总开关、尾门开关、寻车、立即刷新、上电授权 |
| 动力与电池 | 电池健康度 SOH、电池状态、电压、电流、充电机电流、小电瓶电压、电池温度 avg/min/max、混动里程、平均能耗、在用车天数、动力类型、剩余充电时间 |
| 车门系统 | 车门未关、四门开闭、四门锁、尾门未关、尾门锁 |
| 车窗系统 | 车窗未关、四窗开闭、四窗开度 |
| 灯光系统 | 前雾灯、左/右转向灯、示廓灯、远光灯、近光灯 |
| 轮胎系统 | 四路胎压、四路胎温（按 locTirTemp 轮位落位）、四轮胎压报警 |
| 自检诊断 | 充电状态信号、动力/发动机温度/ABS/转向助力/电池电压/电池温度自检、电池评分、动力评分、CDU 状态、采集时间、登录账号、MQTT 推送条数、最近推送时间、MQTT/混动里程/自动空调等档案标识 |

### 空调气候实体

对接车厂 `/car/control/acc` 接口，支持：

- 开关、制冷 / 制热 / 自动模式；
- 目标温度 17–33℃，步进 1℃；
- 风量 1–7 档；
- 快速制冷（17℃ 最大风量）、快速制热（33℃ 最大风量），对应 App 快速模式；
- 回读空调状态（`acStatus`）、目标温度（`accCntTemp`）、车内当前温度（`interiorTemperature`）；`invActTemp` 为逆变器/电机温度，不并入空调面板。

## MQTT 对接说明

MQTT 通道在集成内自动完成，无需在 HA 里另外配置 MQTT 组件。对接流程：

1. **换取凭据**：REST 调用 `POST /junApi/sgmw/base/mqtt/auth`，请求体 `{"vin": "<车辆VIN>"}`，
   返回 `data.token`，该 token 同时作为 MQTT 的用户名和密码。
2. **连接 Broker**：默认 `tcp://parkingdata.sgmwcloud.com.cn:1883`（明文 TCP），
   协议版本对齐官方 App 的 HiveMQ Mqtt3 客户端，使用 MQTT 3.1.1；若接口下发 `brokerUrl` 则以返回值为准。
   ClientID 优先用接口下发值，缺省时按 `{vin}_{手机号后4位}` 拼接。
3. **订阅主题**（QoS 1，心跳 60 秒，断线自动重连）：
   - `{vin}/prod/sgmw/vehicle/app/status`
   - `{vin}/prod/sgmw/vehicle/control`
   - `{vin}/prod/sgmw/vehicle/car_check_authorize/business`
   - `{vin}/prod/sgmw/vehicle/car_parking_notify/business`
4. **消息处理**：车况推送实测是 protobuf 二进制（非 JSON），集成按 protobuf wire 格式兜底解析出字段；
   收到推送后触发一次 REST 刷新，实体状态仍以 REST 解码结果为准。
   自检诊断组另提供「推送条数」「最近推送时间」两条传感器，用于观察 MQTT 推送是否真的到达。

相关参数集中在 `custom_components/wuling_car_ha/const.py` 的 MQTT 常量里，
后期更换 Broker 或主题只需改这一处。

## 已知限制

- **能耗统计（月/年 kWh、油耗）未接入**：那套接口走独立网关，需要独立的 appKey/appSecret，
  未从客户端提取到，不猜测密钥。
- **部分仪表字段未映射**：电机温度、OBC 温度、车外温度、方向盘角度、踏板、智驾状态、
  整机上下电、充电指示灯等，在公开资料里查不到对应的原始字段名，待抓到真实报文后补。
- **风量档位服务端不下发回读**：气候实体保留最近一次设置的风量，缺省按 3 档下发。
- **控车指令不自动重试**：避免重复开锁、重复开尾门。
- **蓝牙钥匙 / NFC / 无感控车** 属于近场蓝牙握手，服务端接口无法实现，本集成不提供。

## 目录结构

```
custom_components/wuling_car_ha/
├── __init__.py        # 入口：创建 API 客户端与协调器，挂载平台
├── const.py           # 常量：域名、接口路径、刷新间隔、MQTT 参数
├── api.py             # REST 客户端：登录、加密、签名、读车况、控车、MQTT 凭据
├── mqtt.py            # MQTT 连接封装：凭据换取、订阅、消息解析
├── coordinator.py     # 协调器：轮询 + MQTT 触发刷新 + 报文解码
├── entity.py          # 实体基类：设备信息与字段读取
├── config_flow.py     # 配置流：账号密码登录与选项
├── sensor.py          # 传感器平台
├── binary_sensor.py   # 二元传感器平台
├── lock.py            # 车门锁实体
├── climate.py         # 空调气候实体（开关 / 模式 / 温度 / 风量）
├── switch.py          # 车窗 / 尾门开关
├── button.py          # 寻车 / 刷新 / 上电授权按钮
├── device_tracker.py  # 车辆位置实体
├── manifest.json
├── strings.json
└── translations/zh-Hans.json
```

### 新增一个实体的步骤

1. 在 `coordinator.py` 的 `decode()` 里补解码字段，key 见名知义。
2. 数值类在 `sensor.py` 的 `SENSORS` 登记；状态类在 `binary_sensor.py` 的 `BINARY` 登记。
3. 需要控车指令时，在 `api.py` 补对应方法，再到 `lock.py` / `climate.py` / `switch.py` / `button.py` 调用。

## 日志排查

设置 → 系统 → 日志，搜索 `wuling_car_ha`：

- `invalid_auth`：账号密码错误。
- 「低频接口 xxx 失败」：胎压 / 诊断 / 里程接口路径问题，不影响主数据。
- 「MQTT 启动失败」：凭据或 Broker 连接问题，集成自动退回纯轮询。
- 打开 DEBUG 级别后，日志会写入车况 / 诊断 / 胎压的原始报文，可用来核对未映射字段。

## 参考

协议与字段映射参考了以下开源逆向与 HA 项目的公开资料：
`forhuan/wuling`、`y5000/wuling`、`shanlanCoding/wuling-ha`、`cqrg/hack_baojun_app`。
