# Hoval CAN-Bus Prometheus Exporter

Reads and writes Hoval heat pump data via CAN-Bus (TopTronic E protocol).
The **exporter** polls datapoints and exposes Prometheus metrics. The **importer**
provides an HTTP API for writing setpoints and parameters back to the controller.

Tested with **Hoval Belaria Pro 13** (TTE-WEZ). Should work with other Hoval heat pumps
using the TopTronic E controller family — datapoint IDs may vary.

## Features

- Active polling of 70+ datapoints (temperatures, setpoints, status, power, COP, errors, pressures, pumps)
- Internal COP + SPF from heat pump (no external power meter needed)
- Passive decoding of multi-frame U32 responses (operating hours, thermal energy)
- Own CAN address (`msg_id=6`) to avoid collisions with the Hoval Gateway
- Sentinel value filtering (0x8000 / 0xFFFF = no sensor)
- Prometheus metrics on configurable HTTP port
- YAML configuration with CLI overrides
- Systemd service with hardening (dedicated user, no root)
- Dry-run mode (listen only, no poll requests)

## Architecture

```mermaid
graph TD
    HP["Hoval heat pump<br/>(TTE-WEZ)<br/>CAN H / L / GND"] <-->|"CAN-Bus<br/>50 kbit/s"| CA["CAN adapter<br/>(SocketCAN)"]
    CA --> EX["hoval-exporter.py<br/>:9101/metrics"]
    EX -->|scrape| VM["Prometheus /<br/>VictoriaMetrics"]
```

## Quick start

### Prerequisites

- Linux host with SocketCAN interface (Raspberry Pi + CAN HAT, USB-CAN adapter, etc.)
- CAN interface configured at 50 kbit/s
- Python 3.9+

```bash
# Bring up CAN interface
sudo ip link set can0 up type can bitrate 50000

# Install dependencies
python3 -m venv venv
source venv/bin/activate
pip install python-can prometheus-client
pip install pyyaml  # optional, for config.yml support
```

### Run

```bash
# With defaults (can0, port 9101, poll every 30s)
python3 hoval-exporter.py

# Custom config
python3 hoval-exporter.py --config config.yml

# Listen-only mode (no poll requests sent)
python3 hoval-exporter.py --dry-run

# Debug logging
python3 hoval-exporter.py --log-level DEBUG

# Custom metrics port
python3 hoval-exporter.py --port 9200
```

### Verify

```bash
curl -s http://localhost:9101/metrics | grep "^hoval_" | sort
```

### Systemd service

Create a dedicated system user with CAN bus access:

```bash
sudo useradd -r -s /usr/sbin/nologin -d /opt/hoval-exporter hoval
sudo groupadd -r -f can
sudo usermod -aG can hoval

# Allow 'can' group to manage SocketCAN interfaces
echo 'SUBSYSTEM=="net", KERNEL=="can*", GROUP="can", MODE="0660"' | \
    sudo tee /etc/udev/rules.d/90-can.rules
sudo udevadm control --reload-rules
sudo udevadm trigger
```

Install the service:

```bash
# Adjust paths in hoval-exporter.service to match your installation
sudo cp hoval-exporter.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now hoval-exporter.service
```

## Configuration

See `config.yml` for all options. CLI args override config file values.

```yaml
can_interface: can0
can_bitrate: 50000
poll_interval: 30       # seconds between poll cycles
poll_delay: 0.1         # seconds between individual requests
metrics_port: 9101

# WEZ addressing — must use gateway device type
wez_device_type: 8      # 0x08 = Gateway device type
wez_device_id: 1        # Device ID (usually 1)
poll_priority: 228      # 0xE4 = Gateway priority
poll_message_id: 6      # msg_id = 6 (Gateway uses 5)
```

## CAN Protocol — Hoval TopTronic E (TTE)

### Arbitration ID (29-bit extended CAN)

```mermaid
packet-beta
  0-4: "msg_id (5bit)"
  5-12: "priority (8bit)"
  13-20: "dev_type (8bit)"
  21-28: "dev_id (8bit)"
```

Broadcast address: `dev_type=0x0F, dev_id=0xFF` → `0x0FFF`

### Payload format

```mermaid
packet-beta
  0-7: "msg_len"
  8-15: "operation (8bit)"
  16-23: "function_group (8bit)"
  24-31: "function_number (8bit)"
  32-47: "datapoint_id (16bit BE)"
  48-63: "data (0-2 byte)"
```

| Operation | Value  | Direction        |
|-----------|--------|------------------|
| GET       | `0x40` | Request → WEZ    |
| RESPONSE  | `0x42` | WEZ → Broadcast  |
| SET       | `0x46` | Request → WEZ    |

### Data types

| Type | Size   | Signed | Decoding                                      |
|------|--------|--------|-----------------------------------------------|
| U8   | 1 byte | No     | `raw[0]`                                      |
| U16  | 2 byte | No     | `int.from_bytes(raw[:2], 'big')`              |
| S16  | 2 byte | Yes    | `int.from_bytes(raw[:2], 'big', signed=True)` |
| U32  | 4 byte | No     | Multi-frame transport (see below)             |
| LIST | 1 byte | No     | Enum index, see status mappings               |

The `decimal` field specifies implicit scaling: `actual_value = raw_value × 10^(-decimal)`.

Sentinel values: S16 `0x8000` and U16 `0xFFFF` indicate "no sensor" and are filtered.

### Multi-frame transport (U32 datapoints)

U32 datapoints (operating hours, thermal energy) are transmitted as multi-frame
sequences instead of single-frame responses:

```
Start frame  (0x1F400FFF, 8 bytes):
  [flags:1][seq:1][op:1][fg:1][fn:1][dp_hi:1][dp_lo:1][data_0:1]

Continuation (0x1E800FFF, 6 bytes):
  [seq:1][data_1:1][data_2:1][data_3:1][crc_hi:1][crc_lo:1]

U32 value = [data_0, data_1, data_2, data_3] big-endian
```

- `seq` must match between start and continuation frames
- Last 2 bytes of continuation are CRC (ignored by exporter)
- These cannot be polled with single-frame GET; decoded passively

### WEZ addressing

> **Critical:** The TTE-WEZ only responds to GET requests from `dev_type=8`
> (gateway device type). The Hoval 2-TTE R2 Gateway uses `msg_id=5`
> (arb_id `0x05E40801`). This exporter uses `msg_id=6` (arb_id `0x06E40801`)
> to avoid protocol collisions. Requests with `msg_id=0x1F` or `dev_type=1`
> (as used by chrishrb/hoval-gateway for ventilation units) are silently
> ignored by the WEZ.

### Known devices on the bus

| Arb ID pattern | Device                 | Role                       |
|----------------|------------------------|----------------------------|
| `0x05E4_0801`  | Gateway (dev_type=8)   | Polls TTE-WEZ for data     |
| `0x06E4_0801`  | Exporter (dev_type=8)  | Our poll requests           |
| `0x1FC0_0FFF`  | Broadcast              | WEZ single-frame responses  |
| `0x1F40_0FFF`  | Broadcast              | Multi-frame start           |
| `0x1E80_0FFF`  | Broadcast              | Multi-frame continuation    |
| `0x1FE0_0801`  | WEZ internal           | WEZ self-polling            |

## Datapoints

### Temperatures

| Metric name                  | fg  | fn  | dp_id | Type | Dec | Unit | Description                      |
|------------------------------|-----|-----|-------|------|-----|------|----------------------------------|
| `hoval_outdoor_temp_af1`     | 0   | 0   | 0     | S16  | 1   | °C   | Outdoor sensor 1 (AF1)           |
| `hoval_mixed_flow_temp_hc1`  | 1   | 0   | 0     | S16  | 1   | °C   | Mixed flow temperature HC1       |
| `hoval_flow_temp_hc1`        | 1   | 0   | 2     | S16  | 1   | °C   | Flow temperature HC1             |
| `hoval_return_temp_hc1`      | 1   | 0   | 3     | S16  | 1   | °C   | Return temperature HC1           |
| `hoval_dhw_temp`              | 2   | 0   | 4     | S16  | 1   | °C   | Domestic hot water temperature   |
| `hoval_dhw_storage_bottom`    | 2   | 0   | 6     | S16  | 1   | °C   | DHW storage bottom sensor        |
| `hoval_dhw_circulation_temp`  | 2   | 0   | 118   | U16  | 1   | °C   | Circulation circuit temperature  |
| `hoval_return_temp`           | 60  | 254 | 29    | S16  | 1   | °C   | Return temperature               |
| `hoval_return_temp_hp`        | 10  | 1   | 8     | S16  | 1   | °C   | Return temperature heat producer |
| `hoval_flow_temp_hp`          | 10  | 1   | 7     | S16  | 1   | °C   | Flow temperature heat producer   |
| `hoval_hp_temp`               | 60  | 254 | 17    | S16  | 1   | °C   | Heat producer temperature        |
| `hoval_condenser_temp`        | 10  | 1   | 21028 | S16  | 1   | °C   | Condenser temperature            |
| `hoval_evaporator_temp`       | 10  | 1   | 21029 | S16  | 1   | °C   | Evaporator temperature           |
| `hoval_suction_gas_temp`      | 10  | 1   | 21030 | S16  | 1   | °C   | Suction gas temperature          |
| `hoval_evaporator_inlet_temp`   | 60 |254 |    84 | S16  |   1 | °C   | Evaporator inlet / source flow temp       |
| `hoval_evaporator_surface_temp` | 60 |254 |    85 | S16  |   1 | °C   | Evaporator surface / source return temp   |

### Setpoints

| Metric name                          | fg  | fn  | dp_id | Type | Dec | Unit | Description                       |
|--------------------------------------|-----|-----|-------|------|-----|------|-----------------------------------|
| `hoval_room_setpoint_hc1`            | 1   | 0   | 1001  | S16  | 1   | °C   | Room setpoint HC1                 |
| `hoval_room_temp_hc1`                | 1   | 0   | 1     | S16  | 1   | °C   | Room temperature HC1              |
| `hoval_dhw_setpoint`                 | 2   | 0   | 1004  | S16  | 1   | °C   | Hot water setpoint                |
| `hoval_heating_setpoint`             | 60  | 254 | 0     | S16  | 1   | °C   | Heating circuit flow setpoint     |
| `hoval_storage_setpoint`             | 60  | 254 | 1     | S16  | 1   | °C   | Storage tank setpoint             |
| `hoval_flow_setpoint_hc1`            | 1   | 0   | 1002  | S16  | 1   | °C   | Flow setpoint HC1                 |
| `hoval_comfort_room_setpoint_hc1`    | 1   | 0   | 3051  | S16  | 1   | °C   | Comfort room setpoint HC1         |
| `hoval_eco_room_setpoint_hc1`        | 1   | 0   | 3053  | S16  | 1   | °C   | Eco room setpoint HC1             |
| `hoval_cooling_room_setpoint_hc1`    | 1   | 0   | 3054  | S16  | 1   | °C   | Cooling room setpoint HC1         |
| `hoval_flow_setpoint_const_hc1`      | 1   | 0   | 7036  | S16  | 1   | °C   | Flow setpoint constant mode HC1   |
| `hoval_comfort_dhw_setpoint`         | 2   | 0   | 5051  | S16  | 1   | °C   | Comfort hot water setpoint        |
| `hoval_eco_dhw_setpoint`             | 2   | 0   | 5086  | U8   | 0   | °C   | Eco hot water setpoint            |
| `hoval_flow_setpoint_hp`             | 10  | 1   | 1007  | S16  | 1   | °C   | Flow setpoint heat producer       |
| `hoval_fa_flow_setpoint`             | 60  | 254 | 16    | S16  | 1   | °C   | Function automation flow setpoint |
| `hoval_fa_heating_setpoint`          | 60  | 254 | 22    | S16  | 1   | °C   | FA heating setpoint to WEZ        |
| `hoval_fa_cooling_setpoint`          | 60  | 254 | 12    | S16  | 1   | °C   | Setpoint for cooling mode         |
| `hoval_fa_storage_setpoint`          | 60  | 254 | 23    | S16  | 1   | °C   | Storage tank setpoint (FA to WEZ) |
| `hoval_fa_wez_setpoint`              | 60  | 254 | 24    | S16  | 1   | °C   | WEZ set value                     |
| `hoval_fa_switching_temp`            | 60  | 254 | 19    | S16  | 1   | °C   | Switching temp active/passive     |

### Power / Efficiency

| Metric name                      | fg | fn | dp_id | Type | Dec | Unit | Description                              |
|----------------------------------|----|----|-------|------|-----|------|------------------------------------------|
| `hoval_modulation`               | 10 |  1 | 20052 | U8   |   0 | %    | Compressor modulation                    |
| `hoval_hp_power_pct`             | 60 |254 |    30 | U8   |   0 | %    | Heat producer power (WEZ output)         |
| `hoval_hp_power_abs_pct`         | 60 |254 |    31 | U8   |   0 | %    | Absolute power                           |
| `hoval_power_limit`              | 60 |254 |     8 | S16  |   1 | %    | Power limit                              |
| `hoval_electrical_power`         | 10 |  1 | 23002 | S16  |   2 | kW   | Electrical power input (HP internal)     |
| `hoval_thermal_power_realtime`   | 10 |  1 | 23003 | S16  |   0 | kW   | Thermal power output (HP internal)       |
| `hoval_cop_internal`             | 60 |254 |    45 | U8   |   1 | -    | Coefficient of performance (COP)         |
| `hoval_spf`                      | 10 |  1 | 23008 | U8   |   1 | -    | Seasonal performance factor (SPF)        |
> **Note:** Pump speeds (`hp_pump_speed`, `main_pump_speed`), `flow_rate`, and `hp_power_setpoint`
> were removed — they consistently return 0 on the Belaria Pro 13.

### Pumps / Pressure / Mixer

| Metric name                  | fg | fn | dp_id | Type | Dec | Unit | Description                      |
|------------------------------|----|----|-------|------|-----|------|----------------------------------|
| `hoval_pump_hc1`             | 1  |  0 |  1020 | U8   |   0 | -    | Mixing circuit pump HC1 (0/1)    |
| `hoval_mixer_hc1`            | 1  |  0 |  1021 | S8   |   0 | %    | Mixer position HC1 (-100..+100)  |
| `hoval_dhw_charging_pump`    | 2  |  0 |  1066 | U8   |   0 | -    | Hot water charging pump SLP      |
| `hoval_dhw_circulation_pump` | 2  |  0 |  1065 | U8   |   0 | -    | Hot water circulation pump       |
| `hoval_water_pressure_hp`    | 10 |  1 | 20050 | S16  |   1 | bar  | Water pressure heat producer     |
| `hoval_fa_water_pressure`    | 60 |254 |    32 | S16  |   1 | bar  | Water pressure (FA)              |

> **Note on dp 23002/23003:** dp 23002 = electrical power input (decimal=2, kW),
> dp 23003 = thermal power output. Confirmed via TTE-GW-Modbus-datapoints.xlsx.

### Status

| Metric name                  | fg  | fn  | dp_id | Type | Dec | Description                |
|------------------------------|-----|-----|-------|------|-----|----------------------------|
| `hoval_status_hc1`           | 1   | 0   | 2051  | U8   | 0   | Heating circuit 1 status   |
| `hoval_status_dhw`           | 2   | 0   | 2052  | U8   | 0   | Hot water status           |
| `hoval_operating_message`    | 10  | 1   | 20053 | U8   | 0   | Operating message          |
| `hoval_operating_mode_hc1`   | 1   | 0   | 3050  | U8   | 0   | Operating mode HC1         |
| `hoval_operating_mode_dhw`   | 2   | 0   | 5050  | U8   | 0   | Operating mode hot water   |
| `hoval_operating_status_hp`  | 10  | 1   | 20051 | U8   | 0   | Heat producer status       |
| `hoval_fa_status`            | 60  | 254 | 34    | U8   | 0   | Function automation status |
| `hoval_hp_detail_status`     | 10  | 1   | 2053  | U8   | 0   | HP detail status (0=off,1=heating,2=cool,...) |
| `hoval_fa_error_code`        | 60  | 254 | 27    | U8   | 0   | Error code from controller   |
| `hoval_fa_wez_status`        | 60  | 254 | 33    | U8   | 0   | WEZ status                   |
| `hoval_error_hc1`            | 1   | 0   | 500   | U8   | 0   | Status register HC1 (255=idle) |
| `hoval_error_dhw`            | 2   | 0   | 500   | U8   | 0   | Status register DHW (255=idle, 0=Legionella heat-up running, 1=target reached) |
| `hoval_collective_fault`     | 0   | 0   | 1099  | U8   | 0   | Collective fault output (0=ok) |
| `hoval_control_strategy_hc1`  |  1 |  0 |  3032 | U8   |   0 | Control strategy HC1               |
| `hoval_smartgrid_status`      |  0 |  0 | 21090 | U8   |   0 | Smart Grid status                  |

#### Control strategy (`control_strategy_hc1`, dp 3032)

| Code | Strategy                                  |
|------|-------------------------------------------|
|    0 | Pure weather-compensated                  |
|    1 | Weather + room feedback                   |
|    2 | Pure room control                         |
|    3 | Constant flow temperature                 |
|    4 | Weather heating + constant cooling        |
|    5 | Weather + room heating + constant cooling |

#### Heating circuit status codes

| Code | Status             | Code | Status             |
|------|--------------------|------|--------------------|
| 0    | Off                | 9    | Normal cooling     |
| 1    | Normal heating     | 12   | Fault              |
| 2    | Comfort heating    | 13   | Manual             |
| 3    | Eco heating        | 22   | Cooling external   |
| 4    | Frost protection   | 23   | Heating external   |
| 5    | Forced consumption | 26   | SmartGrid priority |
| 6    | Forced reduction   |      |                    |
| 7    | Holiday            |      |                    |
| 8    | Party              |      |                    |

#### Hot water status codes

| Code | Status             | Code | Status             |
|------|--------------------|------|--------------------|
| 0    | Off                | 6    | Draw-off           |
| 1    | Normal charging    | 8    | Reduced charging   |
| 2    | Comfort charging   | 12   | SmartGrid priority |
| 5    | Fault              | 13   | SmartGrid forced   |

#### Heat producer status codes (`operating_status_hp`)

Confirmed via CAN-bus capture + [HA community](https://community.home-assistant.io/t/hoval-belaria-integration-gateway/692870)
(jgold mapping, verified by Hoval Product Management):

| Code | Status               | Code | Status                  |
|------|----------------------|------|-------------------------|
|    0 | Off                  |   11 | High pressure fault     |
|    1 | Heating              |   12 | Low pressure fault      |
|    2 | Active cooling       |   16 | Restart delay           |
|    3 | Lock                 |   17 | Energy generator block  |
|    4 | DHW charging         |   18 | Primary lead time       |
|    5 | Frost protection     |   19 | Primary run-on time     |
|    6 | HP temp too low      |   44 | MOP                     |
|    7 | HP flow too high     |   49 | Unsuccessful defrost    |
|    8 | Defrost              |   51 | Condenser pump lead time|
|    9 | Passive cooling      |   55 | Inverter/Modbus fault   |

| Code | Status                   |
|------|--------------------------|
|   72 | Groundwater frost prot.  |
|   73 | Flow rate WQ/GW circuit  |
|   77 | Compressor limitation    |
|   97 | Preheat compressor oil   |
|   98 | Cold start               |
|   99 | Machine not configured   |

**Defrost sequence:** `51` (condenser pump lead) → `8` (defrost active) → `51` (pump run-on) → `1` (back to heating).

#### SmartGrid status codes

| Code | Status                         |
|------|--------------------------------|
|    0 | Normal operation               |
|    1 | Preferred (SG-Ready 3)         |
|    2 | Blocked (SG-Ready 1)           |
|    3 | Forced acceptance (SG-Ready 4) |
|  255 | Inactive / not configured      |

#### Operating mode HC (`operating_mode_hc1`, dp 3050)

Values are sparse (from xlsx Text columns):

| Code | Mode        | Code | Mode        |
|------|-------------|------|-------------|
|    0 | Standby     |    5 | Eco         |
|    1 | Week 1      |    7 | Manual heat |
|    2 | Week 2      |    8 | Manual cool |
|    4 | Constant    |      |             |

#### Operating mode DHW (`operating_mode_dhw`, dp 5050)

| Code | Mode     |
|------|----------|
|    0 | Standby  |
|    1 | Week 1   |
|    2 | Week 2   |
|    4 | Constant |
|    6 | Eco      |

#### Operating message (`operating_message`, dp 20053)

Binary flag: 0 = compressor off, 1 = compressor running.

### Counters

| Metric name                | fg  | fn  | dp_id | Type | Dec | Unit | Description               |
|----------------------------|-----|-----|-------|------|-----|------|---------------------------|
| `hoval_operating_hours`    | 10  | 1   | 2081  | U32  | 0   | h    | Operating hours            |
| `hoval_switching_cycles`   | 10  | 1   | 2080  | U32  | 0   | -    | Switching cycles           |
| `hoval_thermal_power`      | 10  | 1   | 29051 | U32  | 1   | kW   | Current thermal power      |
| `hoval_thermal_energy`     | 10  | 1   | 29050 | U32  | 3   | MWh  | Total thermal energy       |
| `hoval_operating_hours_gt50`       | 10 |  1 |  2082 | U32  |   0 | h    | Operating hours >50%        |
| `hoval_switching_cycles_gt50`      | 10 |  1 |  2083 | U32  |   0 | -    | Switching cycles >50%       |
| `hoval_electrical_energy_total`    | 10 |  1 | 23009 | U32  |   3 | MWh  | Total electrical energy     |
| `hoval_cooling_power`              | 10 |  1 | 29053 | U32  |   1 | kW   | Current cooling power       |
| `hoval_cooling_energy`             | 10 |  1 | 29052 | U32  |   3 | MWh  | Total cooling energy        |
| `hoval_thermal_energy_fa`          | 60 |254 |    47 | U32  |   3 | MWh  | Thermal energy heating (FA) |
| `hoval_thermal_energy_dhw`         | 60 |254 |    55 | U32  |   3 | MWh  | Thermal energy DHW          |
| `hoval_thermal_energy_cooling`     | 60 |254 |    51 | U32  |   3 | MWh  | Thermal energy cooling      |

> **Note:** U32 datapoints are decoded via multi-frame transport (passive only,
> `poll=False`). They cannot be requested with single-frame GET.

### Exporter internals

| Metric name                                      | Type    | Description                        |
|--------------------------------------------------|---------|------------------------------------|
| `hoval_exporter_up`                              | Gauge   | 1 if exporter is running           |
| `hoval_exporter_last_poll_timestamp_seconds`     | Gauge   | Unix timestamp of last poll cycle  |
| `hoval_exporter_last_receive_timestamp_seconds`  | Gauge   | Last decoded CAN response          |
| `hoval_exporter_poll_errors_total`               | Counter | CAN send errors during polling     |
| `hoval_exporter_frames_received_total`           | Counter | All CAN frames received            |
| `hoval_exporter_responses_decoded_total`         | Counter | Successfully decoded TTE responses |
| `hoval_exporter_unknown_datapoints_total`        | Counter | Responses for unknown datapoints   |
| `hoval_exporter_info`                            | Gauge   | Version, interface, interval labels |

Datapoint metrics (`hoval_<name>`) are only exposed after their first decoded value.
After an exporter restart a datapoint is absent ("No data") rather than `0` until the WEZ
sends it, so `increase()` over the monotonic U32 counters does not count a 0 → lifetime-value jump.

## Adding datapoints

Edit the `DEFAULT_DATAPOINTS` list in `hoval-exporter.py`. Each entry needs:

```python
DatapointDef(
    name="my_metric",           # Prometheus metric name (prefixed with hoval_)
    function_group=10,          # fg from datapoints.csv
    function_number=1,          # fn from datapoints.csv
    datapoint_id=20052,         # dp_id from datapoints.csv
    dtype="U8",                 # S16, U8, U16, U32, LIST
    decimal=0,                  # Implicit decimal places
    unit="percent",             # For Prometheus help text
    description="My metric",   # For Prometheus help text
    poll=True,                  # False for U32 (multi-frame only)
)
```

Datapoint IDs can be found in the
[hoval-gateway datapoints.csv](https://github.com/chrishrb/hoval-gateway/blob/main/docs/datapoints.csv).
Filter for your device type (WEZ, Lüftung, etc.).

The authoritative datapoint reference is the
[official Hoval TTE-GW-Modbus-datapoints.xlsx](https://www.hoval.com/medias/TTE-GW-Modbus-datapoints.xlsx?context=bWFzdGVyfHJvb3R8MTUxMzMxOTd8YXBwbGljYXRpb24vdm5kLm9wZW54bWxmb3JtYXRzLW9mZmljZWRvY3VtZW50LnNwcmVhZHNoZWV0bWwuc2hlZXR8YUdZM0wyZ3daaTh4TURJME5qY3dNVEkxTWpZek9DOVVWRVV0UjFjdFRXOWtZblZ6TFdSaGRHRndiMmx1ZEhNdWVHeHplQXxmNTI4OWRhZjk4YjU2ZGY1N2VlZGY4NmYzODQ3ZDA3MTdmOTNmZmQwOTA2OGU1ZmI3NGVmYmNkYmZkNDQ3Yjc4&attachment=true)
(filter the "English" sheet for UnitName=WEZ, UnitId=1).
Types and decimal places in `DEFAULT_DATAPOINTS` are verified against this xlsx (V2-11-12).
Exception: `flow_setpoint_hp` (fg10/fn1/dp1007) is listed with decimal 0 in the xlsx, but the
CAN value is in 0.1 °C (raw 340 = 34.0 °C, matching `fa_wez_setpoint` and `heating_setpoint`), so
the exporter uses decimal 1. Series recorded with v2.1.0–v2.1.4 are 10× too high.

> **Note on dp_id ambiguity:** Some datapoint IDs map to different metrics
> depending on the function group context. For example, dp 22 in `Automat`
> context = "Heizung Sollwert" (S16, °C) but in `Wärmeerz.` context =
> "Drehzahl Hauptpumpe" (U8, %). The fg/fn combination resolves this.

## Grafana Dashboard

A pre-built dashboard is included: `hoval-heatpump-v2.json`

Import in Grafana: **Dashboards → Import → Upload JSON file**, then select
your Prometheus/VictoriaMetrics datasource when prompted.

The dashboard includes:

- **Overview** — stat panels for temperatures, power, status, COP, SPF, energy totals, and exporter health
- **Legionella** (Overview) — days since the storage tank bottom sensor last read 60 °C or more, looking back 14 days
  (`> 14 d` beyond that). Red from 8 days, i.e. a weekly anti-Legionella heat-up was missed. It only shows on the dashboard;
  it does not alert, and gaps in the exporter or database data count as no heat-up. Its query is a 14-day subquery;
  on plain Prometheus with many open dashboards a recording rule for the timestamp is cheaper
- **Temperature Curves** — heating circuit and DHW temps with setpoints (dashed); the DHW panel has a dashed grey line at 60 °C
- **Temperature Delta & Efficiency** — flow-return delta (heat transfer indicator), realtime thermal/electrical ratio, COP and SPF trends
- **Heat Producer Detail** — condenser, evaporator, suction gas temps + modulation
- **Power & Efficiency** — electrical/thermal power, COP, SPF, modulation
- **Outdoor Unit** — FA heating setpoint, evaporator inlet/surface temps
- **Operating Status** — status codes, operating modes (state timeline), datapoint 500 status registers.
  Despite the `hoval_error_*` metric names, datapoint 500 is not an error register: 255 is idle; on the hot water side
  it reads 0 while the controller's Legionella heat-up runs and 1 once that heat-up has reached its target, and 1 stays set
  after the heat-up window ends. A manual heat-up through operating mode and setpoint does not change it. Values 2-254
  show as "Unknown" (orange). Faults are reported by `hoval_collective_fault` and `hoval_fa_error_code`
- **Setpoints** — all configurable setpoints in one view
- **Counters** — daily operating hours, switching cycles, thermal/electrical energy (kWh) as bars over the last 7 days
  (panel-level time override, 1d min interval; bucket boundaries follow Grafana's default step alignment, i.e. UTC days),
  HP detail status, COP/SPF trends
- **Exporter Health** — frame rates and staleness (collapsed)

Single-value stat panels without sparklines use instant queries; lifetime energy totals are shown in MWh. Every panel has a fixed `id`, so links to a single panel (`viewPanel=panel-<id>`) survive a re-import; give a new panel the next free id.
Status value mappings (heating circuit, hot water, heat producer, control strategy, operating mode) follow the code tables in [Status codes](#heating-circuit-status-codes).

> **Note:** HC2/HC3/AF2 datapoints have been removed (not physically connected on single-circuit Belaria Pro 13).
> If your system has multiple heating circuits, re-add them to `DEFAULT_DATAPOINTS`.

## Troubleshooting

### No data in metrics

1. Check CAN interface: `ip link show can0` → should be UP
2. Check frames: `candump can0` → should show traffic
3. Check exporter logs: `journalctl -u hoval-exporter -n 50`
4. Check metrics: `curl localhost:9101/metrics | grep hoval_exporter_frames`
   - `frames_received_total` increasing? → CAN works, check datapoint matching
   - `frames_received_total` = 0? → CAN wiring issue
   - `unknown_datapoints_total` high? → WEZ sending DPs not in registry

### Plausibility check

| Metric                      | Expected range | Notes                  |
|-----------------------------|----------------|------------------------|
| `hoval_outdoor_temp_af1`    | -20 to +40 °C  | Depends on season      |
| `hoval_flow_temp_hc1`       | 25 to 55 °C    | Higher in cold weather |
| `hoval_dhw_temp`             | 35 to 60 °C    | ~42°C typical          |
| `hoval_return_temp*`         | 20 to 45 °C    | Always < flow temp     |
| `hoval_modulation`           | 0 to 100 %     | 0 when idle            |
| `hoval_condenser_temp`       | 25 to 60 °C    | > return temp when running |
| `hoval_electrical_power`    | 0 to 4 kW      | 0 when idle, ~1-3.5 kW typical |
| `hoval_cop_internal`        | 0 to 8         | U8 dec=1, 3-5 typical for air-source HP |
| `hoval_spf`                 | 0 to 8         | 3.5-5.0 seasonal average       |

### CAN bus errors

If `poll_errors_total` increases:
- CAN bus overloaded → increase `poll_delay`
- Wiring issue → check H/L not swapped, GND connected
- Termination mismatch → check adapter termination resistor setting

## Write API (Importer)

A separate HTTP service for writing datapoints to the heat pump via CAN-Bus.
Runs alongside the exporter on its own port (default: 9102) with its own CAN identity (`msg_id=7`).

### Quick start

```bash
# Default (localhost only, Tier 1+2 datapoints)
python3 hoval-importer.py

# With advanced datapoints (heating curve, power limits)
python3 hoval-importer.py --enable-advanced

# Dry-run (validate only, no CAN writes)
python3 hoval-importer.py --dry-run
```

### Write a value

```bash
curl -X POST http://localhost:9102/api/write \
  -H "Content-Type: application/json" \
  -d '{"name": "room_temp_hc1", "value": 21.5}'
```

### List available datapoints

```bash
curl http://localhost:9102/api/datapoints
```

### Writable datapoints

Datapoints are grouped into tiers. Tier 3 requires `--enable-advanced`.

| Tier | Name | fg | fn | dp | Type | Range | Unit |
|------|------|----|----|-----|------|-------|------|
| 1 | `room_temp_hc1` | 1 | 0 | 1 | S16 | 5–35 | °C |
| 1 | `control_strategy_hc1` | 1 | 0 | 3032 | U8 | 0–5 | enum |
| 2 | `comfort_room_setpoint_hc1` | 1 | 0 | 3051 | S16 | 10–30 | °C |
| 2 | `eco_room_setpoint_hc1` | 1 | 0 | 3053 | S16 | 5–20 | °C |
| 2 | `cooling_room_setpoint_hc1` | 1 | 0 | 3054 | S16 | 10–30 | °C |
| 2 | `comfort_dhw_setpoint` | 2 | 0 | 5051 | S16 | 10–70 | °C |
| 2 | `eco_dhw_setpoint` | 2 | 0 | 5086 | U8 | 10–70 | °C |
| 2 | `operating_mode_hc1` | 1 | 0 | 3050 | U8 | 0–8 | enum |
| 2 | `operating_mode_dhw` | 2 | 0 | 5050 | U8 | 0–6 | enum |
| 3 | `heating_curve_base_temp` | 1 | 0 | 3001 | S16 | 0–90 | °C |
| 3 | `heating_curve_design_temp` | 1 | 0 | 3013 | S16 | 10–90 | °C |
| 3 | `heating_limit_outdoor` | 1 | 0 | 3021 | S16 | -10–50 | °C |
| 3 | `max_power` | 0 | 0 | 1208 | U16 | 0–10000 | kW |
| 3 | `power_limit_factor` | 0 | 0 | 1209 | U8 | 0–100 | % |

### CAN SET frame format

Discovered by sniffing the Hoval Gateway's SET frames on the CAN bus:

```
Arb ID:  0x07E40801  (msg_id=7, priority=0xE4, dev_type=8, dev_id=1)
Payload: [0x01][0x46][fg][fn][dp_hi][dp_lo][data...]
          │     │     │   │   └─────────────── datapoint + value
          │     │     └───┴─── function group / number
          │     └── SET_REQUEST operation
          └── single-frame marker (same as GET)
```

> **Key discovery:** The length byte is `0x01` for all single-frame SET requests,
> regardless of data size. This matches the Gateway's observed behavior and differs
> from what the bit-field encoding (upper 5 bits = length) would suggest.

### Safety features

The importer validates all writes before sending:

- Value range checks per datapoint (from official Hoval XLSX)
- Rate limiting: max 1 write/second per datapoint
- Tier system: advanced parameters locked behind `--enable-advanced`
- Binds to `127.0.0.1` by default (no remote access without explicit config)

### Systemd service

```bash
sudo cp hoval-importer.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now hoval-importer.service
```

### Known CAN bus identities

| Arb ID | msg_id | Device |
|--------|--------|--------|
| `0x05E40801` | 5 | Hoval Gateway |
| `0x06E40801` | 6 | Exporter (read) |
| `0x07E40801` | 7 | Importer (write) |

## References

- [Hoval TTE-GW-Modbus-datapoints.xlsx](https://www.hoval.com/medias/TTE-GW-Modbus-datapoints.xlsx?context=bWFzdGVyfHJvb3R8MTUxMzMxOTd8YXBwbGljYXRpb24vdm5kLm9wZW54bWxmb3JtYXRzLW9mZmljZWRvY3VtZW50LnNwcmVhZHNoZWV0bWwuc2hlZXR8YUdZM0wyZ3daaTh4TURJME5qY3dNVEkxTWpZek9DOVVWRVV0UjFjdFRXOWtZblZ6TFdSaGRHRndiMmx1ZEhNdWVHeHplQXxmNTI4OWRhZjk4YjU2ZGY1N2VlZGY4NmYzODQ3ZDA3MTdmOTNmZmQwOTA2OGU1ZmI3NGVmYmNkYmZkNDQ3Yjc4&attachment=true) — Official Modbus datapoint reference (V2-11-12)
- [HA Community: Hoval Belaria Integration](https://community.home-assistant.io/t/hoval-belaria-integration-gateway/692870) — Status code mappings and Modbus TCP configs
- [chrishrb/hoval-gateway](https://github.com/chrishrb/hoval-gateway) — Hoval TTE protocol reference and datapoints CSV
- [Hoval TopTronic E documentation](https://www.hoval.com) — Controller manuals (installer access required)

## License

MIT
