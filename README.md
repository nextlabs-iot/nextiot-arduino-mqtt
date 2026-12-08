# NextIoT MQTT

[![CI](https://github.com/nextlabs-iot/nextiot-arduino-mqtt/actions/workflows/ci.yml/badge.svg)](https://github.com/nextlabs-iot/nextiot-arduino-mqtt/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/nextlabs-iot/nextiot-arduino-mqtt?sort=semver)](https://github.com/nextlabs-iot/nextiot-arduino-mqtt/releases)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

Data and commands over one MQTT connection instead of HTTPS requests. The MQTT
client (3.1.1, TLS) is part of this library. A batch leaves the outbox only
after NextIoT's receipt. Needs **NextIoT Core**; commands also need **NextIoT
Control**.

```cpp
#include <NextIoTCore.h>
#include <NextIoTControl.h>
#include <NextIoTMqtt.h>

NextIoTCore iot("https://iot.example.org/api/v1", "pump-001", "DEVICE-SECRET");
NextIoTControl control(iot);
NextIoTMqtt mqtt(iot, "mqtt.example.org", 8883, brokerCa);

void setup() {
  iot.setWifi("my-wifi", "my-password");
  control.bindOutput("relay", 5);
  iot.begin();
}

void loop() {
  iot.loop();
}
```

## Install

1. Arduino IDE: **Tools > Manage Libraries...**, search for **NextIoT** and
   install NextIoTCore, NextIoTMqtt (and NextIoTControl for commands). The Library Manager offers NextIoTCore along with any
   module that needs it.
2. Or download the zips, from **NextIoT > Libraries** or from each library's
   [releases](https://github.com/nextlabs-iot/nextiot-arduino-mqtt/releases), and add each with
   **Sketch > Include Library > Add .ZIP Library...**
3. Boards: *esp32* by Espressif 3.x, *esp8266* 3.1, *Raspberry Pi
   Pico/RP2040/RP2350* by Earle F. Philhower 6.5 or newer (Pico W, Pico 2 W), or
   *Arduino UNO R4 Boards* 1.6 or newer (UNO R4 WiFi).

No library from anyone else is needed: JSON, MQTT and the Ed25519 check are
part of the NextIoT libraries; the rest comes with the board package.

Install either the modules or the all-in-one **NextIoT** library (NextIoT for Arduino), not both:
they share file names, and Arduino would pick one of the two copies.

## What it does

| Call | |
|---|---|
| `NextIoTMqtt(iot, host, port = 8883, caPem = nullptr, prefix = "nextiot/devices")` | Use MQTT for data and commands |
| `use(host, port, caPem, prefix)` | The same, later (before `begin()`) |
| `setHttpFallback(enabled)` | Send over HTTPS while MQTT is down; off by default |
| `state()` | The MQTT client state (0 = connected) |

The device ID and secret are the MQTT user name and password. The broker's CA
comes from the sketch, from `nextiot ca` over Serial, or from the console's
Certificates page (with NextIoT OTA's `NextIoTCaChanges`).

## Examples

| Example | Shows |
|---|---|
| Mqtt | Data and commands over MQTT |

The full guide (every option, the wire protocol, troubleshooting) is the README of **NextIoT for Arduino**, the all-in-one library; the calls are the same there.
