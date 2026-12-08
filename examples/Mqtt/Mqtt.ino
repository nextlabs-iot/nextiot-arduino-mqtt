// NextIoT over MQTT: data and commands through the broker.
//
//   HTTPS (default)  each send() is one request; commands are asked for every
//                    few seconds. Simple, works through any firewall.
//   MQTT (this)      one connection stays open: sending is cheaper and
//                    commands arrive at once.
//
// The broker knows the device by its ID and secret (the same as for HTTPS)
// and lets it use only its own topics. Port 8883 is encrypted: give the
// broker's CA (Devices > a device > Connect > MQTT > Download CA certificate)
// to verify it, or nullptr to encrypt without verifying. Port 1883 is plain,
// for a local network only.
//
// Logs and updates still go over HTTPS, so the server URL is needed too.
// Needs NextIoT Core; NextIoT Control for commands.

#include <NextIoTCore.h>
#include <NextIoTControl.h>
#include <NextIoTMqtt.h>

NextIoTCore iot("https://iot.example.org/api/v1", "your-device-id", "your-device-secret");
NextIoTControl control(iot);   // commands (optional)

const char BROKER_CA[] = R"PEM(
-----BEGIN CERTIFICATE-----
...
-----END CERTIFICATE-----
)PEM";

NextIoTMqtt mqtt(iot, "mqtt.example.org", 8883, BROKER_CA);

// The on-board LED: GPIO 2 on most ESP32 boards.
#if defined(LED_BUILTIN)
const uint8_t LED_PIN = LED_BUILTIN;
#else
const uint8_t LED_PIN = 2;
#endif

unsigned long lastSent = 0;


void setup() {
  Serial.begin(115200);
  iot.setWifi("your-wifi", "your-wifi-password");
  // MQTT is strict in 0.5.1. Optional, explicit telemetry + command fallback:
  // mqtt.setHttpFallback(true);
  // Optional flash outbox (writes flash when it changes):
  // iot.setQueuePersistence(true);
  control.bindOutput("led", LED_PIN);
  if (!iot.begin()) Serial.println(iot.lastError());
}


void loop() {
  iot.loop();

  if (millis() - lastSent >= 10000) {
    lastSent = millis();
    iot.add("rssi", WiFi.RSSI());
    iot.add("free_heap", nextiotFreeHeap());
    // While the broker is unreachable the values are queued, then sent.
    if (!iot.send()) Serial.println(iot.lastError());
    Serial.println(mqtt.connected() ? "MQTT connected" : "MQTT not connected");
    Serial.println(String("Last confirmed transport: ") + iot.lastTransport());
    if (mqtt.error().length()) Serial.println(mqtt.error());
  }
}
