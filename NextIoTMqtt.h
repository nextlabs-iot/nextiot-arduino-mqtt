#pragma once

// NextIoT MQTT: data and commands over one MQTT connection instead of HTTPS
// requests. Needs NextIoT Core; commands also need NextIoT Control.
//
//   #include <NextIoTCore.h>
//   #include <NextIoTMqtt.h>
//
//   NextIoTCore iot("https://iot.example.org/api/v1", "pump-001", "DEVICE_SECRET");
//   NextIoTMqtt mqtt(iot, "iot.example.org", 8883, BROKER_CA);
//
// The broker knows the device by its ID and secret and lets it use only its
// own topics. A batch leaves the outbox only when NextIoT's receipt for it
// arrives. MQTT is strict: while the broker is unreachable data waits,
// unless setHttpFallback(true) lets HTTPS carry data and commands once it
// has been out of reach for 30 s.
// Port 1883 is plain MQTT, for a local network.

#include "NextIoTCore.h"
#include "NextIoTMqttClient.h"
#include "NextIoTProtocol.h"


class NextIoTMqtt : public NextIoTModule, public NextIoTUplink {
 public:
  explicit NextIoTMqtt(NextIoTCore& iot);
  // `caPem` is the broker's CA for port 8883 (Devices > a device > Download
  // CA certificate).
  NextIoTMqtt(NextIoTCore& iot, const char* host, uint16_t port = 8883, const char* caPem = nullptr,
              const char* topicPrefix = "nextiot/devices");

  void use(const char* host, uint16_t port = 8883, const char* caPem = nullptr,
           const char* topicPrefix = "nextiot/devices");
  // Opt in to HTTP(S) data and commands while the broker is unreachable
  // (after 30 s without it, so a quick reconnect costs no HTTPS request).
  void setHttpFallback(bool enabled) { fallback_ = enabled; }
  // 0 connected; -4..-1 network (timeout, lost, failed, disconnected);
  // 1..5 the broker refused (protocol, client id, unavailable, credentials,
  // not authorized).
  int state() const { return client_.state(); }

  // NextIoTModule
  bool begin() override;
  void online() override { keep(); }
  void trust(NextIoTJsonWriter& members) override;

  // NextIoTUplink
  void keep() override;
  void poll() override { client_.loop(); }
  bool connected() override { return client_.connected(); }
  bool fallback() const override { return fallback_; }
  uint32_t downForMs() const override { return reconnect_.downFor(millis()); }
  size_t room(const char* topic) override;
  bool publish(const char* topic, const String& payload) override;
  void close() override { client_.disconnect(); }
  const String& error() const override { return error_; }
  const char* name() const override { return "mqtt"; }
  bool encrypted() const override { return port_ != 1883; }
  bool tryCa(const String& pem) override;

 private:
  bool connectNow();
  String topic(const char* suffix) const;
  void onMessage(const char* topic, const uint8_t* payload, size_t length);

  NextIoTCore& iot_;
  String host_, caPem_, prefix_ = "nextiot/devices";
  uint16_t port_ = 8883;
  bool fallback_ = false;
  bool configured_ = false;
  NextIoTReconnect reconnect_;
  String error_;
  WiFiClient plain_;
  NextIoTSecureClient secure_;
  NextIoTTrustAnchors anchors_;
  NextIoTMqttClient client_;
};
