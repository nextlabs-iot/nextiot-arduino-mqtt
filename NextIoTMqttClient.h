#pragma once

// A small MQTT 3.1.1 client over any Arduino Client (WiFiClient or
// WiFiClientSecure), written for NextIoT: one connection, QoS 0 publishing,
// QoS 0/1 subscriptions, keep-alive. state() uses the numbers sketches know
// from other MQTT clients (0 connected, -4..-1 network, 1..5 broker refusals).

#include <Arduino.h>
#include <Client.h>
#include <functional>
#include <memory>

#include "NextIoTMqttPacket.h"


class NextIoTMqttClient {
 public:
  enum State : int {
    ConnectionTimeout = -4,
    ConnectionLost = -3,
    ConnectFailed = -2,
    Disconnected = -1,
    Connected = 0,
    BadProtocol = 1,
    BadClientId = 2,
    Unavailable = 3,
    BadCredentials = 4,
    Unauthorized = 5,
  };
  using Handler = std::function<void(const char* topic, const uint8_t* payload, size_t length)>;

  void setClient(Client& client) { client_ = &client; }
  void setServer(const char* host, uint16_t port) { host_ = host; port_ = port; }
  // The largest packet sent or received; false when there is no memory.
  bool setBufferSize(size_t bytes);
  size_t bufferSize() const { return bufferSize_; }
  void setKeepAlive(uint16_t seconds) { keepAliveSeconds_ = seconds; }
  // Called for every message; the topic is NUL-terminated, the payload is
  // valid only during the call. Copy what you keep; do not publish from here.
  void setCallback(Handler handler) { handler_ = handler; }

  bool connect(const char* clientId, const char* user, const char* password);
  bool connected();
  void disconnect();
  bool subscribe(const char* topic, uint8_t qos = 0);
  bool publish(const char* topic, const char* payload);
  bool publish(const char* topic, const uint8_t* payload, size_t length);
  // Keep-alive and incoming messages; call often.
  bool loop();
  int state() const { return state_; }
  // True after the broker refused a subscription (SUBACK 0x80).
  bool subscriptionRefused() const { return subscriptionRefused_; }

 private:
  bool readBytes(uint8_t* out, size_t count, uint32_t timeoutMs);
  bool readPacket(uint8_t& header, size_t& length, uint32_t timeoutMs);
  bool writeAll(const uint8_t* data, size_t length);
  void handle(uint8_t header, size_t length);

  Client* client_ = nullptr;
  const char* host_ = nullptr;
  uint16_t port_ = 1883;
  std::unique_ptr<uint8_t[]> buffer_;
  size_t bufferSize_ = 0;
  uint16_t keepAliveSeconds_ = 15;
  uint16_t nextPacketId_ = 1;
  Handler handler_;
  int state_ = Disconnected;
  uint32_t lastIn_ = 0, lastOut_ = 0;
  bool pingOutstanding_ = false;
  bool subscriptionRefused_ = false;
};
