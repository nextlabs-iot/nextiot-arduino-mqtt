#include "NextIoTMqtt.h"

namespace {
const size_t kBufferBytes = 4096;  // what NextIoT's broker takes in one message
const uint16_t kKeepAliveSeconds = 30;
}  // namespace


NextIoTMqtt::NextIoTMqtt(NextIoTCore& iot) : iot_(iot) {
  iot_.attach(*this);
}


NextIoTMqtt::NextIoTMqtt(NextIoTCore& iot, const char* host, uint16_t port, const char* caPem, const char* topicPrefix)
    : iot_(iot) {
  iot_.attach(*this);
  use(host, port, caPem, topicPrefix);
}


void NextIoTMqtt::use(const char* host, uint16_t port, const char* caPem, const char* topicPrefix) {
  host_ = host ? host : "";
  port_ = port;
  caPem_ = caPem ? caPem : "";
  prefix_ = topicPrefix && topicPrefix[0] ? topicPrefix : "nextiot/devices";
  iot_.setUplink(host_.length() ? this : nullptr);
}


bool NextIoTMqtt::begin() {
  if (!host_.length() || !iot_.ready()) return true;
  // A CA set from the console wins over the one built in.
  caPem_ = NextIoTSettings::get(NextIoTKeys::kMqttCaRemote) == "1"
               ? NextIoTSettings::get(NextIoTKeys::kMqttCa)
               : NextIoTSettings::provision(NextIoTKeys::kMqttCa, caPem_);
  client_.setServer(host_.c_str(), port_);
  if (port_ == 1883) {
    client_.setClient(plain_);
  } else {
    nextiotConfigureTls(secure_, caPem_.c_str(), anchors_);
    client_.setClient(secure_);
  }
  if (!client_.setBufferSize(kBufferBytes)) {
    iot_.setError("Not enough memory for the MQTT buffer");
    return false;
  }
  client_.setKeepAlive(kKeepAliveSeconds);
  client_.setCallback([this](const char* topic, const uint8_t* payload, size_t length) {
    onMessage(topic, payload, length);
  });
  configured_ = true;
  return true;
}


String NextIoTMqtt::topic(const char* suffix) const {
  return prefix_ + "/" + iot_.deviceId() + "/" + suffix;
}


bool NextIoTMqtt::connectNow() {
  // The broker knows the device by its ID and secret, and lets it publish
  // only to its own topics.
  const String& id = iot_.deviceId();
  if (!client_.connect(id.c_str(), id.c_str(), iot_.deviceSecret().c_str())) {
    error_ = String("MQTT connection failed (state ") + client_.state() + ")";
    iot_.setError(error_);
    if (iot_.logsToSerial()) Serial.println(error_);
    return false;
  }
  if (!client_.subscribe(topic("commands").c_str(), 1) || !client_.subscribe(topic("telemetry/ack").c_str(), 1)) {
    error_ = "MQTT subscription request failed";
    client_.disconnect();
    iot_.setError(error_);
    return false;
  }
  error_ = "";
  iot_.uplinkConnected();
  return true;
}


void NextIoTMqtt::keep() {
  if (!configured_) return;
  if (client_.connected()) {
    client_.loop();
    if (client_.subscriptionRefused()) {
      error_ = "The broker refused this device's topics (check its MQTT access)";
      iot_.setError(error_);
    }
    return;
  }
  if (reconnect_.connectedAt) {
    // The connection that was open has ended.
    reconnect_.ended(millis());
    if (reconnect_.takenOver()) {
      error_ = String("MQTT keeps closing seconds after connecting: is another device using the ID ") +
               iot_.deviceId() + "? Next try in " + String(reconnect_.waitMs() / 1000) + " s";
      iot_.setError(error_);
      // Once per run of short connections, so the Logs tab is not flooded.
      if (reconnect_.shortInARow == 3) iot_.log(NextIoTCore::Warn, error_);
    }
  }
  const uint32_t now = millis();
  if (!reconnect_.due(now)) return;
  reconnect_.attempted(now);
  if (connectNow()) {
    reconnect_.opened(millis());
    client_.loop();
  } else {
    reconnect_.failed(millis());
  }
}


size_t NextIoTMqtt::room(const char* suffix) {
  const size_t topicLength = topic(suffix).length();
  const size_t buffer = client_.bufferSize();
  return buffer > topicLength + 7 ? buffer - topicLength - 7 : 0;
}


bool NextIoTMqtt::publish(const char* suffix, const String& payload) {
  if (!client_.publish(topic(suffix).c_str(), reinterpret_cast<const uint8_t*>(payload.c_str()), payload.length())) {
    error_ = "MQTT publish failed; unconfirmed batch kept";
    return false;
  }
  return true;
}


void NextIoTMqtt::onMessage(const char* incoming, const uint8_t* payload, size_t length) {
  if (topic("telemetry/ack") == incoming) {
    iot_.receipt(reinterpret_cast<const char*>(payload), length);
    return;
  }
  String json;
  json.reserve(length);
  json.concat(reinterpret_cast<const char*>(payload), length);
  iot_.deliver(json);
}


void NextIoTMqtt::trust(NextIoTJsonWriter& members) {
  if (!host_.length() || !encrypted()) return;
  members.field("mqtt", nextiotTrustValue(caPem_));
}


bool NextIoTMqtt::tryCa(const String& pem) {
  if (!configured_ || !encrypted()) return false;
  const String previous = caPem_;
  caPem_ = pem;
  client_.disconnect();
  nextiotConfigureTls(secure_, caPem_.c_str(), anchors_);
  if (!connectNow()) {
    caPem_ = previous;
    nextiotConfigureTls(secure_, caPem_.c_str(), anchors_);
    // Reconnect with the old CA at once (not a short connection: it was
    // closed here).
    reconnect_.connectedAt = 0;
    reconnect_.downSince = NextIoTReconnect::stamp(millis());
    reconnect_.lastAttempt = 0;
    return false;
  }
  reconnect_.opened(millis());
  if (pem.length()) {
    NextIoTSettings::put(NextIoTKeys::kMqttCa, pem);
  } else {
    NextIoTSettings::remove(NextIoTKeys::kMqttCa);
  }
  NextIoTSettings::put(NextIoTKeys::kMqttCaRemote, "1");
  return true;
}
