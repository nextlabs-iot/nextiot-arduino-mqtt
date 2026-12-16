#include "NextIoTMqttClient.h"

#include <new>

namespace {
const uint32_t kReplyTimeoutMs = 15000;   // CONNACK after a TLS handshake
const uint32_t kPacketTimeoutMs = 5000;   // the rest of a packet already started
}  // namespace


bool NextIoTMqttClient::setBufferSize(size_t bytes) {
  if (bytes < 128) bytes = 128;
  if (bytes == bufferSize_ && buffer_) return true;
  std::unique_ptr<uint8_t[]> fresh(new (std::nothrow) uint8_t[bytes]);
  if (!fresh) return false;
  buffer_ = std::move(fresh);
  bufferSize_ = bytes;
  return true;
}


bool NextIoTMqttClient::writeAll(const uint8_t* data, size_t length) {
  size_t written = 0;
  while (written < length) {
    const size_t sent = client_->write(data + written, length - written);
    if (sent == 0) return false;
    written += sent;
  }
  lastOut_ = millis();
  return true;
}


bool NextIoTMqttClient::readBytes(uint8_t* out, size_t count, uint32_t timeoutMs) {
  size_t got = 0;
  uint32_t lastData = millis();
  while (got < count) {
    const int available = client_->available();
    if (available > 0) {
      const size_t want = count - got < static_cast<size_t>(available) ? count - got : static_cast<size_t>(available);
      const int read = client_->read(out + got, want);
      if (read > 0) {
        got += static_cast<size_t>(read);
        lastData = millis();
        continue;
      }
    }
    if (!client_->connected() || millis() - lastData > timeoutMs) return false;
    delay(1);
  }
  return true;
}


bool NextIoTMqttClient::readPacket(uint8_t& header, size_t& length, uint32_t timeoutMs) {
  if (!readBytes(&header, 1, timeoutMs)) return false;
  uint8_t lengthBytes[4];
  int used = 0;
  for (size_t i = 0; i < 4 && used == 0; ++i) {
    if (!readBytes(lengthBytes + i, 1, kPacketTimeoutMs)) return false;
    used = NextIoTMqttPacket::decodeLength(lengthBytes, i + 1, length);
    if (used < 0) return false;
  }
  if (used <= 0) return false;
  if (length > bufferSize_) {
    // Too big for the buffer: read it past and drop it.
    size_t left = length;
    while (left) {
      const size_t chunk = left < bufferSize_ ? left : bufferSize_;
      if (!readBytes(buffer_.get(), chunk, kPacketTimeoutMs)) return false;
      left -= chunk;
    }
    header = 0;  // nothing to handle
    length = 0;
    return true;
  }
  if (length && !readBytes(buffer_.get(), length, kPacketTimeoutMs)) return false;
  lastIn_ = millis();
  return true;
}


bool NextIoTMqttClient::connect(const char* clientId, const char* user, const char* password) {
  if (!client_ || !host_ || !buffer_) {
    state_ = ConnectFailed;
    return false;
  }
  if (connected()) disconnect();
  subscriptionRefused_ = false;
  pingOutstanding_ = false;
  if (!client_->connect(host_, port_)) {
    state_ = ConnectFailed;
    return false;
  }
  const size_t size = NextIoTMqttPacket::connect(buffer_.get(), bufferSize_, clientId, user, password, keepAliveSeconds_);
  if (!size || !writeAll(buffer_.get(), size)) {
    client_->stop();
    state_ = ConnectFailed;
    return false;
  }
  uint8_t header = 0;
  size_t length = 0;
  if (!readPacket(header, length, kReplyTimeoutMs)) {
    client_->stop();
    state_ = ConnectionTimeout;
    return false;
  }
  if ((header & 0xF0) != NextIoTMqttPacket::CONNACK || length != 2) {
    client_->stop();
    state_ = BadProtocol;
    return false;
  }
  const uint8_t code = buffer_[1];
  if (code != 0) {
    client_->stop();
    state_ = code <= 5 ? static_cast<int>(code) : static_cast<int>(BadProtocol);
    return false;
  }
  state_ = Connected;
  lastIn_ = lastOut_ = millis();
  return true;
}


bool NextIoTMqttClient::connected() {
  if (!client_ || state_ != Connected) return false;
  if (!client_->connected()) {
    state_ = ConnectionLost;
    client_->stop();
    return false;
  }
  return true;
}


void NextIoTMqttClient::disconnect() {
  if (client_ && state_ == Connected) {
    const uint8_t packet[2] = {NextIoTMqttPacket::DISCONNECT, 0};
    writeAll(packet, sizeof(packet));
  }
  if (client_) client_->stop();
  state_ = Disconnected;
  pingOutstanding_ = false;
}


bool NextIoTMqttClient::subscribe(const char* topic, uint8_t qos) {
  if (!topic || !connected()) return false;
  const uint16_t id = nextPacketId_++;
  if (nextPacketId_ == 0) nextPacketId_ = 1;
  const size_t size = NextIoTMqttPacket::subscribe(buffer_.get(), bufferSize_, id, topic, qos);
  return size && writeAll(buffer_.get(), size);
}


bool NextIoTMqttClient::publish(const char* topic, const char* payload) {
  return publish(topic, reinterpret_cast<const uint8_t*>(payload ? payload : ""), payload ? strlen(payload) : 0);
}


bool NextIoTMqttClient::publish(const char* topic, const uint8_t* payload, size_t length) {
  if (!topic || !connected()) return false;
  const size_t topicLength = strlen(topic);
  // The same limit as the receive buffer: what NextIoT's broker takes.
  if (NextIoTMqttPacket::publishSize(topicLength, length) > bufferSize_) return false;
  uint8_t head[7];
  const size_t headLength = NextIoTMqttPacket::publishHead(head, topicLength, length);
  if (!headLength) return false;
  if (!writeAll(head, headLength) || !writeAll(reinterpret_cast<const uint8_t*>(topic), topicLength) ||
      (length && !writeAll(payload, length))) {
    client_->stop();
    state_ = ConnectionLost;
    return false;
  }
  return true;
}


void NextIoTMqttClient::handle(uint8_t header, size_t length) {
  switch (header & 0xF0) {
    case NextIoTMqttPacket::PUBLISH: {
      NextIoTMqttPacket::Publish message;
      if (!NextIoTMqttPacket::parsePublish(header, buffer_.get(), length, message)) return;
      if (message.qos == 1) {
        const uint8_t ack[4] = {NextIoTMqttPacket::PUBACK, 2, static_cast<uint8_t>(message.packetId >> 8),
                                static_cast<uint8_t>(message.packetId & 0xFF)};
        writeAll(ack, sizeof(ack));
      }
      if (!handler_) return;
      // The topic ends where the packet id or the payload starts: move it two
      // bytes left, over its length prefix, so a NUL can end it.
      char* topic = reinterpret_cast<char*>(buffer_.get());
      memmove(topic, message.topic, message.topicLength);
      topic[message.topicLength] = '\0';
      handler_(topic, message.payload, message.payloadLength);
      return;
    }
    case NextIoTMqttPacket::PINGREQ: {
      const uint8_t pong[2] = {NextIoTMqttPacket::PINGRESP, 0};
      writeAll(pong, sizeof(pong));
      return;
    }
    case NextIoTMqttPacket::PINGRESP:
      pingOutstanding_ = false;
      return;
    case NextIoTMqttPacket::SUBACK:
      for (size_t i = 2; i < length; ++i) {
        if (buffer_[i] == 0x80) subscriptionRefused_ = true;
      }
      return;
    default:
      return;  // PUBACK etc.: nothing waits on them
  }
}


bool NextIoTMqttClient::loop() {
  if (!connected()) return false;
  const uint32_t now = millis();
  const uint32_t keepAliveMs = static_cast<uint32_t>(keepAliveSeconds_) * 1000UL;
  if (keepAliveMs && (now - lastIn_ > keepAliveMs || now - lastOut_ > keepAliveMs)) {
    if (pingOutstanding_) {
      state_ = ConnectionTimeout;
      client_->stop();
      return false;
    }
    const uint8_t ping[2] = {NextIoTMqttPacket::PINGREQ, 0};
    if (!writeAll(ping, sizeof(ping))) {
      state_ = ConnectionLost;
      client_->stop();
      return false;
    }
    lastIn_ = now;
    pingOutstanding_ = true;
  }
  // What has arrived, a few packets at a time.
  for (int handled = 0; handled < 8 && client_->available() > 0; ++handled) {
    uint8_t header = 0;
    size_t length = 0;
    if (!readPacket(header, length, kPacketTimeoutMs)) {
      state_ = ConnectionLost;
      client_->stop();
      return false;
    }
    if (header) handle(header, length);
  }
  return true;
}
