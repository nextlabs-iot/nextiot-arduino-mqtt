#pragma once

// MQTT 3.1.1 packets as NextIoT uses them: CONNECT with a user and password,
// SUBSCRIBE, PUBLISH (QoS 0 out, QoS 0/1 in), PUBACK, PINGREQ/PINGRESP and
// DISCONNECT. Pure functions over byte buffers, shared by the client and
// the native tests.

#include <stddef.h>
#include <stdint.h>
#include <string.h>

namespace NextIoTMqttPacket {

constexpr uint8_t CONNECT = 0x10;
constexpr uint8_t CONNACK = 0x20;
constexpr uint8_t PUBLISH = 0x30;
constexpr uint8_t PUBACK = 0x40;
constexpr uint8_t SUBSCRIBE = 0x82;  // with its required flags
constexpr uint8_t SUBACK = 0x90;
constexpr uint8_t PINGREQ = 0xC0;
constexpr uint8_t PINGRESP = 0xD0;
constexpr uint8_t DISCONNECT = 0xE0;
constexpr size_t kMaxRemaining = 268435455;  // four length bytes

// The "remaining length" bytes; returns how many (1-4), 0 when too long.
inline size_t encodeLength(uint8_t out[4], size_t length) {
  if (length > kMaxRemaining) return 0;
  size_t used = 0;
  do {
    uint8_t digit = static_cast<uint8_t>(length % 128);
    length /= 128;
    if (length) digit |= 0x80;
    out[used++] = digit;
  } while (length);
  return used;
}

// Reads a remaining length: returns the bytes it took (1-4), 0 when more
// bytes are needed, -1 when malformed.
inline int decodeLength(const uint8_t* bytes, size_t available, size_t& length) {
  length = 0;
  size_t multiplier = 1;
  for (size_t i = 0; i < 4; ++i) {
    if (i >= available) return 0;
    length += (bytes[i] & 0x7F) * multiplier;
    if (!(bytes[i] & 0x80)) return static_cast<int>(i + 1);
    multiplier *= 128;
  }
  return -1;
}

inline size_t putString(uint8_t* out, const char* text, size_t length) {
  out[0] = static_cast<uint8_t>(length >> 8);
  out[1] = static_cast<uint8_t>(length & 0xFF);
  memcpy(out + 2, text, length);
  return length + 2;
}

// CONNECT, clean session; the whole packet's size, 0 when it does not fit.
inline size_t connect(uint8_t* out, size_t capacity, const char* clientId, const char* user,
                      const char* password, uint16_t keepAliveSeconds) {
  const size_t idLength = clientId ? strlen(clientId) : 0;
  const size_t userLength = user ? strlen(user) : 0;
  const size_t passwordLength = password ? strlen(password) : 0;
  if (idLength > 65535 || userLength > 65535 || passwordLength > 65535) return 0;
  size_t remaining = 10 + 2 + idLength;
  if (user) remaining += 2 + userLength;
  if (user && password) remaining += 2 + passwordLength;
  uint8_t length[4];
  const size_t lengthBytes = encodeLength(length, remaining);
  if (!lengthBytes || 1 + lengthBytes + remaining > capacity) return 0;
  size_t at = 0;
  out[at++] = CONNECT;
  memcpy(out + at, length, lengthBytes);
  at += lengthBytes;
  at += putString(out + at, "MQTT", 4);
  out[at++] = 4;  // protocol level 3.1.1
  uint8_t flags = 0x02;  // clean session
  if (user) flags |= 0x80;
  if (user && password) flags |= 0x40;
  out[at++] = flags;
  out[at++] = static_cast<uint8_t>(keepAliveSeconds >> 8);
  out[at++] = static_cast<uint8_t>(keepAliveSeconds & 0xFF);
  at += putString(out + at, clientId ? clientId : "", idLength);
  if (user) at += putString(out + at, user, userLength);
  if (user && password) at += putString(out + at, password, passwordLength);
  return at;
}

// SUBSCRIBE to one topic; the packet's size, 0 when it does not fit.
inline size_t subscribe(uint8_t* out, size_t capacity, uint16_t packetId, const char* topic, uint8_t qos) {
  const size_t topicLength = strlen(topic);
  if (topicLength > 65535) return 0;
  const size_t remaining = 2 + 2 + topicLength + 1;
  uint8_t length[4];
  const size_t lengthBytes = encodeLength(length, remaining);
  if (!lengthBytes || 1 + lengthBytes + remaining > capacity) return 0;
  size_t at = 0;
  out[at++] = SUBSCRIBE;
  memcpy(out + at, length, lengthBytes);
  at += lengthBytes;
  out[at++] = static_cast<uint8_t>(packetId >> 8);
  out[at++] = static_cast<uint8_t>(packetId & 0xFF);
  at += putString(out + at, topic, topicLength);
  out[at++] = qos > 1 ? 1 : qos;
  return at;
}

// The bytes of a QoS 0 PUBLISH before the topic text: type, remaining
// length, topic length. The topic and the payload follow. 0 when too long.
inline size_t publishHead(uint8_t out[7], size_t topicLength, size_t payloadLength) {
  if (topicLength > 65535 || payloadLength > kMaxRemaining) return 0;
  const size_t remaining = 2 + topicLength + payloadLength;
  uint8_t length[4];
  const size_t lengthBytes = encodeLength(length, remaining);
  if (!lengthBytes) return 0;
  out[0] = PUBLISH;
  memcpy(out + 1, length, lengthBytes);
  out[1 + lengthBytes] = static_cast<uint8_t>(topicLength >> 8);
  out[2 + lengthBytes] = static_cast<uint8_t>(topicLength & 0xFF);
  return 3 + lengthBytes;
}

// A whole QoS 0 PUBLISH packet's size.
inline size_t publishSize(size_t topicLength, size_t payloadLength) {
  uint8_t head[7];
  const size_t headLength = publishHead(head, topicLength, payloadLength);
  return headLength ? headLength + topicLength + payloadLength : 0;
}

struct Publish {
  const char* topic = nullptr;  // not NUL-terminated
  size_t topicLength = 0;
  const uint8_t* payload = nullptr;
  size_t payloadLength = 0;
  uint8_t qos = 0;
  uint16_t packetId = 0;
};

// An incoming PUBLISH's body (after the remaining length).
inline bool parsePublish(uint8_t header, const uint8_t* body, size_t length, Publish& out) {
  if ((header & 0xF0) != PUBLISH || length < 2) return false;
  out.qos = (header >> 1) & 0x03;
  if (out.qos > 1) return false;  // never subscribed above QoS 1
  out.topicLength = (static_cast<size_t>(body[0]) << 8) | body[1];
  size_t at = 2 + out.topicLength;
  if (at > length) return false;
  out.topic = reinterpret_cast<const char*>(body + 2);
  if (out.qos) {
    if (at + 2 > length) return false;
    out.packetId = static_cast<uint16_t>((body[at] << 8) | body[at + 1]);
    at += 2;
  }
  out.payload = body + at;
  out.payloadLength = length - at;
  return true;
}

}  // namespace NextIoTMqttPacket

