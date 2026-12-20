#include <Arduino.h>
#include <ArduinoJson.h>
#include <ESP8266WiFi.h>
#include <WebSocketsClient.h>
#include <coredecls.h>
#include <time.h>

#include "broker_root_cas.h"

#if __has_include("../roborock_config.h")
#include "../roborock_config.h"
#else
#include "../roborock_config.example.h"
#endif

#if !defined(SSL_BARESSL) || WEBSOCKETS_NETWORK_TYPE != NETWORK_ESP8266
#error "Roborock requires arduinoWebSockets on ESP8266 with BearSSL."
#endif

namespace
{

  constexpr uint8_t startPin = 2; // D4
  constexpr uint8_t returnToBasePin = 4; // D2
  constexpr uint32_t buttonPulseMs = 500;
  constexpr char brokerHost[] = BROKER_HOST;
  constexpr char brokerPath[] = BROKER_PATH;
  constexpr char clientHeader[] = "X-Client-ID: " BROKER_CLIENT_ID;
  constexpr char authorization[] = "Bearer " BROKER_TOKEN;
  constexpr char inTopic[] = BROKER_IN_TOPIC;
  constexpr uint64_t maxDeliveryId = 9007199254740991ULL; // JavaScript safe integer.
  constexpr size_t maxMessageSize = 1024;
  constexpr uint32_t reconnectInterval = 5000;
  constexpr uint32_t subscriptionTimeout = 15000;
  constexpr time_t earliestValidTime = 1704067200; // 2024-01-01 UTC.

  enum class BrokerSessionState
  {
    Disconnected,
    WaitingForReady,
    WaitingForSubscription,
    Subscribed
  };

  BearSSL::X509List trustAnchors;
  WebSocketsClient socket;
  BrokerSessionState session = BrokerSessionState::Disconnected;
  uint32_t sessionChangedAt = 0;
  uint32_t disconnectedAt = 0;
  bool reconnectDelay = false;
  bool restartSession = false;
  bool wifiConfigured = false;
  bool clockSynced = false;
  bool socketConfigured = false;
  bool wifiWasConnected = false;
  char textMessage[maxMessageSize];
  size_t textLength = 0;
  bool collectingText = false;

  void setSession(BrokerSessionState next)
  {
    session = next;
    sessionChangedAt = millis();
  }

  bool isJsonSpace(char c)
  {
    return c == ' ' || c == '\t' || c == '\r' || c == '\n';
  }

  bool isDigit(char c)
  {
    return c >= '0' && c <= '9';
  }

  bool take(const char *&cursor, const char *end, char c)
  {
    if (cursor == end || *cursor != c)
    {
      return false;
    }
    ++cursor;
    return true;
  }

  bool takeDigits(const char *&cursor, const char *end)
  {
    const char *start = cursor;
    while (cursor != end && isDigit(*cursor))
    {
      ++cursor;
    }
    return cursor != start;
  }

  bool takeJsonNumber(const char *&cursor, const char *end)
  {
    take(cursor, end, '-');
    if (!take(cursor, end, '0') && !takeDigits(cursor, end))
    {
      return false;
    }
    if (take(cursor, end, '.') && !takeDigits(cursor, end))
    {
      return false;
    }
    if (take(cursor, end, 'e') || take(cursor, end, 'E'))
    {
      if (!take(cursor, end, '+'))
      {
        take(cursor, end, '-');
      }
      return takeDigits(cursor, end);
    }
    return true;
  }

  bool takeUtf8Tail(const char *&cursor, const char *end, uint8_t lead)
  {
    if (lead < 0xc2 || lead > 0xf4)
    {
      return false;
    }
    const size_t length = lead < 0xe0 ? 1 : (lead < 0xf0 ? 2 : 3);
    if (static_cast<size_t>(end - cursor) < length)
    {
      return false;
    }
    const uint8_t second = static_cast<uint8_t>(*cursor);
    if ((lead == 0xe0 && second < 0xa0) || (lead == 0xed && second > 0x9f) ||
        (lead == 0xf0 && second < 0x90) || (lead == 0xf4 && second > 0x8f))
    {
      return false;
    }
    for (size_t i = 0; i < length; ++i)
    {
      if ((static_cast<uint8_t>(*cursor++) & 0xc0) != 0x80)
      {
        return false;
      }
    }
    return true;
  }

  bool takeJsonString(const char *&cursor, const char *end)
  {
    while (cursor != end)
    {
      const uint8_t c = static_cast<uint8_t>(*cursor++);
      if (c == '"')
      {
        return true;
      }
      if (c < 0x20 || (c >= 0x80 && !takeUtf8Tail(cursor, end, c)))
      {
        return false;
      }
      if (c != '\\')
      {
        continue;
      }
      if (cursor == end)
      {
        return false;
      }
      const char escape = *cursor++;
      if (escape == 'u')
      {
        for (int i = 0; i < 4; ++i)
        {
          if (cursor == end || *cursor == '\0' || !strchr("0123456789abcdefABCDEF", *cursor++))
          {
            return false;
          }
        }
      }
      else if (escape == '\0' || !strchr("\"\\/bfnrt", escape))
      {
        return false;
      }
    }
    return false;
  }

  // ArduinoJson checks the object structure. Check strict JSON tokens and that
  // the payload ends with that object, since ArduinoJson also accepts extensions.
  bool hasStrictJsonTokens(const char *cursor, const char *end)
  {
    while (cursor != end && isJsonSpace(*cursor))
    {
      ++cursor;
    }
    if (!take(cursor, end, '{'))
    {
      return false;
    }

    int depth = 1;
    while (cursor != end)
    {
      const char c = *cursor++;
      if (isJsonSpace(c) || c == ',' || c == ':')
      {
        continue;
      }
      if (c == '{' || c == '[')
      {
        ++depth;
      }
      else if (c == '}' || c == ']')
      {
        if (--depth == 0)
        {
          while (cursor != end && isJsonSpace(*cursor))
          {
            ++cursor;
          }
          return c == '}' && cursor == end;
        }
      }
      else if (c == '"')
      {
        if (!takeJsonString(cursor, end))
        {
          return false;
        }
      }
      else
      {
        --cursor;
        if (c == 't' || c == 'f' || c == 'n')
        {
          const char *keyword = c == 't' ? "true" : (c == 'f' ? "false" : "null");
          const size_t length = strlen(keyword);
          if (static_cast<size_t>(end - cursor) < length || memcmp(cursor, keyword, length) != 0)
          {
            return false;
          }
          cursor += length;
        }
        else if (!takeJsonNumber(cursor, end))
        {
          return false;
        }

        while (cursor != end && isJsonSpace(*cursor))
        {
          ++cursor;
        }
        // Bare literals and numbers are values. They cannot be unquoted keys.
        if (cursor == end || (*cursor != ',' && *cursor != '}' && *cursor != ']'))
        {
          return false;
        }
      }
    }
    return false;
  }

  bool matchesString(JsonVariantConst field, const char *expected)
  {
    const JsonString actual = field.as<JsonString>();
    const size_t length = strlen(expected);
    return !actual.isNull() && actual.size() == length &&
           memcmp(actual.c_str(), expected, length) == 0;
  }

  bool sendJson(const JsonDocument &doc)
  {
    char buffer[160];
    const size_t length = serializeJson(doc, buffer, sizeof(buffer));
    if (doc.overflowed() || length == 0 || length == sizeof(buffer) ||
        !socket.sendTXT(reinterpret_cast<uint8_t *>(buffer), length))
    {
      restartSession = true;
      return false;
    }
    return true;
  }

  void pressButton(uint8_t pin)
  {
    digitalWrite(pin, HIGH);
    delay(buttonPulseMs);
    digitalWrite(pin, LOW);
  }

  void acknowledgeDelivery(uint64_t deliveryId)
  {
    JsonDocument response;
    response["type"] = "ack";
    response["topic"] = inTopic;
    response["deliveryId"] = deliveryId;
    sendJson(response);
  }

  void handleText(const char *data, size_t length)
  {
    if (length == 0 || length > maxMessageSize || restartSession ||
        session == BrokerSessionState::Disconnected || !hasStrictJsonTokens(data, data + length))
    {
      return;
    }

    JsonDocument incoming;
    if (deserializeJson(incoming, data, length))
    {
      return;
    }
    const JsonVariantConst type = incoming["type"];
    if (session == BrokerSessionState::WaitingForReady && matchesString(type, "ready"))
    {
      JsonDocument subscription;
      subscription["type"] = "subscribe";
      subscription["topic"] = inTopic;
      if (sendJson(subscription))
      {
        setSession(BrokerSessionState::WaitingForSubscription);
      }
      return;
    }

    if (!matchesString(incoming["topic"], inTopic))
    {
      return;
    }
    if (session == BrokerSessionState::WaitingForSubscription && matchesString(type, "subscribed"))
    {
      setSession(BrokerSessionState::Subscribed);
      Serial.println(F("Roborock subscribed"));
      return;
    }
    if (session != BrokerSessionState::Subscribed || !matchesString(type, "message"))
    {
      return;
    }

    const JsonVariantConst id = incoming["deliveryId"];
    if (!id.is<uint64_t>())
    {
      return;
    }
    const uint64_t deliveryId = id.as<uint64_t>();
    if (deliveryId == 0 || deliveryId > maxDeliveryId)
    {
      return;
    }

    const JsonVariantConst payload = incoming["payload"];
    const JsonVariantConst action = payload["action"];
    const JsonVariantConst legacyCommand = payload.is<JsonObjectConst>() ? payload["type"] : payload;
    if (matchesString(action, "toggle") || (action.isNull() && matchesString(legacyCommand, "start")))
    {
      pressButton(startPin);
    }
    else if (matchesString(action, "dock") || (action.isNull() && matchesString(legacyCommand, "return_to_base")))
    {
      pressButton(returnToBasePin);
    }
    else
    {
      return;
    }

    acknowledgeDelivery(deliveryId);
  }

  void onSocketEvent(WStype_t event, uint8_t *data, size_t length)
  {
    switch (event)
    {
    case WStype_CONNECTED:
      collectingText = false;
      setSession(BrokerSessionState::WaitingForReady);
      Serial.println(F("Roborock WSS connected"));
      break;

    case WStype_DISCONNECTED:
      if (session != BrokerSessionState::Disconnected)
      {
        Serial.println(F("Roborock WSS disconnected"));
      }
      collectingText = false;
      setSession(BrokerSessionState::Disconnected);
      disconnectedAt = millis();
      reconnectDelay = true;
      break;

    case WStype_TEXT:
      collectingText = false;
      handleText(reinterpret_cast<const char *>(data), length);
      break;

    case WStype_BIN:
    case WStype_FRAGMENT_BIN_START:
      collectingText = false;
      break;

    case WStype_FRAGMENT_TEXT_START:
      collectingText = true;
      textLength = 0;
      [[fallthrough]];
    case WStype_FRAGMENT:
    case WStype_FRAGMENT_FIN:
      if (!collectingText || length > sizeof(textMessage) - textLength)
      {
        collectingText = false;
        break;
      }
      if (length != 0)
      {
        memcpy(textMessage + textLength, data, length);
        textLength += length;
      }
      if (event == WStype_FRAGMENT_FIN)
      {
        collectingText = false;
        handleText(textMessage, textLength);
      }
      break;

    default:
      break;
    }
  }

  template <size_t size>
  bool isVisibleAscii(const char (&value)[size])
  {
    if (size <= 1)
    {
      return false;
    }
    for (size_t index = 0; index < size - 1; ++index)
    {
      const unsigned char character = value[index];
      if (character < 0x21 || character > 0x7e)
      {
        return false;
      }
    }
    return true;
  }

} // namespace

void setup()
{
  digitalWrite(startPin, LOW);
  digitalWrite(returnToBasePin, LOW);
  pinMode(startPin, OUTPUT);
  pinMode(returnToBasePin, OUTPUT);

  Serial.begin(9600);
  if (WIFI_SSID[0] == '\0' || !isVisibleAscii(BROKER_TOKEN) ||
      !isVisibleAscii(brokerHost) || !isVisibleAscii(brokerPath) || brokerPath[0] != '/' ||
      !isVisibleAscii(BROKER_CLIENT_ID) || inTopic[0] == '\0')
  {
    Serial.println(F("Roborock check local Wi-Fi and broker settings"));
    return;
  }
  if (!trustAnchors.append(BROKER_ROOT_CA_PEMS) || trustAnchors.getCount() == 0)
  {
    Serial.println(F("Roborock could not load broker root CAs"));
    return;
  }

  WiFi.persistent(false);
  WiFi.mode(WIFI_STA);
  WiFi.setAutoReconnect(true);
  WiFi.begin(WIFI_SSID, WIFI_PASSWORD);
  settimeofday_cb([](bool fromSntp)
                  {
    if (fromSntp && time(nullptr) >= earliestValidTime) {
      clockSynced = true;
    } });
  wifiConfigured = true;
  Serial.println(F("Roborock waiting for Wi-Fi"));
}

void loop()
{
  delay(1);
  if (!wifiConfigured)
  {
    return;
  }
  if (WiFi.status() != WL_CONNECTED)
  {
    if (wifiWasConnected)
    {
      wifiWasConnected = false;
      socket.disconnect();
    }
    return;
  }
  if (!wifiWasConnected)
  {
    wifiWasConnected = true;
    configTime(0, 0, "time.cloudflare.com", "pool.ntp.org");
    if (!clockSynced)
    {
      Serial.println(F("Roborock waiting for SNTP"));
    }
  }
  if (!clockSynced || time(nullptr) < earliestValidTime)
  {
    return;
  }

  if (!socketConfigured)
  {
    socket.beginSslWithCA(brokerHost, 443, brokerPath, &trustAnchors, "");
    socket.setAuthorization(authorization);
    socket.setExtraHeaders(clientHeader);
    socket.setReconnectInterval(reconnectInterval);
    socket.enableHeartbeat(20000, 5000, 2);
    socket.onEvent(onSocketEvent);
    socketConfigured = true;
    Serial.println(F("Roborock clock synced, starting WSS"));
  }

  if (reconnectDelay && millis() - disconnectedAt < reconnectInterval)
  {
    return;
  }
  reconnectDelay = false;
  socket.loop();

  const bool waiting = session == BrokerSessionState::WaitingForReady ||
                       session == BrokerSessionState::WaitingForSubscription;
  if (restartSession || (waiting && millis() - sessionChangedAt >= subscriptionTimeout))
  {
    restartSession = false;
    socket.disconnect();
  }
}
