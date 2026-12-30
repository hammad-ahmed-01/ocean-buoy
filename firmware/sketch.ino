#include <WiFi.h>
#include <PubSubClient.h>
#include <esp_system.h>
#include <math.h>
#include <sys/time.h>
#include <time.h>

const char* WIFI_SSID = "Wokwi-GUEST";
const char* WIFI_PASSWORD = "";
const int WIFI_CHANNEL = 6;

const char* MQTT_HOST = "broker.hivemq.com";
const uint16_t MQTT_PORT = 1883;
const char* BUOY_ID = "buoy-001";
const char* MQTT_TOPIC = "ocean-buoy/hammad-a7c93/v1/buoy-001/telemetry";

const char* NTP_SERVER_PRIMARY = "pool.ntp.org";
const char* NTP_SERVER_SECONDARY = "time.google.com";
const time_t MIN_VALID_TIME = 1704067200;

const unsigned long PUBLISH_INTERVAL_MS = 5000;
const unsigned long MQTT_RETRY_INTERVAL_MS = 5000;
const unsigned long WIFI_RETRY_INTERVAL_MS = 15000;
const unsigned long TIME_LOG_INTERVAL_MS = 5000;

const float LATITUDE = 54.37;
const float LONGITUDE = 10.16;

WiFiClient wifiClient;
PubSubClient mqttClient(wifiClient);

char bootId[37];
char clientId[64];
unsigned long sequenceNumber = 0;

bool wifiConnected = false;
bool ntpStarted = false;
bool timeSynced = false;
bool mqttAttempted = false;

unsigned long lastWifiAttempt = 0;
unsigned long lastMqttAttempt = 0;
unsigned long lastTimeLog = 0;
unsigned long lastPublish = 0;

void generateBootId() {
  uint8_t bytes[16];
  for (int i = 0; i < 16; i++) {
    bytes[i] = esp_random() & 0xFF;
  }
  bytes[6] = (bytes[6] & 0x0F) | 0x40;
  bytes[8] = (bytes[8] & 0x3F) | 0x80;

  snprintf(bootId, sizeof(bootId),
           "%02x%02x%02x%02x-%02x%02x-%02x%02x-%02x%02x-%02x%02x%02x%02x%02x%02x",
           bytes[0], bytes[1], bytes[2], bytes[3],
           bytes[4], bytes[5], bytes[6], bytes[7],
           bytes[8], bytes[9], bytes[10], bytes[11],
           bytes[12], bytes[13], bytes[14], bytes[15]);

  snprintf(clientId, sizeof(clientId), "ocean-%s-%s", BUOY_ID, bootId);
}

void startWifi() {
  Serial.println("Connecting to WiFi...");
  WiFi.begin(WIFI_SSID, WIFI_PASSWORD, WIFI_CHANNEL);
  lastWifiAttempt = millis();
}

bool maintainWifi() {
  if (WiFi.status() == WL_CONNECTED) {
    if (!wifiConnected) {
      wifiConnected = true;
      Serial.println("WiFi connected");
    }
    if (!ntpStarted) {
      configTime(0, 0, NTP_SERVER_PRIMARY, NTP_SERVER_SECONDARY);
      ntpStarted = true;
      lastTimeLog = millis();
      Serial.println("NTP time synchronization pending");
    }
    return true;
  }

  if (wifiConnected) {
    wifiConnected = false;
    Serial.println("WiFi disconnected");
    lastWifiAttempt = millis();
  }

  if (millis() - lastWifiAttempt >= WIFI_RETRY_INTERVAL_MS) {
    WiFi.disconnect();
    startWifi();
  }
  return false;
}

bool maintainMqtt() {
  if (mqttClient.connected()) {
    mqttClient.loop();
    return true;
  }

  if (mqttAttempted && millis() - lastMqttAttempt < MQTT_RETRY_INTERVAL_MS) {
    return false;
  }

  mqttAttempted = true;
  Serial.println("Connecting to MQTT broker...");
  bool connected = mqttClient.connect(clientId);
  lastMqttAttempt = millis();

  if (connected) {
    Serial.println("MQTT connected");
  } else {
    Serial.printf("MQTT connection failed, state=%d\n", mqttClient.state());
  }
  return connected;
}

bool maintainTime() {
  if (timeSynced) {
    return true;
  }

  if (ntpStarted && time(nullptr) >= MIN_VALID_TIME) {
    timeSynced = true;
    Serial.println("NTP time synchronized");
    return true;
  }

  if (millis() - lastTimeLog >= TIME_LOG_INTERVAL_MS) {
    lastTimeLog = millis();
    Serial.println("NTP time synchronization pending");
  }
  return false;
}

bool captureObservedAt(char* output, size_t size) {
  struct timeval now;
  gettimeofday(&now, nullptr);
  if (now.tv_sec < MIN_VALID_TIME) {
    return false;
  }

  struct tm utc;
  gmtime_r(&now.tv_sec, &utc);

  char seconds[24];
  strftime(seconds, sizeof(seconds), "%Y-%m-%dT%H:%M:%S", &utc);
  snprintf(output, size, "%s.%03dZ", seconds, (int)(now.tv_usec / 1000));
  return true;
}

void publishReading() {
  char observedAt[32];
  if (!captureObservedAt(observedAt, sizeof(observedAt))) {
    timeSynced = false;
    Serial.println("NTP time synchronization pending");
    return;
  }

  unsigned long uptimeMs = millis();
  sequenceNumber++;

  float waterTemp = 12.0 + 0.5 * sin(uptimeMs / 60000.0);
  float accelZ = 9.81 + random(-600, 601) / 1000.0;

  char payload[384];
  int length = snprintf(payload, sizeof(payload),
                        "{\"schema_version\":2,"
                        "\"buoy_id\":\"%s\","
                        "\"boot_id\":\"%s\","
                        "\"seq\":%lu,"
                        "\"uptime_ms\":%lu,"
                        "\"observed_at\":\"%s\","
                        "\"water_temp_c\":%.2f,"
                        "\"latitude\":%.2f,"
                        "\"longitude\":%.2f,"
                        "\"accel_z_m_s2\":%.3f}",
                        BUOY_ID, bootId, sequenceNumber, uptimeMs, observedAt,
                        waterTemp, LATITUDE, LONGITUDE, accelZ);

  if (length < 0 || length >= (int)sizeof(payload)) {
    Serial.println("Telemetry payload too large");
    return;
  }

  if (mqttClient.publish(MQTT_TOPIC, payload)) {
    Serial.printf("Published %s\n", payload);
  } else {
    Serial.printf("Failed to publish seq=%lu\n", sequenceNumber);
  }
}

void setup() {
  Serial.begin(115200);

  WiFi.mode(WIFI_STA);
  WiFi.setAutoReconnect(true);
  startWifi();

  generateBootId();
  Serial.printf("Boot ID: %s\n", bootId);

  mqttClient.setServer(MQTT_HOST, MQTT_PORT);
  mqttClient.setBufferSize(512);
  mqttClient.setKeepAlive(60);
  mqttClient.setSocketTimeout(5);
}

void loop() {
  bool mqttReady = maintainWifi() && maintainMqtt();
  bool timeReady = maintainTime();

  if (mqttReady && timeReady && millis() - lastPublish >= PUBLISH_INTERVAL_MS) {
    lastPublish = millis();
    publishReading();
  }

  delay(10);
}
