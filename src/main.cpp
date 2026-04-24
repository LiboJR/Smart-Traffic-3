// =============================================================================
//  GROUP 2 — Smart Traffic Control System
//  ESP32 DevKit C v4 | Wokwi Simulation
//  Parts A + B + C: Sensors, LEDs, ThingSpeak, Azure IoT Hub, AI Rule Engine
// =============================================================================
//
//  PIN MAP (from diagram.json)
//  ─────────────────────────────────────────────────────────────
//  Road A LEDs    : RED=13  YELLOW=12  GREEN=14
//  Road B LEDs    : RED=27  YELLOW=26  GREEN=25
//  Ultrasonic A   : TRIG=33  ECHO=32   (front sensor – Road A)
//  Ultrasonic B   : TRIG=18  ECHO=19   (front sensor – Road B)
//  Ultrasonic C   : TRIG=15  ECHO=34   (rear  sensor – Road A queue)
//  Ultrasonic D   : TRIG=4   ECHO=2    (rear  sensor – Road B queue)
// =============================================================================

// ── Libraries ────────────────────────────────────────────────────────────────
#include <Arduino.h>
#include <WiFi.h>
#include <WiFiClientSecure.h>
#include <PubSubClient.h>       // MQTT → Azure IoT Hub
#include <ThingSpeak.h>         // ThingSpeak cloud
#include <ArduinoJson.h>        // JSON payload builder
#include <time.h>               // NTP for time-of-day AI rule

// =============================================================================
//  1. WIFI CONFIG
// =============================================================================
const char* WIFI_SSID     = "Wokwi-GUEST";
const char* WIFI_PASSWORD = "";

// =============================================================================
//  2. THINGSPEAK CONFIG  (Part B)
//     Channel : 3355774
//     Write API Key from document
// =============================================================================
const unsigned long TS_CHANNEL_ID  = 3355774;
const char*         TS_WRITE_KEY   = "ONWXJ8LULVOP5I4T";
// ThingSpeak field map:
//   Field 1 → Road A front distance (cm)
//   Field 2 → Road B front distance (cm)
//   Field 3 → Road A queue distance (cm)
//   Field 4 → Road B queue distance (cm)
//   Field 5 → Road A green duration (ms)
//   Field 6 → Road B green duration (ms)
//   Field 7 → Congestion flag  (1=alert, 0=ok)
//   Field 8 → Hour of day (AI time-of-day feature)

WiFiClient tsClient;

// =============================================================================
//  3. AZURE IOT HUB CONFIG  (Part C)
//     IoT Hub hostname   : <your-hub>.azure-devices.net
//     Device ID          : traffic-sensor-01
//     SAS Token          : generate from Azure Portal → Devices → Generate SAS Token
//     Primary Key (info) : Xnr7HetFrChRVylZafxkJ5dc+VGXlHGPnoajywOoIqA=
//
//  HOW TO GET YOUR SAS TOKEN (paste result as AZURE_SAS_TOKEN below):
//    Portal  → IoT Hub → Devices → traffic-sensor-01 → Generate SAS token (365 days)
//    CLI     → az iot hub generate-sas-token --hub-name <hub> --device-id traffic-sensor-01 --duration 31536000
// =============================================================================
const char* AZURE_IOT_HOST   = "Smart-Traffic-iot.azure-devices.net"; // ← replace with your hub name
const char* AZURE_DEVICE_ID  = "traffic-sensor-01";
const char* AZURE_SAS_TOKEN  = "SharedAccessSignature sr=Smart-Traffic-iot.azure-devices.net%2Fdevices%2Ftraffic-sensor-01&sig=rWIwqC8aUKpyneVnIkWsceOaxNVyUcbp70dMfn%2FLlZk%3D&se=61776989084";      // ← SAS token only (no HostName/DeviceId)

// MQTT topics (Azure IoT Hub standard)
const char* MQTT_PUBLISH_TOPIC  = "devices/traffic-sensor-01/messages/events/";
const char* MQTT_USERNAME       = "Smart-Traffic-iot.azure-devices.net/traffic-sensor-01/?api-version=2021-04-12";
// MQTT password = the SAS token above

// Azure IoT Hub TLS root CA (Baltimore CyberTrust / DigiCert)
// For Wokwi simulation, we skip certificate verification; in production use full CA cert.
WiFiClientSecure azureClient;
PubSubClient     mqttClient(azureClient);

// =============================================================================
//  4. PIN DEFINITIONS
// =============================================================================
// Road A traffic lights
const int PIN_RED_A    = 13;
const int PIN_YELLOW_A = 12;
const int PIN_GREEN_A  = 14;

// Road B traffic lights
const int PIN_RED_B    = 27;
const int PIN_YELLOW_B = 26;
const int PIN_GREEN_B  = 25;

// Ultrasonic sensor A – Road A front
const int TRIG_A = 33;
const int ECHO_A = 32;

// Ultrasonic sensor B – Road B front
const int TRIG_B = 18;
const int ECHO_B = 19;

// Ultrasonic sensor C – Road A rear queue
const int TRIG_C = 15;
const int ECHO_C = 34;

// Ultrasonic sensor D – Road B rear queue
const int TRIG_D = 4;
const int ECHO_D = 2;

// =============================================================================
//  5. TIMING CONSTANTS  (ms)
// =============================================================================
const int YELLOW_DURATION    = 2000;   // yellow phase
const int MIN_GREEN          = 3000;   // minimum green phase
const int MAX_GREEN          = 12000;  // maximum green phase
const int THINGSPEAK_INTERVAL= 15000;  // ThingSpeak free tier: min 15 s
const int CONGESTION_THRESH  = 20;     // cm — vehicle detected if distance < this
const int QUEUE_THRESH       = 30;     // cm — long queue if rear sensor < this

// =============================================================================
//  6. GLOBAL STATE
// =============================================================================
int distFrontA = 0, distFrontB = 0;
int distQueueA = 0, distQueueB = 0;
int greenTimeA = 0, greenTimeB = 0;
bool congestionAlert = false;

unsigned long lastTsSend    = 0;
unsigned long lastAzureSend = 0;
const int AZURE_INTERVAL    = 30000;  // Send to Azure every 30 seconds (throttled)

// Simple historical traffic buffer for AI trend detection
#define HISTORY_LEN 10
int historyA[HISTORY_LEN] = {0};
int historyB[HISTORY_LEN] = {0};
int histIdx = 0;

// =============================================================================
//  7. WIFI CONNECTION
// =============================================================================
void connectWiFi() {
  Serial.print("Connecting to WiFi");
  WiFi.begin(WIFI_SSID, WIFI_PASSWORD);
  int retries = 0;
  while (WiFi.status() != WL_CONNECTED && retries < 40) {
    delay(500);
    Serial.print(".");
    retries++;
  }
  if (WiFi.status() == WL_CONNECTED) {
    Serial.println("\nWiFi connected: " + WiFi.localIP().toString());
  } else {
    Serial.println("\nWiFi FAILED – running in offline mode");
  }
}

// =============================================================================
//  8. AZURE IOT HUB CONNECTION  (Part C)
// =============================================================================
void connectAzure() {
  if (mqttClient.connected()) return;  // Already connected
  
  Serial.println("Connecting to Azure IoT Hub...");
  azureClient.setInsecure();  // For Wokwi simulation only; use CA cert in production
  mqttClient.setServer(AZURE_IOT_HOST, 8883);
  mqttClient.setBufferSize(512);

  int retries = 0;
  while (!mqttClient.connected() && retries < 3) {
    bool ok = mqttClient.connect(
      AZURE_DEVICE_ID,   // client id
      MQTT_USERNAME,     // username
      AZURE_SAS_TOKEN    // password = SAS token
    );
    if (ok) {
      Serial.println("[Azure] Connected!");
      return;
    } else {
      Serial.printf("[Azure] Connect failed (rc=%d) – retry %d/3\n",
                    mqttClient.state(), ++retries);
      delay(2000);
    }
  }
  if (!mqttClient.connected()) {
    Serial.println("[Azure] Connection timeout – will retry next cycle");
  }
}

// =============================================================================
//  9. ULTRASONIC DISTANCE MEASUREMENT
// =============================================================================
int getDistance(int trigPin, int echoPin) {
  digitalWrite(trigPin, LOW);
  delayMicroseconds(2);
  digitalWrite(trigPin, HIGH);
  delayMicroseconds(10);
  digitalWrite(trigPin, LOW);
  long duration = pulseIn(echoPin, HIGH, 30000); // 30 ms timeout
  if (duration == 0) return 400; // sensor timeout → treat as clear road
  return (int)(duration * 0.034 / 2);
}

// =============================================================================
//  10. AI RULE-BASED ENGINE  (Part C)
//  Inputs  : front distance, queue distance, time of day, rolling average
//  Output  : adjusted green duration (ms)
//
//  Rules:
//  R1 — Vehicle present (front < CONGESTION_THRESH) → extend green
//  R2 — Long queue (rear < QUEUE_THRESH)            → further extend green
//  R3 — Peak hour (7-9am, 4-7pm)                   → add 20% boost
//  R4 — Historical average high (rolling)           → add 10% boost
//  R5 — No vehicle detected                         → use minimum green
// =============================================================================
int getHour() {
  struct tm timeinfo;
  if (!getLocalTime(&timeinfo)) return 12; // default noon if NTP fails
  return timeinfo.tm_hour;
}

float rollingAverage(int* history, int len) {
  long sum = 0;
  for (int i = 0; i < len; i++) sum += history[i];
  return (float)sum / len;
}

int aiCalcGreenTime(int frontDist, int queueDist, int* history, int histLen) {
  int greenMs = MIN_GREEN;
  int hour    = getHour();

  // R1 — Vehicle present at intersection
  if (frontDist < CONGESTION_THRESH) {
    greenMs = 7000;
  }

  // R2 — Long queue building up
  if (queueDist < QUEUE_THRESH) {
    greenMs += 3000;
  }

  // R3 — Peak hour boost
  bool isPeak = (hour >= 7 && hour <= 9) || (hour >= 16 && hour <= 19);
  if (isPeak) {
    greenMs = (int)(greenMs * 1.20f);
  }

  // R4 — Rolling average congestion boost
  float avg = rollingAverage(history, histLen);
  if (avg < CONGESTION_THRESH) {
    greenMs = (int)(greenMs * 1.10f);
  }

  // R5 — No vehicle → use minimum
  if (frontDist >= CONGESTION_THRESH && queueDist >= QUEUE_THRESH) {
    greenMs = MIN_GREEN;
  }

  // Clamp to allowed range
  greenMs = constrain(greenMs, MIN_GREEN, MAX_GREEN);
  return greenMs;
}

// =============================================================================
//  11. THINGSPEAK UPLOAD  (Part B)
// =============================================================================
void sendToThingSpeak() {
  ThingSpeak.setField(1, distFrontA);
  ThingSpeak.setField(2, distFrontB);
  ThingSpeak.setField(3, distQueueA);
  ThingSpeak.setField(4, distQueueB);
  ThingSpeak.setField(5, greenTimeA);
  ThingSpeak.setField(6, greenTimeB);
  ThingSpeak.setField(7, (int)congestionAlert);
  ThingSpeak.setField(8, getHour());

  int status = ThingSpeak.writeFields(TS_CHANNEL_ID, TS_WRITE_KEY);
  if (status == 200) {
    Serial.println("ThingSpeak: OK");
  } else {
    Serial.printf("ThingSpeak: error %d\n", status);
  }
}

// =============================================================================
//  12. AZURE IOT HUB UPLOAD  (Part C)
//  Sends a JSON telemetry message via MQTT over TLS (port 8883)
// =============================================================================
void sendToAzure() {
  if (!mqttClient.connected()) {
    connectAzure();
  }

  // Determine congestion labels
  const char* statusA = (distFrontA < CONGESTION_THRESH) ? "HIGH" : "LOW";
  const char* statusB = (distFrontB < CONGESTION_THRESH) ? "HIGH" : "LOW";

  // Build JSON payload
  StaticJsonDocument<512> doc;
  doc["deviceId"]         = AZURE_DEVICE_ID;
  doc["roadA_distance"]   = distFrontA;
  doc["roadA_queue"]      = distQueueA;
  doc["roadA_status"]     = statusA;
  doc["roadA_greenMs"]    = greenTimeA;
  doc["roadB_distance"]   = distFrontB;
  doc["roadB_queue"]      = distQueueB;
  doc["roadB_status"]     = statusB;
  doc["roadB_greenMs"]    = greenTimeB;
  doc["congestionAlert"]  = congestionAlert;
  doc["hourOfDay"]        = getHour();

  char payload[512];
  serializeJson(doc, payload);

  bool ok = mqttClient.publish(MQTT_PUBLISH_TOPIC, payload);
  Serial.print("Azure IoT Hub: ");
  Serial.println(ok ? "Sent OK" : "Send FAILED");
  Serial.println(payload);
}

// =============================================================================
//  13. TRAFFIC LIGHT HELPERS
// =============================================================================
void allRed() {
  digitalWrite(PIN_RED_A,    HIGH);
  digitalWrite(PIN_YELLOW_A, LOW);
  digitalWrite(PIN_GREEN_A,  LOW);
  digitalWrite(PIN_RED_B,    HIGH);
  digitalWrite(PIN_YELLOW_B, LOW);
  digitalWrite(PIN_GREEN_B,  LOW);
}

void roadAGreen(int duration) {
  digitalWrite(PIN_RED_A,    LOW);
  digitalWrite(PIN_YELLOW_A, LOW);
  digitalWrite(PIN_GREEN_A,  HIGH);
  digitalWrite(PIN_RED_B,    HIGH);
  digitalWrite(PIN_YELLOW_B, LOW);
  digitalWrite(PIN_GREEN_B,  LOW);
  delay(duration);
}

void roadAYellow() {
  digitalWrite(PIN_GREEN_A,  LOW);
  digitalWrite(PIN_YELLOW_A, HIGH);
  delay(YELLOW_DURATION);
  digitalWrite(PIN_YELLOW_A, LOW);
  digitalWrite(PIN_RED_A,    HIGH);
}

void roadBGreen(int duration) {
  digitalWrite(PIN_RED_B,    LOW);
  digitalWrite(PIN_YELLOW_B, LOW);
  digitalWrite(PIN_GREEN_B,  HIGH);
  digitalWrite(PIN_RED_A,    HIGH);
  digitalWrite(PIN_YELLOW_A, LOW);
  digitalWrite(PIN_GREEN_A,  LOW);
  delay(duration);
}

void roadBYellow() {
  digitalWrite(PIN_GREEN_B,  LOW);
  digitalWrite(PIN_YELLOW_B, HIGH);
  delay(YELLOW_DURATION);
  digitalWrite(PIN_YELLOW_B, LOW);
  digitalWrite(PIN_RED_B,    HIGH);
}

// =============================================================================
//  14. SETUP
// =============================================================================
void setup() {
  Serial.begin(115200);
  Serial.println("\n=== Smart Traffic Control System – GROUP 2 ===");

  // LED pins
  pinMode(PIN_RED_A,    OUTPUT);
  pinMode(PIN_YELLOW_A, OUTPUT);
  pinMode(PIN_GREEN_A,  OUTPUT);
  pinMode(PIN_RED_B,    OUTPUT);
  pinMode(PIN_YELLOW_B, OUTPUT);
  pinMode(PIN_GREEN_B,  OUTPUT);

  // Ultrasonic pins
  pinMode(TRIG_A, OUTPUT); pinMode(ECHO_A, INPUT);
  pinMode(TRIG_B, OUTPUT); pinMode(ECHO_B, INPUT);
  pinMode(TRIG_C, OUTPUT); pinMode(ECHO_C, INPUT);
  pinMode(TRIG_D, OUTPUT); pinMode(ECHO_D, INPUT);

  // Safe initial state – all red
  allRed();

  // Connect to WiFi
  connectWiFi();

  // Sync time via NTP (needed for AI time-of-day rule)
  configTime(3 * 3600, 0, "pool.ntp.org"); // UTC+3 (East Africa)
  Serial.println("NTP time sync initiated...");

  // Part B – ThingSpeak
  ThingSpeak.begin(tsClient);
  Serial.println("ThingSpeak initialised.");

  // Part C – Azure IoT Hub
  connectAzure();

  Serial.println("System ready.\n");
}

// =============================================================================
//  15. MAIN LOOP
// =============================================================================
void loop() {
  // Keep MQTT alive
  if (!mqttClient.connected()) connectAzure();
  mqttClient.loop();

  // ── Read all four sensors ────────────────────────────────────────────────
  distFrontA = getDistance(TRIG_A, ECHO_A);
  distFrontB = getDistance(TRIG_B, ECHO_B);
  distQueueA = getDistance(TRIG_C, ECHO_C);
  distQueueB = getDistance(TRIG_D, ECHO_D);

  Serial.printf("Road A — front: %3d cm  queue: %3d cm\n", distFrontA, distQueueA);
  Serial.printf("Road B — front: %3d cm  queue: %3d cm\n", distFrontB, distQueueB);

  // ── Update rolling history for AI engine ────────────────────────────────
  historyA[histIdx] = distFrontA;
  historyB[histIdx] = distFrontB;
  histIdx = (histIdx + 1) % HISTORY_LEN;

  // ── AI Rule Engine → compute green durations ────────────────────────────
  greenTimeA = aiCalcGreenTime(distFrontA, distQueueA, historyA, HISTORY_LEN);
  greenTimeB = aiCalcGreenTime(distFrontB, distQueueB, historyB, HISTORY_LEN);

  Serial.printf("AI decision → Road A green: %d ms  Road B green: %d ms\n",
                greenTimeA, greenTimeB);

  // ── Congestion alert logic (Part B) ─────────────────────────────────────
  //  Alert triggers when BOTH roads are congested simultaneously
  bool congA = (distFrontA < CONGESTION_THRESH || distQueueA < QUEUE_THRESH);
  bool congB = (distFrontB < CONGESTION_THRESH || distQueueB < QUEUE_THRESH);
  congestionAlert = congA && congB;
  if (congestionAlert) {
    Serial.println("⚠  CONGESTION ALERT: Both roads at high density!");
  }

  // ── ThingSpeak upload (Part B) – throttled to every 15 s ────────────────
  unsigned long now = millis();
  if (now - lastTsSend >= THINGSPEAK_INTERVAL) {
    sendToThingSpeak();
    lastTsSend = now;
  }

  // ── Azure IoT Hub upload (Part C) – throttled to every 30 s ────────────────
  if (now - lastAzureSend >= AZURE_INTERVAL) {
    sendToAzure();
    lastAzureSend = now;
  }

  // ── Traffic light sequencing (Part A) ───────────────────────────────────
  // Phase 1: Road A gets green
  Serial.println("Phase 1: Road A → GREEN");
  roadAGreen(greenTimeA);

  // Yellow transition
  roadAYellow();

  // Phase 2: Road B gets green
  Serial.println("Phase 2: Road B → GREEN");
  roadBGreen(greenTimeB);

  // Yellow transition
  roadBYellow();

  // Brief all-red clearance
  allRed();
  delay(500);
}