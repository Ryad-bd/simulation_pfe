#include <Arduino.h>
#include <WiFi.h>
#include <SPI.h>
#include <LoRa.h>
#include <ArduinoJson.h>
#include <PubSubClient.h>
#include "mbedtls/base64.h"   // bundled with ESP-IDF; no extra lib needed

// ── WiFi credentials (replace before flashing) ───────────────────────────────
#define WIFI_SSID  "JetsonHotspot"
#define WIFI_PASS  "wildfire123"

// ── MQTT broker ───────────────────────────────────────────────────────────────
#define MQTT_HOST        "10.42.0.1"
#define MQTT_PORT        1883
#define MQTT_CLIENT_ID   "esp32s3-gateway"
#define MQTT_TOPIC       "camera/tower1/chunks"
// Max MQTT message size: JSON overhead ~130 B + base64(220 B raw) ~300 B = ~430 B.
// Set buffer well above that; PubSubClient default is only 256 B.
#define MQTT_BUFFER_SIZE 1024

// ── LoRa SX1278 pins (FSPI / SPI2 on ESP32-S3) ───────────────────────────────
#define LORA_SCK   12
#define LORA_MISO  13
#define LORA_MOSI  11
#define LORA_CS    10
#define LORA_RST    9
#define LORA_DIO0   8

// ── Buffers ───────────────────────────────────────────────────────────────────
// SX1278 FIFO is 255 B max.
#define LORA_BUF_SIZE  256
// Base64 output for 255 B input = ceil(255/3)*4 = 340 B; add margin.
#define B64_BUF_SIZE   380

static uint8_t loraBuf[LORA_BUF_SIZE];
static char    b64Buf [B64_BUF_SIZE];

WiFiClient   wifiClient;
PubSubClient mqttClient(wifiClient);

// ─────────────────────────────────────────────────────────────────────────────
static void connectWiFi() {
    if (WiFi.status() == WL_CONNECTED) return;

    Serial.printf("[WIFI] Connecting to \"%s\"", WIFI_SSID);
    WiFi.mode(WIFI_STA);
    WiFi.begin(WIFI_SSID, WIFI_PASS);

    while (WiFi.status() != WL_CONNECTED) {
        delay(500);
        Serial.print('.');
    }
    Serial.printf("\n[WIFI] Connected — IP %s\n", WiFi.localIP().toString().c_str());
}

static bool connectMQTT() {
    if (mqttClient.connected()) return true;

    Serial.printf("[MQTT] Connecting to %s:%d as \"%s\" ...", MQTT_HOST, MQTT_PORT, MQTT_CLIENT_ID);
    if (mqttClient.connect(MQTT_CLIENT_ID)) {
        Serial.println(" OK");
        return true;
    }
    Serial.printf(" failed (state=%d)\n", mqttClient.state());
    return false;
}

static bool initLoRa() {
    // FSPI (SPI2) on ESP32-S3 — pins match the hardware default for this bus.
    SPI.begin(LORA_SCK, LORA_MISO, LORA_MOSI, LORA_CS);
    LoRa.setSPI(SPI);
    LoRa.setPins(LORA_CS, LORA_RST, LORA_DIO0);

    if (!LoRa.begin(433E6)) {
        Serial.println("[LORA] Init failed – check wiring");
        return false;
    }

    LoRa.setSpreadingFactor(7);     // SF7
    LoRa.setSignalBandwidth(125E3); // BW 125 kHz
    LoRa.setCodingRate4(5);         // CR 4/5  (must match transmitter)
    LoRa.enableCrc();
    return true;
}

// ─────────────────────────────────────────────────────────────────────────────
// Called when LoRa.parsePacket() returns a nonzero size.
// Packet layout (set by esp32cam_tower):
//   <JSON header>\n<raw JPEG chunk bytes>
// ─────────────────────────────────────────────────────────────────────────────
static void handleLoRaPacket(int packetSize) {
    if (packetSize <= 0 || packetSize >= LORA_BUF_SIZE) {
        Serial.printf("[LORA] Ignoring invalid packet size: %d\n", packetSize);
        return;
    }

    // ── 1. Read all bytes into buffer ─────────────────────────────────────────
    int received = 0;
    while (LoRa.available() && received < packetSize) {
        loraBuf[received++] = (uint8_t)LoRa.read();
    }

    Serial.printf("[LORA] Packet %d B  RSSI=%d dBm\n", received, LoRa.packetRssi());

    // ── 2. Locate the '\n' delimiter between JSON header and raw bytes ─────────
    int nlPos = -1;
    for (int i = 0; i < received; i++) {
        if (loraBuf[i] == '\n') { nlPos = i; break; }
    }
    if (nlPos < 0) {
        Serial.println("[WARN] No '\\n' delimiter – dropping packet");
        return;
    }

    // ── 3. Parse JSON header (bytes 0 … nlPos-1) ─────────────────────────────
    loraBuf[nlPos] = '\0';   // null-terminate for the parser (restored below)
    JsonDocument hdr;
    DeserializationError err = deserializeJson(hdr, (char*)loraBuf, nlPos);
    loraBuf[nlPos] = '\n';   // restore so loraBuf remains a clean byte array

    if (err) {
        Serial.printf("[WARN] JSON parse failed: %s – dropping packet\n", err.c_str());
        return;
    }

    const char* frame_id    = hdr["frame_id"]    | "";
    int         chunk_index = hdr["chunk_index"]  | -1;
    int         total_chunks= hdr["total_chunks"] | -1;
    int         jpeg_size   = hdr["jpeg_size"]    | -1;

    if (!frame_id[0] || chunk_index < 0 || total_chunks <= 0 || jpeg_size <= 0) {
        Serial.println("[WARN] Missing required header fields – dropping packet");
        return;
    }

    // ── 4. Locate raw chunk data (bytes nlPos+1 … received-1) ─────────────────
    const uint8_t* rawData    = loraBuf + nlPos + 1;
    const int      rawDataLen = received - nlPos - 1;

    if (rawDataLen <= 0) {
        Serial.println("[WARN] Empty data payload – dropping packet");
        return;
    }

    // ── 5. Base64-encode the raw chunk bytes ──────────────────────────────────
    size_t b64Len = 0;
    int rc = mbedtls_base64_encode(
        (unsigned char*)b64Buf, sizeof(b64Buf) - 1,
        &b64Len, rawData, (size_t)rawDataLen
    );
    if (rc != 0) {
        Serial.printf("[WARN] base64 encode failed (rc=%d, rawLen=%d) – dropping\n",
                      rc, rawDataLen);
        return;
    }
    b64Buf[b64Len] = '\0';

    // ── 6. Build MQTT JSON payload — must match subscriber.py FrameAssembler ──
    //  subscriber.py reads: frame_id (str), chunk_index (int), total_chunks (int),
    //                       jpeg_size (int), timestamp (float), gps (nullable),
    //                       data (base64 str)
    JsonDocument pub;
    pub["frame_id"]     = frame_id;
    pub["chunk_index"]  = chunk_index;
    pub["total_chunks"] = total_chunks;
    pub["jpeg_size"]    = jpeg_size;
    pub["timestamp"]    = millis() / 1000.0;  // seconds since boot (float)
    pub["gps"]          = nullptr;             // no GPS on gateway; subscriber handles null
    pub["data"]         = (const char*)b64Buf;

    // Serialise to a stack String; size is typically 400-450 B for 220-B chunks.
    String payload;
    payload.reserve(MQTT_BUFFER_SIZE / 2);
    serializeJson(pub, payload);

    // ── 7. Publish ─────────────────────────────────────────────────────────────
    if (!mqttClient.connected()) {
        Serial.println("[WARN] MQTT not connected – dropping chunk");
        return;
    }

    bool ok = mqttClient.publish(MQTT_TOPIC, payload.c_str());

    Serial.printf("[MQTT] %s  frame=%.8s  chunk %3d/%-3d  raw=%dB  b64=%dB  %s\n",
                  MQTT_TOPIC, frame_id,
                  chunk_index + 1, total_chunks,
                  rawDataLen, (int)b64Len,
                  ok ? "OK" : "FAILED (buffer overflow?)");
}

// ─────────────────────────────────────────────────────────────────────────────
void setup() {
    Serial.begin(115200);
    Serial.println("\n=== ESP32-S3 LoRa → MQTT Gateway ===");

    connectWiFi();

    mqttClient.setServer(MQTT_HOST, MQTT_PORT);
    mqttClient.setBufferSize(MQTT_BUFFER_SIZE);
    connectMQTT();

    if (!initLoRa()) {
        Serial.println("[FATAL] LoRa init failed – halting");
        while (true) delay(1000);
    }
    Serial.println("[LORA] SX1278 ready  (433 MHz, SF7, BW125 kHz) – entering RX");

    LoRa.receive();  // put SX1278 into continuous RX mode
}

void loop() {
    // ── Reconnect WiFi if dropped ─────────────────────────────────────────────
    if (WiFi.status() != WL_CONNECTED) {
        Serial.println("[WIFI] Connection lost – reconnecting");
        connectWiFi();
    }

    // ── Reconnect MQTT if dropped ─────────────────────────────────────────────
    if (!mqttClient.connected()) {
        Serial.println("[MQTT] Connection lost – reconnecting");
        if (connectMQTT()) {
            LoRa.receive();  // re-arm RX after any reconnect disruption
        } else {
            delay(2000);
            return;
        }
    }

    mqttClient.loop();  // keepalive / process ACKs

    // ── Poll for incoming LoRa packet ─────────────────────────────────────────
    int pktSize = LoRa.parsePacket();
    if (pktSize > 0) {
        handleLoRaPacket(pktSize);
        LoRa.receive();  // re-arm continuous RX after each packet read
    }
}
