#include <Arduino.h>
#include <SPI.h>
#include <LoRa.h>
#include <ArduinoJson.h>
#include "esp_camera.h"

// ── AI-Thinker ESP32-CAM pin map ──────────────────────────────────────────────
#define PWDN_GPIO_NUM   32
#define RESET_GPIO_NUM  -1
#define XCLK_GPIO_NUM    0
#define SIOD_GPIO_NUM   26
#define SIOC_GPIO_NUM   27
#define Y9_GPIO_NUM     35
#define Y8_GPIO_NUM     34
#define Y7_GPIO_NUM     39
#define Y6_GPIO_NUM     36
#define Y5_GPIO_NUM     21
#define Y4_GPIO_NUM     19
#define Y3_GPIO_NUM     18
#define Y2_GPIO_NUM      5
#define VSYNC_GPIO_NUM  25
#define HREF_GPIO_NUM   23
#define PCLK_GPIO_NUM   22

// ── LoRa SX1278 pin map ───────────────────────────────────────────────────────
#define LORA_SCK    13
#define LORA_MISO   12
#define LORA_MOSI   15
#define LORA_CS      2
#define LORA_RST     4
#define LORA_DIO0   16

// ── Tunable constants ─────────────────────────────────────────────────────────
// NOTE: SX1278 FIFO is 255 bytes max. The JSON header occupies ~50–80 bytes,
// leaving ~175–205 bytes for data. Reduce CHUNK_SIZE if the receiver reports
// truncated packets (safe value: 170).
#define CHUNK_SIZE           220
#define CAPTURE_INTERVAL_MS  30000UL
#define INTER_PACKET_DELAY   100   // ms guard time between LoRa packets

// ── LoRa SPI instance (HSPI with custom pins) ─────────────────────────────────
SPIClass loraSPI(HSPI);

// ─────────────────────────────────────────────────────────────────────────────
static bool initCamera() {
    camera_config_t cfg;
    cfg.ledc_channel  = LEDC_CHANNEL_0;
    cfg.ledc_timer    = LEDC_TIMER_0;
    cfg.pin_d0        = Y2_GPIO_NUM;
    cfg.pin_d1        = Y3_GPIO_NUM;
    cfg.pin_d2        = Y4_GPIO_NUM;
    cfg.pin_d3        = Y5_GPIO_NUM;
    cfg.pin_d4        = Y6_GPIO_NUM;
    cfg.pin_d5        = Y7_GPIO_NUM;
    cfg.pin_d6        = Y8_GPIO_NUM;
    cfg.pin_d7        = Y9_GPIO_NUM;
    cfg.pin_xclk      = XCLK_GPIO_NUM;
    cfg.pin_pclk      = PCLK_GPIO_NUM;
    cfg.pin_vsync     = VSYNC_GPIO_NUM;
    cfg.pin_href      = HREF_GPIO_NUM;
    cfg.pin_sscb_sda  = SIOD_GPIO_NUM;
    cfg.pin_sscb_scl  = SIOC_GPIO_NUM;
    cfg.pin_pwdn      = PWDN_GPIO_NUM;
    cfg.pin_reset     = RESET_GPIO_NUM;
    cfg.xclk_freq_hz  = 20000000;
    cfg.pixel_format  = PIXFORMAT_JPEG;
    cfg.frame_size    = FRAMESIZE_VGA;   // 640×480
    // NOTE: esp32-camera jpeg_quality range is 0–63 (lower = better quality).
    // 85 is outside that range; if images look degraded, try values 10–20.
    cfg.jpeg_quality  = 10;
    cfg.fb_count      = 2;               // double-buffer in PSRAM, no blocking
    cfg.fb_location   = CAMERA_FB_IN_PSRAM; // requires BOARD_HAS_PSRAM build flag

    esp_err_t err = esp_camera_init(&cfg);
    if (err != ESP_OK) {
        Serial.printf("[CAM] Init failed: 0x%x\n", err);
        return false;
    }
    return true;
}

static bool initLoRa() {
    loraSPI.begin(LORA_SCK, LORA_MISO, LORA_MOSI, LORA_CS);
    LoRa.setSPI(loraSPI);
    LoRa.setPins(LORA_CS, LORA_RST, LORA_DIO0);

    if (!LoRa.begin(433E6)) {
        Serial.println("[LORA] Init failed – check wiring");
        return false;
    }

    LoRa.setSpreadingFactor(7);          // SF7
    LoRa.setSignalBandwidth(125E3);      // BW 125 kHz
    LoRa.setCodingRate4(5);              // CR 4/5
    LoRa.enableCrc();
    LoRa.setTxPower(17);                 // 17 dBm
    return true;
}

// ─────────────────────────────────────────────────────────────────────────────
static void captureAndSend() {
    camera_fb_t *fb = esp_camera_fb_get();
    if (!fb) {
        Serial.println("[CAM] Capture failed");
        return;
    }

    const String  frame_id    = String(millis());
    const int     jpeg_size   = (int)fb->len;
    const int     total_chunks = (jpeg_size + CHUNK_SIZE - 1) / CHUNK_SIZE;

    Serial.printf("[CAM] Frame %s captured: %d bytes → %d chunks\n",
                  frame_id.c_str(), jpeg_size, total_chunks);

    for (int i = 0; i < total_chunks; i++) {
        const int offset   = i * CHUNK_SIZE;
        const int data_len = min(CHUNK_SIZE, jpeg_size - offset);

        // ── Serialise JSON header ────────────────────────────────────────────
        JsonDocument doc;
        doc["frame_id"]     = frame_id;
        doc["chunk_index"]  = i;
        doc["total_chunks"] = total_chunks;
        doc["jpeg_size"]    = jpeg_size;

        String header;
        serializeJson(doc, header);
        header += '\n';   // newline delimits JSON from raw bytes

        // ── Transmit: JSON header + raw JPEG bytes in one LoRa packet ────────
        LoRa.beginPacket();
        LoRa.print(header);
        LoRa.write(fb->buf + offset, data_len);
        LoRa.endPacket();   // blocking – returns after TX done

        Serial.printf("[LORA] Chunk %d/%d sent (%d data bytes, hdr %d bytes)\n",
                      i + 1, total_chunks, data_len, (int)header.length());

        delay(INTER_PACKET_DELAY);
    }

    esp_camera_fb_return(fb);
    Serial.printf("[LORA] Frame %s fully transmitted\n", frame_id.c_str());
}

// ─────────────────────────────────────────────────────────────────────────────
void setup() {
    Serial.begin(115200);
    Serial.println("\n=== ESP32-CAM LoRa Tower Node ===");

    if (!psramFound()) {
        Serial.println("[FATAL] PSRAM not detected – fb_count=2 requires PSRAM, halting");
        while (true) delay(1000);
    }
    Serial.printf("[INFO] PSRAM: %u bytes free\n", esp_spiram_get_size());

    if (!initCamera()) {
        Serial.println("[FATAL] Camera init failed – halting");
        while (true) delay(1000);
    }
    Serial.println("[CAM]  OV2640 ready  (VGA 640×480, JPEG q85, fb×2 in PSRAM)");

    if (!initLoRa()) {
        Serial.println("[FATAL] LoRa init failed – halting");
        while (true) delay(1000);
    }
    Serial.println("[LORA] SX1278 ready  (433 MHz, SF7, BW125 kHz)");
    Serial.printf("[INFO] Capture interval: %lu ms  |  chunk size: %d bytes\n",
                  CAPTURE_INTERVAL_MS, CHUNK_SIZE);
}

void loop() {
    static unsigned long lastCapture = 0;
    const  unsigned long now         = millis();

    if (now - lastCapture >= CAPTURE_INTERVAL_MS) {
        lastCapture = now;
        captureAndSend();
    }
}
