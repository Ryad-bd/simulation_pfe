"""
publish_frames.py
=================
PC SIMULATION of an ESP32-CAM + SX1278 LoRa transmitter node.

Real hardware pipeline (what this file replaces):
──────────────────────────────────────────────────────────────────────
  [ESP32-CAM]                        [SX1278 LoRa radio]
  OV2640 sensor  →  JPEG encoder  →  split into 220-byte packets
  NEO-6M GPS     →  NMEA parser   →  attach GPS coords to each packet
  Arduino/IDF firmware              SPI bus (MOSI/MISO/SCK/NSS pins)
  Tx on 433 / 868 / 915 MHz ISM     airtime ≈ 150–500 ms / packet
──────────────────────────────────────────────────────────────────────

Simulation substitutions (remove when moving to real hardware):
  cv2.VideoCapture   →  OV2640 sensor via ESP32-CAM firmware
  cv2.imencode       →  ESP32 hardware JPEG encoder
  get_gps_fix()      →  NEO-6M UART read + NMEA parse on ESP32
  mqtt.publish()     →  SX1278 SPI transmit via LoRa library
  CHUNK_DELAY 0.05 s →  real SX1278 airtime (~183 ms at SF7 BW125)

JSON payload per LoRa packet / MQTT message:
  frame_id      str    UUID4 identifying the source frame
  chunk_index   int    0-based packet index within this frame
  total_chunks  int    total packets needed to rebuild the frame
  timestamp     float  video timestamp in seconds (→ real: epoch time)
  jpeg_size     int    total JPEG byte count for integrity checks
  gps           dict|null  {lat, lon, alt, satellites} or null
  data          str    base64-encoded raw 220-byte LoRa payload

Usage:
  python publish_frames.py <video_file>

Extension points:
  on_frame_encoded()  →  insert SR upscaling before chunking
  get_gps_fix()       →  wire in real GPS or a GPS simulator
"""

import sys
import json
import time
import base64
import uuid
import cv2
import paho.mqtt.client as mqtt

# ── Broker / topic ────────────────────────────────────────────────────────────
MQTT_HOST  = "localhost"
MQTT_PORT  = 1883
MQTT_TOPIC = "camera/tower1/chunks"

# ── Image settings ────────────────────────────────────────────────────────────
# SIMULATES: OV2640 sensor resolution set in ESP32-CAM firmware
RESOLUTION   = (640, 480)

# SIMULATES: JPEG quality configured in esp_camera_fb_get() / camera_config_t
JPEG_QUALITY = 85

# ── LoRa packet parameters ────────────────────────────────────────────────────
# SX1278 maximum usable payload after LoRa framing overhead (header + CRC).
# Raw hardware limit is 255 bytes; 220 bytes leaves headroom for framing.
# HARDWARE NOTE: set setMaxPayloadLength(220) in the LoRa Arduino library.
CHUNK_SIZE = 220

# Delay between consecutive packet transmissions.
# SIMULATION SPEED: set to 0.05 s for fast PC testing.
# REAL HARDWARE:    SX1278 at SF7 BW125kHz needs ~183 ms per 220-byte packet.
#                   Increase to 0.2 s or drive from LoRa onTxDone interrupt.
CHUNK_DELAY = 0.05  # seconds


# ══════════════════════════════════════════════════════════════════════════════
# GPS — replace entirely with real hardware read
# ══════════════════════════════════════════════════════════════════════════════

def get_gps_fix() -> dict:
    """
    Return current GPS position, or None when no satellite fix is available.

    ── HARDWARE REPLACEMENT ──────────────────────────────────────────────────
    Wire a NEO-6M (or ATGM336H) GPS module to ESP32 UART1:
      RX_PIN = 16, TX_PIN = 17, baud = 9600
    Read NMEA sentences and parse $GPRMC or $GPGGA with TinyGPS++.
    Return None until hdop < 2.0 and satellites >= 4.

    MicroPython example:
      from machine import UART
      from micropyGPS import MicropyGPS
      uart = UART(1, baudrate=9600, rx=16, tx=17)
      gps  = MicropyGPS()
      while uart.any():
          gps.update(chr(uart.read(1)[0]))
      if gps.satellites_in_use >= 4:
          return {"lat": gps.latitude[0], "lon": gps.longitude[0],
                  "alt": gps.altitude, "satellites": gps.satellites_in_use}
    ──────────────────────────────────────────────────────────────────────────
    """
    # SIMULATION: no GPS hardware — return None (field will be null in JSON)
    return None


# ══════════════════════════════════════════════════════════════════════════════
# Frame capture & encoding — replace with ESP32-CAM firmware
# ══════════════════════════════════════════════════════════════════════════════

def capture_frame(cap: cv2.VideoCapture):
    """
    Read one frame from the video file.

    ── HARDWARE REPLACEMENT ──────────────────────────────────────────────────
    Remove this function entirely. On ESP32-CAM use:
      camera_fb_t *fb = esp_camera_fb_get();
      // fb->buf holds the raw JPEG bytes, fb->len is the size
      esp_camera_fb_return(fb);
    Configure OV2640 via camera_config_t before calling esp_camera_init().
    ──────────────────────────────────────────────────────────────────────────
    """
    ret, frame = cap.read()
    return frame if ret else None


def encode_frame(frame) -> bytes:
    """
    Resize to target resolution and encode as JPEG bytes.

    ── HARDWARE REPLACEMENT ──────────────────────────────────────────────────
    ESP32-CAM encodes JPEG in hardware via the OV2640 DSP.
    Set FRAMESIZE_VGA (640×480) and JPEG_QUALITY in camera_config_t.
    The output fb->buf is already a valid JPEG — skip this function.
    ──────────────────────────────────────────────────────────────────────────
    """
    # SIMULATES: OV2640 hardware JPEG encoder output
    resized = cv2.resize(frame, RESOLUTION)
    params  = [cv2.IMWRITE_JPEG_QUALITY, JPEG_QUALITY]
    ok, buf = cv2.imencode(".jpg", resized, params)
    if not ok:
        raise RuntimeError("JPEG encoding failed")
    return buf.tobytes()


# ══════════════════════════════════════════════════════════════════════════════
# Extension hook — SR / pre-processing before transmission
# ══════════════════════════════════════════════════════════════════════════════

def on_frame_encoded(jpeg_bytes: bytes) -> bytes:
    """
    Called after JPEG encoding, before chunking.
    Default: pass-through. Extend to apply super-resolution or compression
    optimisation to the raw JPEG bytes before they are split into LoRa packets.

    Args:
        jpeg_bytes: raw JPEG bytes from encode_frame()
    Returns:
        transformed bytes that will be split and transmitted
    """
    # TODO: plug in SR model (e.g. ESRGAN) or further compression here
    return jpeg_bytes


# ══════════════════════════════════════════════════════════════════════════════
# LoRa packet splitting — mirrors SX1278 payload fragmentation
# ══════════════════════════════════════════════════════════════════════════════

def split_into_lora_packets(data: bytes) -> list:
    """
    Split a JPEG byte stream into CHUNK_SIZE-byte segments.

    SIMULATES: the fragmentation that must happen before handing each segment
    to SX1278.setPacketParams() / LoRa.beginPacket() on the ESP32 side.
    The receiver reconstructs the original JPEG by concatenating in order.
    """
    return [data[i : i + CHUNK_SIZE] for i in range(0, len(data), CHUNK_SIZE)]


def build_packet_payload(
    frame_id: str,
    chunk_index: int,
    total_chunks: int,
    timestamp: float,
    jpeg_size: int,
    gps: dict,
    chunk_bytes: bytes,
) -> str:
    """
    Serialise one LoRa packet's metadata + data to a JSON string.

    SIMULATES: the binary packet format that would be constructed in ESP32
    firmware before calling LoRa.write() / SX1278 SPI transfer.
    On real hardware this would be a compact binary struct, not JSON, to
    maximise the 220-byte payload budget.

    Fields:
      frame_id      — links all packets belonging to the same image
      chunk_index   — position; receiver uses this to reassemble in order
      total_chunks  — lets receiver know when it has everything
      timestamp     — real hardware: Unix epoch from GPS or RTC
      jpeg_size     — receiver uses this for integrity verification
      gps           — tower location at capture time; null when no fix
      data          — base64 of the raw 220-byte LoRa payload
    """
    return json.dumps({
        "frame_id":     frame_id,
        "chunk_index":  chunk_index,
        "total_chunks": total_chunks,
        "timestamp":    round(timestamp, 4),
        "jpeg_size":    jpeg_size,
        "gps":          gps,
        "data":         base64.b64encode(chunk_bytes).decode("ascii"),
    })


# ══════════════════════════════════════════════════════════════════════════════
# Transmission — replace mqtt.publish() with SX1278 SPI write
# ══════════════════════════════════════════════════════════════════════════════

def transmit_frame(client: mqtt.Client, frame, timestamp: float) -> None:
    """
    Encode one frame and transmit all LoRa packets over MQTT.

    ── HARDWARE REPLACEMENT ──────────────────────────────────────────────────
    Replace client.publish() with:
      LoRa.beginPacket();
      LoRa.write(packet_bytes, len);
      LoRa.endPacket();           // blocks until TX done
    Add onTxDone() interrupt handler instead of time.sleep(CHUNK_DELAY).
    ──────────────────────────────────────────────────────────────────────────
    """
    gps        = get_gps_fix()
    jpeg_bytes = encode_frame(frame)
    jpeg_bytes = on_frame_encoded(jpeg_bytes)       # SR / pre-processing hook
    packets    = split_into_lora_packets(jpeg_bytes)
    frame_id   = str(uuid.uuid4())
    total      = len(packets)
    jpeg_size  = len(jpeg_bytes)

    for idx, packet in enumerate(packets):
        payload = build_packet_payload(
            frame_id, idx, total, timestamp, jpeg_size, gps, packet
        )
        # SIMULATES: SX1278 SPI transmit (LoRa.beginPacket / endPacket)
        client.publish(MQTT_TOPIC, payload=payload, qos=0)

        if idx < total - 1:
            # SIMULATES: SX1278 airtime between packets.
            # Real SF7 BW125kHz airtime for 220 bytes ≈ 183 ms.
            # We use 0.05 s for simulation speed; raise for realism.
            time.sleep(CHUNK_DELAY)

    gps_str = f"  GPS lat={gps['lat']:.5f} lon={gps['lon']:.5f}" if gps else "  GPS none"
    print(
        f"[TX] {frame_id[:8]}...  {jpeg_size:,} B  "
        f"{total} packets  t={timestamp:.2f}s{gps_str}"
    )


# ══════════════════════════════════════════════════════════════════════════════
# MQTT client — simulates SX1278 radio interface initialisation
# ══════════════════════════════════════════════════════════════════════════════

def make_mqtt_client() -> mqtt.Client:
    """
    Create and connect an MQTT client (CallbackAPIVersion.VERSION2).

    ── HARDWARE REPLACEMENT ──────────────────────────────────────────────────
    Replace with SX1278 initialisation on ESP32:
      LoRa.setPins(SS_PIN, RST_PIN, DIO0_PIN);
      LoRa.begin(433E6);              // or 868E6 / 915E6
      LoRa.setSpreadingFactor(7);
      LoRa.setSignalBandwidth(125E3);
      LoRa.setCodingRate4(5);
      LoRa.setTxPower(20);
    ──────────────────────────────────────────────────────────────────────────
    """
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    client.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
    client.loop_start()
    return client


# ══════════════════════════════════════════════════════════════════════════════
# Main loop — simulates ESP32-CAM continuous capture loop
# ══════════════════════════════════════════════════════════════════════════════

def publish_frames(video_path: str) -> None:
    """
    Read video frames and transmit each as a sequence of LoRa packets.

    ── HARDWARE REPLACEMENT ──────────────────────────────────────────────────
    This entire function becomes the ESP32 Arduino loop():
      void loop() {
        camera_fb_t *fb = esp_camera_fb_get();
        transmit_in_lora_packets(fb);
        esp_camera_fb_return(fb);
        delay(FRAME_INTERVAL_MS);
      }
    ──────────────────────────────────────────────────────────────────────────
    """
    # SIMULATES: SX1278 radio power-on and frequency configuration
    client = make_mqtt_client()

    # SIMULATES: OV2640 sensor initialisation + stream open
    cap = cv2.VideoCapture(video_path)
    if not cap.isOpened():
        print(f"[ERROR] Cannot open '{video_path}'")
        sys.exit(1)

    fps            = cap.get(cv2.CAP_PROP_FPS) or 25.0
    total_frames   = int(cap.get(cv2.CAP_PROP_FRAME_COUNT))
    # Transmit one frame every 30 seconds of video time.
    # HARDWARE NOTE: on ESP32 replace with a 30-second deep-sleep / timer wakeup
    # so the radio is not active between captures (saves power on LoRa nodes).
    frame_interval = int(fps * 30)   # e.g. 24 fps → 720; frames 0, 720, 1440 …
    published      = 0
    frame_index    = 0

    print("=" * 60)
    print("  ESP32-CAM + SX1278 LoRa  —  PC SIMULATION")
    print("=" * 60)
    print(f"  Source        : {video_path}  ({total_frames} frames @ {fps:.1f} fps)")
    print(f"  Frame interval: every {frame_interval} frames  (1 frame / 30 s)")
    print(f"  Resolution    : {RESOLUTION[0]}×{RESOLUTION[1]}  JPEG quality {JPEG_QUALITY}")
    print(f"  LoRa chunk    : {CHUNK_SIZE} bytes  (SX1278 max usable payload)")
    print(f"  Chunk delay   : {CHUNK_DELAY*1000:.0f} ms  (real SF7 BW125 ≈ 183 ms)")
    print(f"  Topic         : {MQTT_TOPIC}")
    print("=" * 60 + "\n")

    try:
        while True:
            # SIMULATES: esp_camera_fb_get() blocking until a frame is ready
            frame = capture_frame(cap)
            if frame is None:
                break

            if frame_index % frame_interval == 0:
                timestamp = frame_index / fps
                transmit_frame(client, frame, timestamp)
                published += 1

            frame_index += 1

    finally:
        cap.release()          # SIMULATES: closing OV2640 stream
        client.loop_stop()
        client.disconnect()    # SIMULATES: powering down SX1278

    print(f"\n[DONE] Transmitted {published}/{total_frames} frames.")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        print(f"Usage: python {sys.argv[0]} <video_file>")
        sys.exit(1)
    publish_frames(sys.argv[1])
