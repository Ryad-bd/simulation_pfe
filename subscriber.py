"""
subscriber.py
=============
PC SIMULATION of an SX1278 LoRa receiver + base-station processing node.

Real hardware pipeline (what this file replaces):
──────────────────────────────────────────────────────────────────────
  [SX1278 LoRa receiver]             [Base-station host]
  DIO0 interrupt on packet ready  →  read 220-byte payload via SPI
  Strip LoRa framing / CRC        →  JSON parse
  Hand to reassembly buffer       →  reconstruct JPEG from all packets
  60-second timeout on stale      →  SR model / fire detection / GPS log
──────────────────────────────────────────────────────────────────────

Simulation substitutions (remove when moving to real hardware):
  mqtt.subscribe()     →  SX1278 DIO0 interrupt + SPI read on base station
  on_message()         →  onReceive(int packetSize) LoRa ISR
  FrameAssembler       →  stays as-is (pure Python, hardware-independent)
  on_frame_ready()     →  stays as-is (hook for SR / detection / GPS log)

Extension points (implement these as the project grows):
  on_frame_ready()     →  run SR model, fire detector, GPS geotagger
  on_frame_expired()   →  alert dashboard of lost transmission
  get_gps_fix()        →  if base station also has GPS, correlate positions

Usage:
  python subscriber.py

Saves fully reassembled frames to:
  received_frames/<frame_id>.jpg
"""

import os
import json
import time
import base64
import threading
import paho.mqtt.client as mqtt

# ── Broker / topic ────────────────────────────────────────────────────────────
MQTT_HOST  = "localhost"
MQTT_PORT  = 1883
MQTT_TOPIC = "camera/tower1/chunks"

# ── Output ────────────────────────────────────────────────────────────────────
OUTPUT_DIR = "received_frames"

# ── Timeout / cleanup ─────────────────────────────────────────────────────────
# Drop FrameBuffers that never received all packets after this many seconds.
# Covers: packet loss, transmitter crash, or out-of-order delivery edge cases.
CHUNK_TIMEOUT_SEC = 60   # seconds until an incomplete frame is discarded
CLEANUP_INTERVAL  = 10   # how often the cleanup thread wakes (seconds)

# ── Pipeline publisher ────────────────────────────────────────────────────────
PIPELINE_TOPIC = "pipeline/input"

_publisher = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
_publisher.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
_publisher.loop_start()


# ══════════════════════════════════════════════════════════════════════════════
# FrameBuffer — holds all received LoRa packets for one frame
# ══════════════════════════════════════════════════════════════════════════════

class FrameBuffer:
    """
    Accumulates out-of-order LoRa packets for a single frame.

    Packets are stored in a dict keyed by chunk_index so that arrival order
    does not matter — the dict is sorted by index only at reassembly time.
    This mirrors what a real receiver must do: SX1278 delivers packets as they
    arrive; radio fading or retry logic can reorder them.
    """

    def __init__(
        self,
        frame_id: str,
        total_chunks: int,
        timestamp: float,
        jpeg_size: int,
        gps: dict,
    ):
        self.frame_id     = frame_id
        self.total_chunks = total_chunks
        self.timestamp    = timestamp   # video time or epoch from transmitter
        self.jpeg_size    = jpeg_size   # expected total bytes (integrity check)
        # GPS coordinates sent by the tower; None when transmitter had no fix.
        # HARDWARE NOTE: this comes from the NEO-6M attached to the ESP32-CAM.
        self.gps          = gps
        self.chunks: dict = {}          # chunk_index (int) → raw bytes
        self.created_at   = time.monotonic()

    def add_packet(self, index: int, raw: bytes) -> None:
        """Store one decoded LoRa packet. Duplicate indices are silently overwritten."""
        self.chunks[index] = raw

    def is_complete(self) -> bool:
        return len(self.chunks) == self.total_chunks

    def is_expired(self, timeout: float = CHUNK_TIMEOUT_SEC) -> bool:
        return (time.monotonic() - self.created_at) > timeout

    def reassemble(self) -> bytes:
        """
        Concatenate all packet payloads in index order to recreate the JPEG.
        Call only after is_complete() returns True.
        """
        return b"".join(self.chunks[i] for i in range(self.total_chunks))

    def progress(self) -> str:
        return f"{len(self.chunks)}/{self.total_chunks}"


# ══════════════════════════════════════════════════════════════════════════════
# FrameAssembler — thread-safe manager of all in-progress FrameBuffers
# ══════════════════════════════════════════════════════════════════════════════

class FrameAssembler:
    """
    Receives decoded packet dicts, routes them to the correct FrameBuffer,
    and returns the completed JPEG when all packets have arrived.

    Thread-safe: on_message() and the cleanup thread both call into this class.

    This class is hardware-independent and stays unchanged whether the
    transport is MQTT (simulation) or direct SX1278 SPI reads (production).
    """

    def __init__(self, timeout_sec: float = CHUNK_TIMEOUT_SEC):
        self._buffers: dict = {}   # frame_id → FrameBuffer
        self._lock    = threading.Lock()
        self._timeout = timeout_sec

    def ingest(self, packet: dict):
        """
        Process one decoded JSON packet dict.

        Returns (frame_id, jpeg_bytes, timestamp, gps) when all packets for
        a frame have arrived, otherwise returns None.

        Handles out-of-order delivery: packets from the same frame can arrive
        in any order; chunk_index determines their position in the reassembly.
        """
        frame_id     = packet["frame_id"]
        chunk_index  = packet["chunk_index"]
        total_chunks = packet["total_chunks"]
        timestamp    = packet["timestamp"]
        jpeg_size    = packet["jpeg_size"]
        gps          = packet.get("gps")           # None if transmitter had no fix
        raw          = base64.b64decode(packet["data"])

        with self._lock:
            if frame_id not in self._buffers:
                # First packet for this frame — create the buffer.
                # GPS is taken from whichever packet arrives first; all packets
                # from the same frame carry identical GPS coordinates.
                self._buffers[frame_id] = FrameBuffer(
                    frame_id, total_chunks, timestamp, jpeg_size, gps
                )

            buf = self._buffers[frame_id]
            buf.add_packet(chunk_index, raw)

            if buf.is_complete():
                jpeg_bytes = buf.reassemble()
                gps_out    = buf.gps
                del self._buffers[frame_id]
                return (frame_id, jpeg_bytes, timestamp, gps_out)

        return None

    def purge_expired(self) -> list:
        """
        Discard FrameBuffers that have waited longer than timeout_sec.
        Returns list of expired frame_ids for logging / alerting.

        Mirrors what real firmware must do: free memory for packet buffers
        that will never complete due to transmitter failure or packet loss.
        """
        with self._lock:
            expired = [
                fid for fid, buf in self._buffers.items()
                if buf.is_expired(self._timeout)
            ]
            for fid in expired:
                del self._buffers[fid]
        return expired

    def pending_count(self) -> int:
        with self._lock:
            return len(self._buffers)

    def pending_summary(self) -> dict:
        """Return {frame_id_short: 'received/total'} for all in-progress frames."""
        with self._lock:
            return {
                fid[:8]: buf.progress()
                for fid, buf in self._buffers.items()
            }


# ══════════════════════════════════════════════════════════════════════════════
# Extension hooks — implement these as the project grows
# ══════════════════════════════════════════════════════════════════════════════

def on_frame_ready(
    frame_id: str,
    jpeg_bytes: bytes,
    timestamp: float,
    gps: dict,
) -> None:
    """
    Called once a frame is fully reassembled from all LoRa packets.
    Saves raw JPEG to disk by default.

    ── EXTENSION POINTS ──────────────────────────────────────────────────────
    This is the main integration hook.  Extend in-place or call out to modules:

    1. Super-resolution (SR):
          import cv2, numpy as np
          img = cv2.imdecode(np.frombuffer(jpeg_bytes, np.uint8), cv2.IMREAD_COLOR)
          sr_img = sr_model.predict(img)          # plug in ESRGAN / BSRGAN etc.
          jpeg_bytes = cv2.imencode(".jpg", sr_img)[1].tobytes()

    2. Fire / smoke detection:
          results = yolo_model(img)
          if results.has_fire():
              trigger_alert(frame_id, gps, timestamp)

    3. GPS geotagging:
          if gps:
              write_exif_gps(path, gps["lat"], gps["lon"], gps["alt"])
              log_to_database(frame_id, gps, timestamp, detection_result)

    4. Dashboard forwarding:
          mqtt_client.publish("alerts/fire", json.dumps({
              "frame": frame_id, "gps": gps, "ts": timestamp
          }))
    ──────────────────────────────────────────────────────────────────────────

    Args:
        frame_id   : UUID identifying this frame (used as filename stem)
        jpeg_bytes : raw JPEG — decode with cv2.imdecode or PIL.Image.open
        timestamp  : video time in seconds (real hardware: Unix epoch from GPS/RTC)
        gps        : {"lat": float, "lon": float, "alt": float, "satellites": int}
                     or None when the transmitter had no satellite fix
    """
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    path = os.path.join(OUTPUT_DIR, f"{frame_id}.jpg")
    with open(path, "wb") as f:
        f.write(jpeg_bytes)

    gps_str = (
        f"  GPS {gps['lat']:.5f},{gps['lon']:.5f} alt={gps.get('alt', '?')}m"
        if gps else "  GPS none"
    )
    print(f"[SAVE] {path}  ({len(jpeg_bytes):,} B  t={timestamp:.2f}s{gps_str})")

    notification = json.dumps({
        "frame_id":   str(frame_id),
        "file_path":  str(path),
        "jpeg_size":  int(len(jpeg_bytes)),
        "timestamp":  float(timestamp),
        "gps":        gps,
    })
    _publisher.publish(PIPELINE_TOPIC, notification)
    print(f"[PUB]  {PIPELINE_TOPIC}  frame={frame_id[:8]}...")


def on_frame_expired(frame_id: str, progress: str) -> None:
    """
    Called when an incomplete frame is discarded after CHUNK_TIMEOUT_SEC.

    ── EXTENSION POINT ───────────────────────────────────────────────────────
    Increment a packet-loss counter, push an alert to a dashboard, or log
    the partial frame_id for post-mortem analysis.
    ──────────────────────────────────────────────────────────────────────────

    Args:
        frame_id : UUID of the dropped frame
        progress : e.g. "12/47" — packets received before timeout
    """
    print(f"[TIMEOUT] Dropped frame {frame_id[:8]}... ({progress} packets received)")


# ══════════════════════════════════════════════════════════════════════════════
# Cleanup thread — purges stale FrameBuffers every CLEANUP_INTERVAL seconds
# ══════════════════════════════════════════════════════════════════════════════

def _start_cleanup_thread(assembler: FrameAssembler) -> None:
    """
    Background daemon that removes FrameBuffers older than CHUNK_TIMEOUT_SEC.

    Runs independently of MQTT so the cleanup is not blocked by a slow
    on_frame_ready() call (e.g. a heavy SR or detection model).
    """
    def _loop():
        while True:
            time.sleep(CLEANUP_INTERVAL)
            snapshot = assembler.pending_summary()
            expired  = assembler.purge_expired()
            for fid in expired:
                short = fid[:8]
                progress = snapshot.get(short, "?/?")
                on_frame_expired(fid, progress)

    t = threading.Thread(target=_loop, daemon=True, name="lora-frame-cleanup")
    t.start()


# ══════════════════════════════════════════════════════════════════════════════
# MQTT callbacks — simulate SX1278 receive interrupt + SPI read
# ══════════════════════════════════════════════════════════════════════════════

def _make_callbacks(assembler: FrameAssembler):
    """
    Build and return the on_connect / on_message pair for the MQTT client.
    Kept as a factory so the assembler reference is captured cleanly.

    ── HARDWARE REPLACEMENT ──────────────────────────────────────────────────
    Replace on_message() with the LoRa onReceive ISR on the base-station ESP32:
      void onReceive(int packetSize) {
        uint8_t buf[220];
        LoRa.readBytes(buf, packetSize);
        // parse buf → call assembler equivalent in C++
      }
      LoRa.onReceive(onReceive);
      LoRa.receive();   // put SX1278 into continuous RX mode
    ──────────────────────────────────────────────────────────────────────────
    """

    def on_connect(client, userdata, flags, reason_code, properties):
        """
        Called when MQTT connection is established.
        SIMULATES: SX1278 entering continuous RX mode after power-on.
        """
        if reason_code == 0:
            print(f"[MQTT] Connected to {MQTT_HOST}:{MQTT_PORT}")
            client.subscribe(MQTT_TOPIC, qos=0)
            print(f"[MQTT] Subscribed to '{MQTT_TOPIC}'")
            print(f"       Simulates: SX1278 listening on LoRa channel\n")
        else:
            print(f"[MQTT] Connection failed: reason_code={reason_code}")

    def on_message(client, userdata, msg):
        """
        Called once per received MQTT message.
        SIMULATES: SX1278 DIO0 interrupt firing when a LoRa packet is ready.
        In real hardware this would be: reading payload via SPI, stripping
        LoRa framing, then handing raw bytes to the reassembly logic.
        """
        # Validate and decode JSON — real hardware would parse a binary struct
        try:
            packet = json.loads(msg.payload)
            frame_id     = packet["frame_id"]
            chunk_index  = int(packet["chunk_index"])
            total_chunks = int(packet["total_chunks"])
        except (json.JSONDecodeError, KeyError, ValueError) as exc:
            print(f"[WARN] Malformed LoRa packet: {exc}")
            return

        pending = assembler.pending_count()
        print(
            f"[RX]  {frame_id[:8]}...  "
            f"packet {chunk_index + 1:>3}/{total_chunks}  "
            f"in-flight frames: {pending}"
        )

        result = assembler.ingest(packet)
        if result is not None:
            fid, jpeg_bytes, ts, gps = result
            on_frame_ready(fid, jpeg_bytes, ts, gps)

    return on_connect, on_message


# ══════════════════════════════════════════════════════════════════════════════
# MQTT client factory
# ══════════════════════════════════════════════════════════════════════════════

def make_mqtt_client(assembler: FrameAssembler) -> mqtt.Client:
    """
    Build a VERSION2 MQTT client with callbacks wired to the assembler.

    ── HARDWARE REPLACEMENT ──────────────────────────────────────────────────
    Replace with SX1278 receive-mode initialisation on the base-station ESP32:
      LoRa.setPins(SS_PIN, RST_PIN, DIO0_PIN);
      LoRa.begin(433E6);
      LoRa.setSpreadingFactor(7);
      LoRa.setSignalBandwidth(125E3);
      LoRa.onReceive(onReceive);
      LoRa.receive();
    ──────────────────────────────────────────────────────────────────────────
    """
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    on_connect, on_message = _make_callbacks(assembler)
    client.on_connect = on_connect
    client.on_message = on_message
    return client


# ══════════════════════════════════════════════════════════════════════════════
# Entry point
# ══════════════════════════════════════════════════════════════════════════════

if __name__ == "__main__":
    os.makedirs(OUTPUT_DIR, exist_ok=True)

    assembler = FrameAssembler(timeout_sec=CHUNK_TIMEOUT_SEC)
    _start_cleanup_thread(assembler)

    client = make_mqtt_client(assembler)
    client.connect(MQTT_HOST, MQTT_PORT, keepalive=60)

    print("=" * 60)
    print("  SX1278 LoRa Receiver  —  PC SIMULATION")
    print("=" * 60)
    print(f"  Saving frames to : {OUTPUT_DIR}/")
    print(f"  Frame timeout    : {CHUNK_TIMEOUT_SEC}s")
    print(f"  Cleanup interval : {CLEANUP_INTERVAL}s")
    print(f"  Topic            : {MQTT_TOPIC}")
    print("=" * 60)
    print("  Press Ctrl+C to stop.\n")

    try:
        client.loop_forever()
    except KeyboardInterrupt:
        print("\n[STOP] Subscriber stopped.")
        client.disconnect()
