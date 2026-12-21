#!/usr/bin/env python3
"""
VdS 2465 -> LoxBerry MQTT Gateway bridge.

Acts as a VdS 2465 receiving centre (TCP server), decodes the messages of
connected transmission devices (UEG) and publishes them to the MQTT broker
used by the LoxBerry MQTT Gateway.  Outputs of the UEG can be switched by
publishing to <base>/<ident>/output/<n>/set .

The protocol implementation (vds_lib.py) is taken from
https://github.com/cruunnerr/ha-vds2465-server (MIT).
"""
import asyncio
import datetime
import fcntl
import json
import logging
import os
import pwd
import re
import signal
import socket
import sys
import time
import warnings
from collections import deque
from logging.handlers import RotatingFileHandler

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

from vds_lib import VdSAsyncServer  # noqa: E402

try:
    import paho.mqtt.client as mqtt
except ImportError:  # pragma: no cover
    print("python3-paho-mqtt is missing (apt install python3-paho-mqtt)", file=sys.stderr)
    raise

PLUGIN = "vds2465"
def _lbhome():
    if os.environ.get("LBHOMEDIR"):
        return os.environ["LBHOMEDIR"]
    try:
        return pwd.getpwnam("loxberry").pw_dir
    except KeyError:  # fallback: <home>/bin/plugins/<plugin>/vds2465d.py
        return os.path.abspath(os.path.join(HERE, "..", "..", ".."))


LBHOME = _lbhome()
CONFIG_FILE = os.environ.get("VDS_CONFIG", f"{LBHOME}/config/plugins/{PLUGIN}/vds2465.json")
LOG_DIR = os.environ.get("VDS_LOGDIR", f"{LBHOME}/log/plugins/{PLUGIN}")
LOG_FILE = os.path.join(LOG_DIR, "vds2465d.log")
STATUS_FILE = os.path.join(LOG_DIR, "status.json")
PID_FILE = os.path.join(LOG_DIR, "vds2465d.pid")
GENERAL_JSON = os.environ.get("VDS_GENERAL_JSON", f"{LBHOME}/config/system/general.json")

DEFAULTS = {
    "server": {"bind": "0.0.0.0", "port": 4100, "polling_interval": 5},
    "mqtt": {
        "use_loxberry_broker": True,
        "host": "localhost",
        "port": 1883,
        "user": "",
        "password": "",
        "base_topic": "home/vds2465",
        "retain": True,
    },
    "options": {"include_area_in_topic": False, "log_level": "INFO", "code_payload": ""},
    "loxone": {
        "udp_enabled": False,
        "miniserver": 1,
        "host_override": "",
        "udp_port": 7000,
        "prefix": "VDS",
        "resend_interval": 300,
        "rx_enabled": False,
        "rx_port": 7001,
    },
    "devices": [],
}

LOGGER = logging.getLogger("vds2465d")


# --------------------------------------------------------------------------- #
# Configuration
# --------------------------------------------------------------------------- #
def deep_merge(base, extra):
    out = dict(base)
    for key, val in (extra or {}).items():
        if isinstance(val, dict) and isinstance(out.get(key), dict):
            out[key] = deep_merge(out[key], val)
        else:
            out[key] = val
    return out


def load_config():
    with open(CONFIG_FILE, "r", encoding="utf-8") as fh:
        raw = json.load(fh)
    return deep_merge(DEFAULTS, raw)


def _is_hex32(value):
    if len(value) != 32:
        return False
    try:
        int(value, 16)
        return True
    except ValueError:
        return False


def normalize_devices(cfg):
    """Convert the UI device list into what vds_lib expects."""
    devices = []
    seen_ident, seen_key = set(), set()
    for raw in cfg.get("devices", []):
        ident = str(raw.get("identnr", "")).strip()
        if not ident.isdigit():
            LOGGER.error("Device ignored: invalid ident number %r", ident)
            continue
        if ident in seen_ident:
            LOGGER.error("Device %s ignored: ident number configured twice", ident)
            continue
        encrypted = bool(raw.get("encrypted", True))
        try:
            keynr = int(raw.get("keynr") or 0) if encrypted else 0
        except (TypeError, ValueError):
            keynr = 0
        key = str(raw.get("key") or "").strip().lower()
        if keynr > 0:
            if not _is_hex32(key):
                LOGGER.error("Device %s ignored: AES key must be 32 hex characters", ident)
                continue
            if keynr in seen_key:
                LOGGER.error("Device %s ignored: key number %s already used by another device", ident, keynr)
                continue
            seen_key.add(keynr)
        else:
            key = ""
        seen_ident.add(ident)

        def _int(name, default, lo=0, hi=255):
            try:
                return max(lo, min(hi, int(raw.get(name, default))))
            except (TypeError, ValueError):
                return default

        devices.append({
            "identnr": ident,
            "keynr": keynr,
            "key": key,
            "stehend": True,
            "name": str(raw.get("name") or ""),
            "vds_device": _int("vds_device", 1, 0, 15),
            "vds_area": _int("vds_area", 1, 0, 15),
            "vds_outputs": _int("vds_outputs", 0),
            "test_interval": _int("test_interval", 0, 0, 100000),
        })
    return devices


def broker_settings(cfg):
    """Return (host, port, user, password) of the broker to publish to."""
    m = cfg["mqtt"]
    if m.get("use_loxberry_broker", True):
        host, port, user, pw = "localhost", 1883, "", ""
        try:
            with open(GENERAL_JSON, "r", encoding="utf-8") as fh:
                mq = json.load(fh).get("Mqtt", {}) or {}
            host = mq.get("Brokerhost") or host
            port = int(mq.get("Brokerport") or port)
            user = mq.get("Brokeruser") or ""
            pw = mq.get("Brokerpass") or ""
        except Exception as exc:
            LOGGER.warning("Could not read MQTT settings from %s (%s) - using localhost:1883", GENERAL_JSON, exc)
        return host, port, user, pw
    return (m.get("host") or "localhost", int(m.get("port") or 1883),
            m.get("user") or "", m.get("password") or "")



def miniserver_host(cfg):
    """IP of the Miniserver: manual override or taken from the LoxBerry configuration."""
    lx = cfg["loxone"]
    if str(lx.get("host_override") or "").strip():
        return lx["host_override"].strip()
    try:
        with open(GENERAL_JSON, "r", encoding="utf-8") as fh:
            servers = json.load(fh).get("Miniserver", {}) or {}
        entry = servers.get(str(lx.get("miniserver", 1))) if isinstance(servers, dict) else None
        if entry is None and isinstance(servers, list):
            idx = int(lx.get("miniserver", 1))
            entry = servers[idx] if 0 <= idx < len(servers) else None
        entry = entry or {}
        return str(entry.get("Ipaddress") or entry.get("IPAddress") or entry.get("Ipaddr") or "").strip()
    except Exception as exc:
        LOGGER.warning("Could not read Miniserver from %s: %s", GENERAL_JSON, exc)
        return ""


def udp_name(suffix):
    """MQTT topic suffix -> Loxone virtual UDP input name (None = not sent)."""
    if suffix == "last_message/json":
        return None
    name = suffix.replace("/", "_").replace(" ", "_")
    name = re.sub(r"_state$", "", name)
    if name.startswith("last_message_"):
        name = "last_" + name[len("last_message_"):]
    return name


STATE_PREFIXES = ("connected", "input_", "output_", "monitoring_overdue")  # code_<n> are events: not repeated


class UdpRx(asyncio.DatagramProtocol):
    def __init__(self, daemon):
        self.daemon = daemon

    def datagram_received(self, data, addr):
        try:
            self.daemon.handle_udp_command(data.decode("utf-8", "replace"), addr[0])
        except Exception:
            LOGGER.exception("Error handling UDP command from %s", addr)

# --------------------------------------------------------------------------- #
# MQTT
# --------------------------------------------------------------------------- #
class MqttBridge:
    def __init__(self, on_set, on_connected):
        self.on_set = on_set          # called in MQTT thread: (topic, payload)
        self.on_connected = on_connected
        self.client = None
        self.connected = False
        self.base = PLUGIN
        self.retain = True
        self.settings = None
        self.pending = deque(maxlen=1000)

    def configure(self, cfg):
        settings = (broker_settings(cfg), cfg["mqtt"]["base_topic"].strip("/ "), bool(cfg["mqtt"]["retain"]))
        if settings == self.settings and self.client is not None:
            return
        self.stop()
        self.settings = settings
        (host, port, user, pw), self.base, self.retain = settings
        if not self.base:
            self.base = "home/vds2465"
        LOGGER.info("MQTT: broker %s:%s (login: %s), base topic '%s'", host, port, "yes" if user else "no", self.base)

        try:  # paho-mqtt >= 2.0
            client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION1, client_id=f"{PLUGIN}-{os.getpid()}")
        except AttributeError:  # paho-mqtt 1.x
            client = mqtt.Client(client_id=f"{PLUGIN}-{os.getpid()}")
        if user:
            client.username_pw_set(user, pw)
        client.will_set(f"{self.base}/daemon/online", "0", qos=0, retain=True)
        client.on_connect = self._on_connect
        client.on_disconnect = self._on_disconnect
        client.on_message = self._on_message
        client.reconnect_delay_set(min_delay=1, max_delay=30)
        client.connect_async(host, port, keepalive=30)
        client.loop_start()
        self.client = client

    def stop(self):
        if self.client is not None:
            try:
                if self.connected:
                    self.client.publish(f"{self.base}/daemon/online", "0", qos=0, retain=True).wait_for_publish(2)
                self.client.disconnect()
                self.client.loop_stop()
            except Exception:
                pass
        self.client = None
        self.connected = False

    # -- callbacks (paho thread) --
    def _on_connect(self, client, userdata, flags, rc):
        if rc != 0:
            LOGGER.error("MQTT connect failed, rc=%s", rc)
            return
        self.connected = True
        LOGGER.info("MQTT connected")
        client.subscribe(f"{self.base}/+/output/+/set")
        client.publish(f"{self.base}/daemon/online", "1", qos=0, retain=True)
        while self.pending:
            topic, payload, retain = self.pending.popleft()
            client.publish(topic, payload, qos=0, retain=retain)
        self.on_connected()

    def _on_disconnect(self, client, userdata, rc):
        self.connected = False
        if rc != 0:
            LOGGER.warning("MQTT connection lost (rc=%s), reconnecting", rc)

    def _on_message(self, client, userdata, msg):
        try:
            self.on_set(msg.topic, msg.payload.decode("utf-8", "replace"))
        except Exception:
            LOGGER.exception("Error handling MQTT message on %s", msg.topic)

    # -- API --
    def publish(self, suffix, payload, retain=None):
        retain = self.retain if retain is None else retain
        topic = f"{self.base}/{suffix}"
        if isinstance(payload, bool):
            payload = "1" if payload else "0"
        payload = str(payload)
        LOGGER.debug("MQTT > %s = %s", topic, payload)
        if self.client is not None and self.connected:
            self.client.publish(topic, payload, qos=0, retain=retain)
        else:
            self.pending.append((topic, payload, retain))


# --------------------------------------------------------------------------- #
# Daemon
# --------------------------------------------------------------------------- #
class Daemon:
    def __init__(self):
        self.cfg = None
        self.cfg_mtime = 0
        self.devices = []              # shared (by reference) with the VdS server
        self.server = None
        self.server_key = None
        self.server_error = ""
        self.loop = None
        self.stop_event = asyncio.Event()
        self.mqtt = MqttBridge(self._mqtt_set_threadsafe, self._mqtt_connected_threadsafe)
        self.started = time.time()
        self.last_test = {}
        self.overdue = {}
        self.learned_output_area = {}
        self.dev_status = {}
        self.recent = deque(maxlen=30)
        self.last_connected = {}
        self.udp_sock = None
        self.udp_target = None
        self.udp_cache = {}
        self.ms_ip = ""
        self.rx_key = None
        self.rx_transport = None
        self.rx_error = ""

    # -- helpers --
    def device(self, ident):
        for dev in self.devices:
            if dev["identnr"] == str(ident):
                return dev
        return None

    def pub(self, ident, suffix, payload, retain=None):
        self.mqtt.publish(f"{ident}/{suffix}", payload, retain)
        self.udp_publish(ident, suffix, payload)

    # -- direct UDP delivery to the Miniserver --
    def udp_publish(self, ident, suffix, payload):
        if self.udp_target is None:
            return
        name = udp_name(suffix)
        if name is None:
            return
        if isinstance(payload, bool):
            payload = "1" if payload else "0"
        value = str(payload).replace("\r", " ").replace("\n", " ")
        if name.startswith(STATE_PREFIXES):
            self.udp_cache[(ident, name)] = value
        self.udp_send(ident, name, value)

    def udp_send(self, ident, name, value):
        prefix = self.cfg["loxone"].get("prefix") or "VDS"
        msg = f"{prefix} {ident} {name}={value}" if value != "" else f"{prefix} {ident} {name}"
        try:
            self.udp_sock.sendto(msg.encode("utf-8"), self.udp_target)
            LOGGER.debug("UDP > %s:%s %s", self.udp_target[0], self.udp_target[1], msg)
        except OSError as exc:
            LOGGER.warning("UDP send to %s:%s failed: %s", self.udp_target[0], self.udp_target[1], exc)

    def configure_loxone(self):
        lx = self.cfg["loxone"]
        host = miniserver_host(self.cfg)
        self.ms_ip = ""
        if host:
            try:
                self.ms_ip = socket.gethostbyname(host)
            except OSError as exc:
                LOGGER.warning("Cannot resolve Miniserver host %r: %s", host, exc)
        if lx.get("udp_enabled") and self.ms_ip:
            if self.udp_sock is None:
                self.udp_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
                self.udp_sock.setblocking(False)
            target = (self.ms_ip, int(lx.get("udp_port") or 7000))
            if target != self.udp_target:
                LOGGER.info("Loxone UDP: sending to Miniserver %s:%s (prefix '%s')",
                            target[0], target[1], lx.get("prefix") or "VDS")
            self.udp_target = target
        else:
            if lx.get("udp_enabled"):
                LOGGER.warning("Loxone UDP enabled but no Miniserver IP known - check the Miniserver "
                               "configuration in LoxBerry or enter an IP manually")
            self.udp_target = None
        key = (bool(lx.get("rx_enabled")), int(lx.get("rx_port") or 7001))
        if key != self.rx_key:
            self.rx_key = key
            asyncio.ensure_future(self._apply_rx(key))

    async def _apply_rx(self, key):
        if self.rx_transport is not None:
            self.rx_transport.close()
            self.rx_transport = None
        self.rx_error = ""
        if not key[0]:
            return
        try:
            transport, _ = await self.loop.create_datagram_endpoint(
                lambda: UdpRx(self), local_addr=("0.0.0.0", key[1]))
            self.rx_transport = transport
            LOGGER.info("Loxone UDP: listening for output commands on port %s", key[1])
        except OSError as exc:
            self.rx_error = f"Cannot listen on UDP port {key[1]}: {exc}"
            LOGGER.error(self.rx_error)

    def handle_udp_command(self, text, source_ip):
        if not self.ms_ip or source_ip != self.ms_ip:
            LOGGER.warning("UDP command from %s ignored (only the Miniserver %s is allowed)",
                           source_ip, self.ms_ip or "-")
            return
        prefix = re.escape(self.cfg["loxone"].get("prefix") or "VDS")
        m = re.match(rf"^\s*{prefix}\s+set\s+(\d+)\s+output_(\d+)\s*=\s*(\S+)", text, re.I)
        if not m:
            LOGGER.warning("Unknown UDP command ignored: %r", text.strip()[:80])
            return
        self.switch_output(m.group(1), int(m.group(2)), m.group(3))

    async def resend_loop(self):
        while not self.stop_event.is_set():
            interval = int(self.cfg["loxone"].get("resend_interval") or 0) if self.cfg else 0
            await asyncio.sleep(max(interval, 10) if interval else 30)
            if interval and self.udp_target is not None:
                for (ident, name), value in list(self.udp_cache.items()):
                    self.udp_send(ident, name, value)

    def status_entry(self, ident):
        return self.dev_status.setdefault(str(ident), {
            "connected": False, "last_test": None, "last_message": None, "overdue": False})

    # -- configuration --
    def apply_config(self):
        cfg = load_config()
        self.cfg = cfg
        level = getattr(logging, str(cfg["options"].get("log_level", "INFO")).upper(), logging.INFO)
        logging.getLogger().setLevel(level)

        new_devices = normalize_devices(cfg)
        self.devices[:] = new_devices
        now = time.time()
        for dev in new_devices:
            ident = dev["identnr"]
            self.status_entry(ident)
            if dev["test_interval"] > 0:
                self.last_test.setdefault(ident, now)
                self.overdue.setdefault(ident, False)
        LOGGER.info("Configuration loaded: %d device(s)", len(new_devices))

        srv = cfg["server"]
        key = (srv["bind"], int(srv["port"]), int(srv["polling_interval"]))
        if self.server is not None and key != self.server_key:
            LOGGER.info("Server settings changed - restarting listener")
            asyncio.ensure_future(self._restart_server())
        elif self.server is not None:
            self.server.polling_interval = key[2]
        self.mqtt.configure(cfg)
        self.configure_loxone()

    async def _restart_server(self):
        await self.server.stop()
        self.server = None

    async def ensure_server(self):
        if self.server is not None:
            return
        srv = self.cfg["server"]
        key = (srv["bind"], int(srv["port"]), int(srv["polling_interval"]))
        server = VdSAsyncServer(key[0], key[1], self.devices, self.handle_vds_event, key[2])
        try:
            await server.start()
        except OSError as exc:
            msg = f"Cannot listen on {key[0]}:{key[1]}: {exc}"
            if msg != self.server_error:
                LOGGER.error(msg)
            self.server_error = msg
            return
        self.server, self.server_key, self.server_error = server, key, ""
        LOGGER.info("VdS server listening on %s:%s", key[0], key[1])

    # -- events from vds_lib (run inside the asyncio loop) --
    def handle_vds_event(self, event_type, data):
        try:
            ident = str(data.get("identnr") or "")
            if not ident:
                return
            if event_type == "connected":
                self.set_connected(ident, True)
            elif event_type == "disconnected":
                # the panel may already have opened a new connection - re-check shortly
                self.loop.call_later(0.5, self.refresh_connected, ident)
            elif event_type == "alarm":
                self.publish_alarm(ident, data)
            elif event_type == "status":
                self.handle_test_message(ident, data)
            elif event_type == "manufacturer_update" and data.get("manufacturer"):
                self.pub(ident, "manufacturer", data["manufacturer"])
            elif event_type == "area_update" and data.get("area_name"):
                self.pub(ident, "area_name", data["area_name"])
            elif event_type == "features_update":
                for name, value in data.get("features", {}).items():
                    self.pub(ident, "features/" + name.replace(" ", "_").replace("/", "_"), value)
            elif event_type == "error":
                self.pub(ident, "last_error/code", data.get("code"))
                self.pub(ident, "last_error/text", data.get("text"))
        except Exception:
            LOGGER.exception("Error while handling VdS event %s", event_type)

    def set_connected(self, ident, state, force=False):
        if self.last_connected.get(ident) == state and not force:
            return
        self.last_connected[ident] = state
        self.status_entry(ident)["connected"] = state
        self.pub(ident, "connected", state)

    def refresh_connected(self, ident):
        alive = bool(self.server) and any(
            getattr(c, "identnr", None) == ident and getattr(c, "_running", False)
            for c in self.server._connections)
        self.set_connected(ident, alive)

    def handle_test_message(self, ident, data):
        now = time.time()
        self.last_test[ident] = now
        entry = self.status_entry(ident)
        entry["last_test"] = now
        self.pub(ident, "monitoring/last_test", int(now))
        self.pub(ident, "monitoring/last_test_text", datetime.datetime.fromtimestamp(now).strftime("%d.%m.%Y %H:%M:%S"))
        if data.get("manufacturer"):
            self.pub(ident, "manufacturer", data["manufacturer"])
        if self.overdue.get(ident):
            LOGGER.info("Device %s: test message received again", ident)
            self.overdue[ident] = False
            entry["overdue"] = False
            self.pub(ident, "monitoring/overdue", False)
            self.publish_alarm(ident, {
                "identnr": ident, "code": 182, "text": "Störung Testmeldung - Wieder in Ordnung",
                "adresse": 0, "quelle": "Eingang", "zustand": "Aus", "type": "Meldung"})

    def publish_alarm(self, ident, data):
        code = int(data.get("code", 0))
        state = code < 128
        dev = self.device(ident) or {}
        geraet, bereich, adresse = data.get("geraet"), data.get("bereich"), data.get("adresse")

        # state topics (easy to use as digital inputs on the Miniserver)
        quelle = data.get("quelle")
        kind = {"Eingang": "input", "Ausgang": "output"}.get(quelle)
        if kind and adresse is not None:
            if self.cfg["options"].get("include_area_in_topic") and geraet is not None:
                chan = f"g{geraet}_b{bereich}_a{adresse}"
            else:
                chan = str(adresse)
            self.pub(ident, f"{kind}/{chan}/state", state)
            if kind == "output" and geraet is not None:
                self.learned_output_area[(ident, int(adresse))] = (geraet, bereich)
        # one topic per code of the VdS table (34 = Einbruch, 162 = Einbruch zurückgesetzt);
        # an event, not a state: always 1, never retained
        self.pub(ident, f"code/{code}", self.cfg["options"].get("code_payload", ""), retain=False)

        # last message (details)
        fields = ("text", "code", "type", "geraet", "bereich", "adresse", "quelle", "zustand",
                  "priority", "entstehungszeit", "area_name", "manufacturer", "msg_text",
                  "transport_service", "telegram_counter")
        for name in fields:
            if data.get(name) is not None:
                self.pub(ident, f"last_message/{name}", data[name])
        self.pub(ident, "last_message/state", state)
        self.pub(ident, "last_message/json", json.dumps(data, ensure_ascii=False, default=str))
        now = int(time.time())
        self.pub(ident, "last_message/timestamp", now)  # last on purpose: "trigger" for the Miniserver

        entry = self.status_entry(ident)
        entry["last_message"] = {"time": now, "text": data.get("text"), "code": code,
                                 "adresse": adresse, "zustand": data.get("zustand")}
        self.recent.appendleft({"time": now, "ident": ident, "text": data.get("text"), "code": code,
                                "geraet": geraet, "bereich": bereich, "adresse": adresse, "quelle": quelle,
                                "name": dev.get("name", "")})
        LOGGER.info("Device %s: %s (code %s, adr %s)", ident, data.get("text"), code, adresse)

    # -- monitoring of routine test messages --
    async def monitor_loop(self):
        while not self.stop_event.is_set():
            await asyncio.sleep(30)
            now = time.time()
            for dev in list(self.devices):
                ident, minutes = dev["identnr"], dev["test_interval"]
                if minutes <= 0:
                    continue
                last = self.last_test.setdefault(ident, now)
                if (now - last) / 60 > minutes and not self.overdue.get(ident):
                    LOGGER.warning("Device %s: no test message for more than %s min", ident, minutes)
                    self.overdue[ident] = True
                    self.status_entry(ident)["overdue"] = True
                    self.pub(ident, "monitoring/overdue", True)
                    self.publish_alarm(ident, {
                        "identnr": ident, "code": 54, "text": "Störung Testmeldung - Nicht erhalten",
                        "adresse": 0, "quelle": "Eingang", "zustand": "Ein", "type": "Meldung"})

    # -- MQTT -> VdS (outputs) --
    def _mqtt_set_threadsafe(self, topic, payload):
        self.loop.call_soon_threadsafe(self.handle_set, topic, payload)

    def _mqtt_connected_threadsafe(self):
        self.loop.call_soon_threadsafe(self.republish_state)

    def republish_state(self):
        for dev in self.devices:
            ident = dev["identnr"]
            self.set_connected(ident, self.last_connected.get(ident, False), force=True)
            if dev["test_interval"] > 0:
                self.pub(ident, "monitoring/overdue", bool(self.overdue.get(ident)))

    def handle_set(self, topic, payload):
        prefix = self.mqtt.base + "/"
        if not topic.startswith(prefix):
            return
        parts = topic[len(prefix):].split("/")
        if len(parts) != 4 or parts[1] != "output" or parts[3] != "set":
            return
        try:
            number = int(parts[2])
        except ValueError:
            return
        self.switch_output(parts[0], number, payload)

    def switch_output(self, ident, number, payload):
        dev = self.device(ident)
        if dev is None:
            LOGGER.warning("Output command for unknown device %s ignored", ident)
            return
        if not 1 <= number <= dev["vds_outputs"]:
            LOGGER.warning("Output %s of device %s is not enabled (configured outputs: %s)",
                           number, ident, dev["vds_outputs"])
            return
        state = str(payload).strip().lower() in ("1", "on", "true", "ein", "an")
        geraet, bereich = self.learned_output_area.get((ident, number), (dev["vds_device"], dev["vds_area"]))
        if self.server and self.server.send_output_command(ident, number, state, geraet, bereich):
            LOGGER.info("Output %s of device %s -> %s", number, ident, "ON" if state else "OFF")
        else:
            LOGGER.warning("Cannot switch output %s of %s: device not connected", number, ident)

    # -- status file for the web UI --
    def write_status(self):
        srv = self.cfg["server"] if self.cfg else {}
        data = {
            "pid": os.getpid(),
            "started": int(self.started),
            "now": int(time.time()),
            "listening": self.server is not None,
            "server_error": self.server_error,
            "port": srv.get("port"),
            "mqtt_connected": self.mqtt.connected,
            "mqtt_base": self.mqtt.base,
            "udp": {"tx": self.udp_target is not None,
                    "target": f"{self.udp_target[0]}:{self.udp_target[1]}" if self.udp_target else "",
                    "ms_ip": self.ms_ip, "rx": self.rx_transport is not None, "rx_error": self.rx_error},
            "devices": [{**{"identnr": d["identnr"], "name": d["name"], "test_interval": d["test_interval"]},
                         **self.status_entry(d["identnr"])} for d in self.devices],
            "recent": list(self.recent),
        }
        tmp = STATUS_FILE + ".tmp"
        try:
            with open(tmp, "w", encoding="utf-8") as fh:
                json.dump(data, fh, ensure_ascii=False)
            os.replace(tmp, STATUS_FILE)
        except OSError as exc:
            LOGGER.debug("Cannot write status file: %s", exc)

    # -- main --
    async def run(self):
        self.loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            self.loop.add_signal_handler(sig, self.stop_event.set)

        try:
            self.apply_config()
        except Exception as exc:
            LOGGER.error("Cannot load configuration %s: %s", CONFIG_FILE, exc)
            return 1
        self.cfg_mtime = os.path.getmtime(CONFIG_FILE)
        monitor = asyncio.ensure_future(self.monitor_loop())
        resend = asyncio.ensure_future(self.resend_loop())

        tick = 0
        while not self.stop_event.is_set():
            await self.ensure_server()
            try:
                mtime = os.path.getmtime(CONFIG_FILE)
                if mtime != self.cfg_mtime:
                    self.cfg_mtime = mtime
                    LOGGER.info("Configuration changed - reloading")
                    self.apply_config()
            except Exception as exc:
                LOGGER.error("Reloading configuration failed (keeping old one): %s", exc)
            self.write_status()
            tick += 1
            try:
                await asyncio.wait_for(self.stop_event.wait(), timeout=2 if self.server else 5)
            except asyncio.TimeoutError:
                pass

        LOGGER.info("Shutting down")
        monitor.cancel()
        resend.cancel()
        if self.rx_transport:
            self.rx_transport.close()
        if self.server:
            await self.server.stop()
        self.mqtt.stop()
        try:
            os.remove(STATUS_FILE)
        except OSError:
            pass
        return 0


def setup_logging():
    os.makedirs(LOG_DIR, exist_ok=True)
    fmt = logging.Formatter("%(asctime)s %(levelname)-7s %(name)s: %(message)s", "%Y-%m-%d %H:%M:%S")
    root = logging.getLogger()
    root.setLevel(logging.INFO)
    fh = RotatingFileHandler(LOG_FILE, maxBytes=1_000_000, backupCount=3, encoding="utf-8")
    fh.setFormatter(fmt)
    root.addHandler(fh)
    if sys.stderr.isatty():
        sh = logging.StreamHandler()
        sh.setFormatter(fmt)
        root.addHandler(sh)


def acquire_lock():
    fd = os.open(PID_FILE, os.O_RDWR | os.O_CREAT, 0o644)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        print("vds2465d is already running", file=sys.stderr)
        sys.exit(0)
    os.ftruncate(fd, 0)
    os.write(fd, str(os.getpid()).encode())
    return fd  # keep open for the lifetime of the process


def main():
    warnings.filterwarnings("ignore", category=DeprecationWarning)
    setup_logging()
    _lock = acquire_lock()  # noqa: F841
    LOGGER.info("=== vds2465d starting (pid %s) ===", os.getpid())
    try:
        rc = asyncio.run(Daemon().run())
    except Exception:
        LOGGER.exception("Fatal error")
        rc = 1
    sys.exit(rc)


if __name__ == "__main__":
    main()
