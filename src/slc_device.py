"""
Simulador de dispositivo SLC (compatível com a documentação MQTT SLC).
"""

import json
import logging
import random
import time
import os
import paho.mqtt.client as mqtt
import msgpack
import requests

from src.config import REPORT_RETURN_FORMAT, STATE_DIR, topic_cmd

logger = logging.getLogger(__name__)


def _ensure_state_dir():
    os.makedirs(STATE_DIR, exist_ok=True)


def _decode_payload(payload):
    """Decodifica payload para string; retorna None se for binário (ex.: msgpack)."""
    if payload is None:
        return None
    if not isinstance(payload, bytes):
        return str(payload)
    try:
        return payload.decode("utf-8")
    except UnicodeDecodeError:
        return None


def _parse_number(payload_str, min_val=None, max_val=None):
    """
    Extrai um inteiro do payload. Aceita: número em texto ("50"), JSON ({"value": 5}),
    ou payload binário de 1 byte (valor 0-255). Retorna None se inválido.
    """
    if payload_str is None:
        return None
    s = (payload_str if isinstance(payload_str, str) else "").strip()
    if not s:
        return None
    # Tenta int direto
    try:
        n = int(s)
        if min_val is not None and n < min_val:
            return None
        if max_val is not None and n > max_val:
            return None
        return n
    except ValueError:
        pass
    # Tenta JSON (ex.: {"value": 5})
    try:
        data = json.loads(s)
        if isinstance(data, dict) and "value" in data:
            n = int(data["value"])
            if min_val is not None and n < min_val:
                return None
            if max_val is not None and n > max_val:
                return None
            return n
        if isinstance(data, (int, float)):
            n = int(data)
            if min_val is not None and n < min_val:
                return None
            if max_val is not None and n > max_val:
                return None
            return n
    except (ValueError, TypeError, KeyError):
        pass
    return None


def _parse_number_from_bytes(payload_bytes, min_val=None, max_val=None):
    """Se o payload for um único byte 0-255, retorna o valor; senão None."""
    if not payload_bytes or len(payload_bytes) != 1:
        return None
    n = payload_bytes[0]
    if min_val is not None and n < min_val:
        return None
    if max_val is not None and n > max_val:
        return None
    return n


class SLCDevice:
    def __init__(
        self,
        mac,
        broker="mosquitto",
        port=1883,
        user="user",
        pw="pass",
        mean_temp=30.0,
        temp_variance=2.0,
        mean_lux=1000,
        lux_variance=500,
        use_api=False,
        api_key=None,
        location="Planalto, Bahia, BR",
        state_dir=None,
        *,
        keepalive=60,
        sensor_period_s=1.0,
    ):
        self.mac = mac
        self.broker = broker
        self.port = port
        self.user = user
        self.pw = pw
        self.keepalive = int(keepalive)
        self.sensor_period_s = float(sensor_period_s)
        _ensure_state_dir()
        self._state_dir = state_dir or STATE_DIR
        self.state_file = os.path.join(self._state_dir, f"{mac}.json")

        # Se o arquivo já existe mas não é gravável (ex.: foi criado por outro user/uid),
        # migra para um diretório de fallback gravável para não travar a simulação.
        if os.path.exists(self.state_file) and not os.access(self.state_file, os.W_OK):
            fallback_dir = os.getenv("STATE_DIR_FALLBACK", "/tmp/slc-device-state")
            try:
                os.makedirs(fallback_dir, exist_ok=True)
                self._state_dir = fallback_dir
                self.state_file = os.path.join(self._state_dir, f"{mac}.json")
            except OSError:
                # Se nem o fallback funcionar, mantém o original e deixa o erro aparecer
                pass
        self.mean_temp = mean_temp
        self.temp_variance = temp_variance
        self.mean_lux = mean_lux
        self.lux_variance = lux_variance

        # Controle de persistência: evitar I/O excessivo em simulações grandes
        self._dirty = False
        self._last_save = 0.0
        self._save_min_interval_s = 30.0  # ajustável pelo chamador, se necessário

        self.state = {
            "boot_counter": 0,
            "ctrl_mode": 0,
            "dimmer": 100,
            "relay": False,
            "lamp_time": 0.0,
            "lux": self.mean_lux,
            "temp": self.mean_temp,
            "delay": 5,
            "report_peri": 60,
            "report2_peri": 7200,
            "dimmer_cfg": [{"dimmer": 100, "time": -1}] * 10,
            "relay_cfg": {
                "on": 40,
                "off": 60,
                "report_peri": 3600,
                "report2_peri": 7200,
            },
            "firmw_v": "2.x",
            "cons_cl1": 0.0,
            "cons_eiac": 0.0,
            "cons_pac": 0.0,
            "cons_vl1n": 238.0,
            "power_factor": 0.0,
            "state_on_time": 0.0,
            "switch_counter": 0,
            "cell_id": 8469402,
            "rssi": -59,
            "iccid": "8935103196304538706",
            "DALI_cnt": 0,
            "cons_freq": 49,
            "time": int(time.time()),
            "gps_lat": -12.0,
            "gps_long": -38.5,
            "fota_last_result": 0,
            "wifi_enabled": 1,
        }

        if use_api and api_key:
            self._fetch_real_data(api_key, location)

        self._load_state()
        self.state["boot_counter"] += 1
        self._dirty = True
        self._maybe_save_state(force=True)

        self.client = mqtt.Client(client_id=mac)
        self.client.username_pw_set(user, pw)
        self.client.on_connect = self._on_connect
        self.client.on_message = self._on_message
        self.client.reconnect_delay_set(min_delay=1, max_delay=30)

        # Timers por device (sem threads)
        now = time.time()
        self._next_sensor_at = now  # atualiza sensores no primeiro tick
        self._next_report_at = now + float(self.state.get("report_peri", 60) or 0)
        self._next_report2_at = now + float(self.state.get("report2_peri", 7200) or 0)

        # Estado de conexão/controlador do loop
        self._connect_started = False

    def _fetch_real_data(self, api_key, location):
        try:
            url = f"http://api.openweathermap.org/data/2.5/weather?q={location}&appid={api_key}&units=metric"
            response = requests.get(url)
            data = response.json()
            if response.status_code == 200:
                self.mean_temp = data["main"]["temp"]
                print(f"Temp real para {location}: {self.mean_temp}°C")
        except Exception as e:
            print(f"Erro fetching API: {e}, usando default.")

    def _load_state(self):
        try:
            if os.path.exists(self.state_file):
                with open(self.state_file, "r", encoding="utf-8") as f:
                    loaded = json.load(f)
                    self.state.update(loaded)
        except Exception as e:
            logger.warning(
                "%s erro ao carregar estado (%s): %s", self.mac, self.state_file, e
            )
        # Garante relay_cfg com report_peri/report2_peri (doc report2)
        rc = self.state.get("relay_cfg", {})
        if not isinstance(rc, dict):
            rc = {}
        rc.setdefault("report_peri", self.state.get("report_peri", 60))
        rc.setdefault("report2_peri", self.state.get("report2_peri", 7200))
        self.state["relay_cfg"] = rc

    def _save_state(self):
        try:
            with open(self.state_file, "w", encoding="utf-8") as f:
                json.dump(self.state, f, indent=2)
        except Exception as e:
            logger.exception("%s erro ao salvar estado: %s", self.mac, e)

    def _maybe_save_state(self, *, force: bool = False):
        """
        Evita salvar em disco com frequência alta (muitos devices = muito I/O).
        Salva apenas se houver mudanças (_dirty) e respeita intervalo mínimo.
        """
        if not self._dirty:
            return
        now = time.time()
        if not force and (now - self._last_save) < self._save_min_interval_s:
            return
        self._save_state()
        self._dirty = False
        self._last_save = now

    def _on_connect(self, client, userdata, flags, rc):
        print(f"{self.mac} connected (rc: {rc})")
        client.subscribe(topic_cmd(self.mac, "#"))

    def _on_message(self, _client, _userdata, msg):
        try:
            self._on_message_impl(msg)
        except Exception as e:
            logger.exception(
                "%s erro ao processar mensagem em %s: %s",
                self.mac,
                getattr(msg, "topic", "?"),
                e,
            )
            print(f"{self.mac} erro ao processar mensagem: {e}")

    def _on_message_impl(self, msg):
        topic = msg.topic
        parts = topic.split("/")
        # Ignora eco do próprio report/report2 (slc/cmd/MAC/report ou .../report2)
        if len(parts) == 4 and parts[3] in ("report", "report2"):
            return
        if len(parts) < 4:
            return

        cmd_type = parts[3]
        sub_cmd = parts[4] if len(parts) > 4 else ""
        config_key = parts[5] if len(parts) > 5 else ""

        payload_str = _decode_payload(msg.payload)
        payload_bin = msg.payload or b""

        # set/config/auto e set/config (broker) usam msgpack
        if (
            cmd_type == "set"
            and sub_cmd == "config"
            and config_key in ("auto", "")
            and payload_bin
        ):
            try:
                data = msgpack.unpackb(payload_bin, raw=False)
            except Exception:
                data = None
            if data is not None:
                if config_key == "auto":
                    if "dimmer" in data and isinstance(data["dimmer"], list):
                        dimmer_list = [
                            {
                                "time": int(x.get("time", -1)),
                                "dimmer": int(x.get("dimmer", 0)),
                            }
                            for x in data["dimmer"][:10]
                        ]
                        while len(dimmer_list) < 10:
                            dimmer_list.append({"dimmer": 0, "time": -1})
                        self.state["dimmer_cfg"] = dimmer_list
                    if "relay" in data and isinstance(data["relay"], dict):
                        self.state["relay_cfg"]["on"] = int(
                            data["relay"].get("on", self.state["relay_cfg"]["on"])
                        )
                        self.state["relay_cfg"]["off"] = int(
                            data["relay"].get("off", self.state["relay_cfg"]["off"])
                        )
                else:
                    # set/config (broker): validar e publicar evento
                    if isinstance(data, dict) and data.get("server") and "port" in data:
                        self.state["broker_server"] = str(data["server"])
                        self.state["broker_port"] = int(data["port"])
                        self.state["broker_password"] = str(data.get("password", ""))
                        self._publish_event("config_broken_changed", int(time.time()))
                    else:
                        self._publish_event("invalid_config_broken", int(time.time()))
                time.sleep(self.state["delay"])
                self._save_state()
                return
            if config_key == "":
                return

        if payload_str is None and cmd_type != "get":
            # get/report e get/report2 podem não ter payload
            return
        if payload_str is not None:
            print(f"{self.mac} received on {topic}: {payload_str}")

        if cmd_type == "actuator":
            if sub_cmd == "ctrl_mode":
                v = _parse_number(payload_str, 0, 1)
                if v is not None:
                    self.state["ctrl_mode"] = v
            elif sub_cmd == "reboot":
                self._reboot()
            elif sub_cmd == "dimmer":
                if config_key == "multi" and payload_str:
                    first = (
                        (payload_str.strip().split(";")[0] or "").split(":")[0].strip()
                    )
                    v = _parse_number(first, 0, 100)
                    if v is not None:
                        self.state["dimmer"] = v
                else:
                    v = _parse_number(payload_str, 0, 100)
                    if v is None and payload_bin and len(payload_bin) == 1:
                        v = _parse_number_from_bytes(payload_bin, 0, 100)
                    if v is not None:
                        self.state["dimmer"] = v
            elif sub_cmd == "relay":
                v = _parse_number(payload_str, 0, 1)
                if v is None and payload_bin and len(payload_bin) == 1:
                    v = _parse_number_from_bytes(payload_bin, 0, 1)
                if v is not None:
                    self.state["relay"] = bool(v)

        elif cmd_type == "set":
            if sub_cmd == "time":
                v = _parse_number(payload_str)
                if v is not None and v >= 0:
                    self.state["time"] = v
            elif sub_cmd == "delay":
                v = _parse_number(payload_str, 0, 86400)
                if v is not None:
                    self.state["delay"] = v
            elif sub_cmd == "config":
                if config_key == "report":
                    v = _parse_number(payload_str, 0, 86400)
                    if v is not None:
                        self.state["report_peri"] = v
                        self.state["relay_cfg"]["report_peri"] = self.state[
                            "report_peri"
                        ]
                elif config_key == "report2":
                    v = _parse_number(payload_str, 0, 86400)
                    if v is not None:
                        self.state["report2_peri"] = v
                        self.state["relay_cfg"]["report2_peri"] = self.state[
                            "report2_peri"
                        ]
                elif config_key == "wifi":
                    v = _parse_number(payload_str, 0, 1)
                    if v is not None:
                        self.state["wifi_enabled"] = 1 if v else 0
                elif config_key == "fota" and (payload_str or "").strip():
                    self.state["fota_last_result"] = 0

        elif cmd_type == "get":
            if sub_cmd == "report":
                self._send_report()
            elif sub_cmd == "report2":
                self._send_report2()

        time.sleep(self.state["delay"])
        self._dirty = True
        self._maybe_save_state()

    def _serialize_report_payload(self, data: dict):
        """
        Serializa o payload de report/report2 conforme REPORT_RETURN_FORMAT.
        - msgpack: bytes (igual ao dispositivo real).
        - json: string com vírgula após o último item (facilita visualização).
        """
        if REPORT_RETURN_FORMAT == "msgpack":
            return msgpack.packb(data)
        if REPORT_RETURN_FORMAT == "json":
            payload = json.dumps(data)
            if payload.endswith("}"):
                payload = payload[:-1] + ",}"
            return payload
        return None

    def _publish_event(self, event_type: str, timestamp: int):
        """Publica evento em slc/cmd/<MAC>/event/<event_type> (doc: timestamp Unix)."""
        try:
            topic = topic_cmd(self.mac, "event", event_type)
            self.client.publish(topic, str(timestamp))
            print(f"{self.mac} event/{event_type}: {timestamp}")
        except Exception as e:
            logger.exception(
                "%s erro ao publicar evento %s: %s", self.mac, event_type, e
            )

    def _send_report(self):
        try:
            cons_cl1 = random.uniform(0, 10)
            cons_eiac = self.state.get("cons_eiac", 0) + random.uniform(0, 1)
            self.state["cons_cl1"] = cons_cl1
            self.state["cons_eiac"] = cons_eiac
            report = {
                "cons_cl1": cons_cl1,
                "cons_eiac": cons_eiac,
                "cons_pac": self.state.get("cons_pac", 0),
                "cons_vl1n": self.state.get("cons_vl1n", 238),
                "power_factor": self.state.get("power_factor", 0),
                "dimmer": self.state["dimmer"],
                "relay": self.state["relay"],
                "lamp_time": self.state.get("lamp_time", 0),
                "lux": int(self.state["lux"]),
                "state_on_time": self.state.get("state_on_time", 0),
                "switch_counter": self.state.get("switch_counter", 0),
                "temp": self.state["temp"],
                "cell_id": self.state.get("cell_id", 0),
                "rssi": self.state.get("rssi", -59),
                "iccid": self.state.get("iccid", ""),
                "DALI_cnt": self.state.get("DALI_cnt", 0),
            }
            payload = self._serialize_report_payload(report)
            self.client.publish(topic_cmd(self.mac, "report"), payload)
            print(f"{self.mac} sent report")
        except Exception as e:
            logger.exception("%s erro ao enviar report: %s", self.mac, e)

    def _send_report2(self):
        try:
            rc = self.state.get("relay_cfg", {})
            relay_cfg = {
                "on": rc.get("on", 40),
                "off": rc.get("off", 60),
                "report_peri": self.state.get("report_peri", 60),
                "report2_peri": self.state.get("report2_peri", 7200),
            }
            report = {
                "boot_counter": self.state.get("boot_counter", 0),
                "cons_freq": self.state.get("cons_freq", 49),
                "ctrl_mode": bool(self.state.get("ctrl_mode", 0)),
                "time": self.state.get("time", int(time.time())),
                "firmw_v": self.state.get("firmw_v", "2.x"),
                "gps_lat": self.state.get("gps_lat", 0.0),
                "gps_long": self.state.get("gps_long", 0.0),
                "delay": self.state.get("delay", 10),
                "fota_last_result": self.state.get("fota_last_result", 0),
                "wifi_enabled": self.state.get("wifi_enabled", 1),
                "dimmer_cfg": self.state.get(
                    "dimmer_cfg", [{"dimmer": 0, "time": -1}] * 10
                ),
                "relay_cfg": relay_cfg,
            }
            payload = self._serialize_report_payload(report)
            self.client.publish(topic_cmd(self.mac, "report2"), payload)
            print(f"{self.mac} sent report2")
        except Exception as e:
            logger.exception("%s erro ao enviar report2: %s", self.mac, e)

    def _tick_sensors(self, now: float):
        try:
            self.state["lux"] = random.uniform(
                self.mean_lux - self.lux_variance, self.mean_lux + self.lux_variance
            )
            self.state["temp"] = random.uniform(
                self.mean_temp - self.temp_variance,
                self.mean_temp + self.temp_variance,
            )
            if self.state["relay"]:
                self.state["lamp_time"] = self.state.get("lamp_time", 0) + 1
            self.state["state_on_time"] = self.state.get("state_on_time", 0) + 1
            if self.state["ctrl_mode"] == 0:
                rc = self.state.get("relay_cfg", {})
                if self.state["lux"] <= rc.get("on", 40):
                    self.state["relay"] = True
                elif self.state["lux"] >= rc.get("off", 60):
                    self.state["relay"] = False
            self._dirty = True
        except Exception as e:
            logger.exception("%s erro em _tick_sensors: %s", self.mac, e)

    def start_connect(self):
        """
        Inicia conexão MQTT de forma não-bloqueante.
        Requer que o chamador chame `loop()` periodicamente.
        """
        if self._connect_started:
            return
        # connect_async enfileira o connect; a conexão acontece no loop()
        self.client.connect_async(self.broker, self.port, keepalive=self.keepalive)
        self._connect_started = True

    def loop(self, timeout: float = 0.0) -> int:
        """
        Processa I/O MQTT. Retorna o código de `client.loop()`.
        """
        return self.client.loop(timeout=timeout)

    def tick(self, now: float):
        """
        Tick do device (sem threads): sensores + reports + persistência.
        Deve ser chamado periodicamente pelo loop central.
        """
        if now >= self._next_sensor_at:
            self._tick_sensors(now)
            self._next_sensor_at = now + self.sensor_period_s

        rp = float(self.state.get("report_peri", 60) or 0)
        if rp > 0 and now >= self._next_report_at:
            self._send_report()
            self._next_report_at = now + rp

        r2p = float(self.state.get("report2_peri", 7200) or 0)
        if r2p > 0 and now >= self._next_report2_at:
            self._send_report2()
            self._next_report2_at = now + r2p

        self._maybe_save_state()

    def _reboot(self):
        try:
            print(f"{self.mac} simulating reboot...")
            self.client.disconnect()
            self._dirty = True
            self._maybe_save_state(force=True)
            time.sleep(2)
            self.client.reconnect()
        except Exception as e:
            logger.exception("%s erro em reboot: %s", self.mac, e)

    def run(self):
        """
        Compat: mantém API antiga, mas não recomendado para alta escala.
        Preferir `start_connect()` + loop central chamando `loop()` e `tick()`.
        """
        self.start_connect()
        self.client.loop_forever()


def generate_mac():
    return "".join(random.choices("0123456789ABCDEF", k=12))
