import argparse
import os
import threading
import time
from src.config import STATE_DIR, get_existing_macs
from src.slc_device import SLCDevice, generate_mac


def main():
    parser = argparse.ArgumentParser(description="Simulador SLC")
    parser.add_argument("--mean_temp", type=float, default=30.0, help="Média temp (°C)")
    parser.add_argument(
        "--temp_variance", type=float, default=2.0, help="Variação temp"
    )
    parser.add_argument("--mean_lux", type=float, default=1000, help="Média lux")
    parser.add_argument("--lux_variance", type=float, default=500, help="Variação lux")
    args = parser.parse_args()

    # MQTT (obrigatório)
    mqtt_broker = os.getenv("MQTT_BROKER", "mosquitto")
    mqtt_port = int(os.getenv("MQTT_PORT", "1883"))
    mqtt_user = os.getenv("MQTT_USER", "user")
    mqtt_pass = os.getenv("MQTT_PASS", "pass")

    # Número de dispositivos e API de clima (opcional) via .env
    num_devices = int(os.getenv("NUM_DEVICES", "1"))
    api_key = (os.getenv("OPENWEATHER_API_KEY") or "").strip()
    use_api = bool(api_key)

    # Reutiliza devices já existentes em data/; completa com novos até num_devices
    existing = get_existing_macs(STATE_DIR)
    if len(existing) >= num_devices:
        macs = existing[:num_devices]
        print(f"Usando {len(macs)} device(s) existente(s) em {STATE_DIR}/")
    else:
        macs = list(existing)
        need = num_devices - len(macs)
        for _ in range(need):
            macs.append(generate_mac())
        if existing:
            print(
                f"Usando {len(existing)} existente(s) + {need} novo(s) em {STATE_DIR}/"
            )
        else:
            print(f"Criando {len(macs)} device(s) em {STATE_DIR}/")

    devices = []
    for i, mac in enumerate(macs):
        device = SLCDevice(
            mac=mac,
            broker=mqtt_broker,
            port=mqtt_port,
            user=mqtt_user,
            pw=mqtt_pass,
            use_api=use_api,
            api_key=api_key or None,
            mean_temp=args.mean_temp,
            temp_variance=args.temp_variance,
            mean_lux=args.mean_lux,
            lux_variance=args.lux_variance,
        )
        threading.Thread(target=device.run, daemon=True).start()
        devices.append(device)
        print(f"Device {i + 1} started: MAC {mac}")

    # Mantém rodando
    while True:
        time.sleep(1)


if __name__ == "__main__":
    main()
