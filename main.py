import argparse
import os
import sys
import time
from src.config import STATE_DIR, get_existing_macs
from src.slc_device import SLCDevice, generate_mac


def main():
    # Evita escrita de __pycache__ em ambientes com volume read-only / permissões restritas
    sys.dont_write_bytecode = True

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

    # Construção dos devices (sem threads por device).
    # Conexão é iniciada de forma não-bloqueante e o loop central faz MQTT + timers.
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
        devices.append(device)
        print(f"Device {i + 1} created: MAC {mac}")

    # Inicia conexão em lotes para evitar “thundering herd” no broker.
    # Ajuste conforme a capacidade do broker/host.
    connect_batch = int(os.getenv("CONNECT_BATCH", "500"))
    connect_sleep_s = float(os.getenv("CONNECT_BATCH_SLEEP_S", "0.05"))
    for i, d in enumerate(devices, start=1):
        d.start_connect()
        if connect_batch > 0 and (i % connect_batch) == 0:
            time.sleep(connect_sleep_s)

    # Loop central:
    # - processa I/O MQTT chamando loop() em subset de devices por iteração
    # - executa tick() (sensores/reports/persistência) em todos, porém com baixa frequência
    mqtt_loops_per_iter = int(os.getenv("MQTT_LOOPS_PER_ITER", "2000"))
    tick_period_s = float(os.getenv("TICK_PERIOD_S", "1.0"))
    idle_sleep_s = float(os.getenv("IDLE_SLEEP_S", "0.005"))

    idx = 0
    next_tick = time.time()
    n = len(devices)
    while True:
        now = time.time()

        # MQTT I/O: processa um "chunk" por iteração para não travar CPU em N muito alto.
        if n:
            chunk = mqtt_loops_per_iter if mqtt_loops_per_iter > 0 else n
            end = idx + chunk
            if end <= n:
                for d in devices[idx:end]:
                    d.loop(timeout=0.0)
                idx = end % n
            else:
                # wrap
                for d in devices[idx:n]:
                    d.loop(timeout=0.0)
                for d in devices[0 : (end - n)]:
                    d.loop(timeout=0.0)
                idx = end - n

        # Timers/sensores/reports: roda em frequência baixa (default 1Hz)
        if now >= next_tick:
            for d in devices:
                d.tick(now)
            next_tick = now + tick_period_s

        time.sleep(idle_sleep_s)


if __name__ == "__main__":
    main()
