# Device Simulator (SLC MQTT)

Simulador de dispositivos SLC compatível com a documentação MQTT técnica. Os dispositivos conectam a um broker MQTT (Mosquitto), simulam sensores (luminosidade, temperatura) e respondem a comandos nos tópicos definidos na documentação. O estado de cada device é persistido em `data/<MAC>.json`; ao reiniciar, os mesmos MACs são reutilizados.

## Estrutura do projeto

```
device-simulator/
├── config/
│   └── mosquitto.conf      # Configuração do broker (log nível warning)
├── data/                   # Estado persistido (um JSON por MAC); reutilizado ao subir
├── scripts/
│   ├── mosquitto-entrypoint.sh
│   └── gen_passwd.py       # Gera password_file do Mosquitto
├── src/
│   ├── config.py           # Constantes, tópicos, get_existing_macs()
│   └── slc_device.py       # Lógica do dispositivo SLC
├── main.py                 # Entrada: inicia N devices (N e API via .env)
├── docker-compose.yaml
├── Dockerfile
├── pyproject.toml
└── .env.example            # Exemplo de variáveis de ambiente
```

## Configuração (.env)

Crie um arquivo `.env` na raiz do projeto (ou copie de `.env.example`) com:

```sh
cp .env.example .env
```

| Variável | Obrigatório | Descrição |
|----------|-------------|-----------|
| `MQTT_BROKER` | Sim | Host do broker (ex.: `mosquitto` no Docker) |
| `MQTT_PORT` | Sim | Porta (ex.: `1883`) |
| `MQTT_USER` | Sim | Usuário MQTT |
| `MQTT_PASS` | Sim | Senha MQTT |
| `REPORT_RETURN_FORMAT` | Não | Retorno de report/report2: `json` (legível, com vírgula final) ou `msgpack` (igual ao dispositivo). Default: `msgpack` |
| `NUM_DEVICES` | Não | Número de dispositivos a simular (default: `1`) |
| `OPENWEATHER_API_KEY` | Não | Chave OpenWeather; se definida, usa temperatura real da API |

## Escalabilidade (15k–20k+ devices por container)

O simulador foi ajustado para evitar **threads por device** (que inviabilizam 10k+). Agora há um **loop central** que:

- processa o MQTT (I/O) em *chunks* por iteração
- executa sensores/reports por *tick* (default: 1Hz)
- reduz I/O de disco salvando estado com *throttling*

### Variáveis de tuning (opcionais)

Você pode ajustar o comportamento via variáveis de ambiente (ex.: no `.env`):

- `CONNECT_BATCH` (default `500`): quantos devices iniciam conexão antes de uma pausa curta.
- `CONNECT_BATCH_SLEEP_S` (default `0.05`): pausa entre lotes de conexão.
- `MQTT_LOOPS_PER_ITER` (default `2000`): quantos `client.loop()` rodar por iteração do loop central.
- `TICK_PERIOD_S` (default `1.0`): frequência para sensores/reports/persistência (em segundos).
- `IDLE_SLEEP_S` (default `0.005`): `sleep` do loop central (controla CPU vs latência).
- `STATE_DIR_FALLBACK` (default `/tmp/slc-device-state`): usado automaticamente se um `data/<MAC>.json` existir mas não for gravável (ex.: arquivos criados por outro usuário/UID).

### Limites do sistema (importante)

Em cargas grandes (15k–30k+ conexões), é comum bater em:

- **`ulimit -n` / file descriptors** (erro: *Too many open files*)
- **limite de portas efêmeras por IP** para conexões TCP de saída

Para 30k+ e especialmente 100k+, normalmente é necessário **distribuir em múltiplos containers/processos** (cada container com IP próprio na rede Docker) e ajustar limites do host/container.

## Como rodar

1. Configure o `.env` (copie de `.env.example`).
2. Suba os serviços:
   ```bash
   docker compose up -d --build
   ```
3. Os devices conectam ao Mosquitto e subscrevem em `slc/cmd/<MAC>/#`. O simulador reutiliza devices já existentes em `data/`; se precisar de mais que o número de arquivos existentes, cria novos MACs até atingir `NUM_DEVICES`.

## Tópicos (resumo)

- **Respostas (assinar):** `slc/cmd/<MAC>/report` e `slc/cmd/<MAC>/report2` (payload conforme `REPORT_RETURN_FORMAT`: json ou msgpack).
- **Comandos (publicar para o device):**
  - `slc/cmd/<MAC>/get/report`, `get/report2` (pedido imediato; payload vazio)
  - `slc/cmd/<MAC>/actuator/ctrl_mode` (0/1), `actuator/reboot`, `actuator/dimmer` (0–100), `actuator/dimmer/multi`, `actuator/relay` (0/1)
  - `slc/cmd/<MAC>/set/time` (epoch), `set/delay` (segundos)
  - `slc/cmd/<MAC>/set/config/report`, `set/config/report2` (período em segundos; 0 = desativa)
  - `slc/cmd/<MAC>/set/config/auto` (msgpack: dimmer + relay por lux), `set/config` (msgpack: broker), `set/config/wifi` (0/1), `set/config/fota` (string)
- **Eventos (device publica):** `slc/cmd/<MAC>/event/config_broken_changed`, `event/invalid_config_broken` (timestamp Unix).

Payloads numéricos aceitam texto (`5`) ou JSON (`{"value": 5}`). Detalhes na documentação técnica SLC MQTT.

## Testes (MQTTX / mosquitto_pub)

- Descubra os MACs em `data/*.json` ou nos logs ao subir.
- Assine `slc/cmd/<MAC>/report` e `slc/cmd/<MAC>/report2` para ver as respostas.
- Publique em `slc/cmd/<MAC>/get/report` (payload vazio) para pedir report na hora.
- Use **Plain text** para valores (ex.: `5`, `50`) no MQTTX; evite tipo "Number" (envia 1 byte e pode ser interpretado como outro valor).
