"""
Constantes e configuração do simulador SLC (documentação MQTT).
"""

import os

# Base dos tópicos de comando: slc/cmd/<MAC>/...
TOPIC_CMD_BASE = "slc/cmd"

def _pick_state_dir() -> str:
    """
    Escolhe um diretório de estado gravável.

    Em alguns ambientes (ex.: volume Docker com permissões inesperadas),
    `data/` pode não ser gravável pelo usuário do processo. Nesse caso,
    fazemos fallback para `/tmp/slc-device-state` para não quebrar a simulação.
    """
    preferred = os.environ.get("STATE_DIR", "data")
    candidates = [preferred, "/tmp/slc-device-state"]

    for d in candidates:
        try:
            os.makedirs(d, exist_ok=True)
            test_path = os.path.join(d, ".write_test")
            with open(test_path, "w", encoding="utf-8") as f:
                f.write("ok")
            try:
                os.remove(test_path)
            except OSError:
                pass
            return d
        except OSError:
            continue

    # Último fallback: deixa como o preferred e permite que o erro seja observado
    return preferred


# Pasta onde são gravados os arquivos de estado dos dispositivos (JSON)
STATE_DIR = _pick_state_dir()

# Formato do retorno de report/report2: "json" (legível, com vírgula final) ou "msgpack" (igual ao dispositivo)
REPORT_RETURN_FORMAT = os.environ.get("REPORT_RETURN_FORMAT", "msgpack")


def topic_cmd(mac: str, *suffix: str) -> str:
    """Monta tópico de comando: slc/cmd/<MAC>/<suffix>."""
    parts = [TOPIC_CMD_BASE, mac] + list(suffix)
    return "/".join(parts)


def get_existing_macs(state_dir=None):
    """
    Lista MACs de devices já existentes (arquivos <MAC>.json na pasta de estado).
    Retorna lista ordenada para uso consistente.
    """
    d = state_dir or STATE_DIR
    if not os.path.isdir(d):
        return []
    macs = []
    for name in os.listdir(d):
        if name.endswith(".json"):
            mac = name[:-5]
            if (
                mac
                and len(mac) == 12
                and all(c in "0123456789ABCDEF" for c in mac.upper())
            ):
                macs.append(mac)
    return sorted(macs)
