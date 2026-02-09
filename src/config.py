"""
Constantes e configuração do simulador SLC (documentação MQTT).
"""

import os

# Base dos tópicos de comando: slc/cmd/<MAC>/...
TOPIC_CMD_BASE = "slc/cmd"

# Pasta onde são gravados os arquivos de estado dos dispositivos (JSON)
STATE_DIR = os.environ.get("STATE_DIR", "data")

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
