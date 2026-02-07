"""Gera arquivo passwd para Mosquitto (formato PBKDF2-SHA512)."""

import hashlib
import base64
import os
import sys


def b64enc(b):
    return base64.b64encode(b).decode().rstrip("=")


def main():
    username = sys.argv[1] if len(sys.argv) > 1 else "user"
    password = (sys.argv[2] if len(sys.argv) > 2 else "pass").encode()
    out_path = sys.argv[3] if len(sys.argv) > 3 else "passwd"
    salt = os.urandom(12)
    rounds = 101000
    key = hashlib.pbkdf2_hmac("sha512", password, salt, rounds)
    line = f"{username}:$7$rounds={rounds}${b64enc(salt)}${b64enc(key)}\n"
    with open(out_path, "w") as f:
        f.write(line)
    print(f"Created {out_path} for user {username}")


if __name__ == "__main__":
    main()
