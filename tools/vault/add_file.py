"""Add a file to the password-protected "others" tab (others.html).

The file and the file list (manifest) are encrypted before they reach the repo, so the public repo only holds
scrambled bytes. The password is never stored anywhere.

Usage (from the repo root):
    uv run --no-project --with cryptography python tools/vault/add_file.py <file> "<title shown in the list>"
    uv run --no-project --with cryptography python tools/vault/add_file.py --list
    uv run --no-project --with cryptography python tools/vault/add_file.py --remove <file id from --list>
The password is read from the VAULT_PASSWORD environment variable, or asked for.

Format of every .bin file: b"V1" | salt (16 bytes) | iv (12 bytes) | AES-256-GCM ciphertext + tag.
Key = PBKDF2-HMAC-SHA256(password, salt, 600000 iterations). others.html decrypts the same format.
"""
import datetime
import getpass
import json
import mimetypes
import os
import secrets
import sys

from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.hazmat.primitives.kdf.pbkdf2 import PBKDF2HMAC

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
VAULT = os.path.join(ROOT, "vault", "others")
MANIFEST = os.path.join(VAULT, "manifest.bin")
ITER = 600_000
MAGIC = b"V1"

mimetypes.add_type("application/vnd.openxmlformats-officedocument.presentationml.presentation", ".pptx")
mimetypes.add_type("text/markdown", ".md")


def _key(pw, salt):
    return PBKDF2HMAC(algorithm=hashes.SHA256(), length=32, salt=salt, iterations=ITER).derive(pw.encode())


def encrypt(data, pw):
    salt, iv = secrets.token_bytes(16), secrets.token_bytes(12)
    return MAGIC + salt + iv + AESGCM(_key(pw, salt)).encrypt(iv, data, None)


def decrypt(blob, pw):
    assert blob[:2] == MAGIC, "not a vault file"
    salt, iv, ct = blob[2:18], blob[18:30], blob[30:]
    return AESGCM(_key(pw, salt)).decrypt(iv, ct, None)


def load_manifest(pw):
    if not os.path.exists(MANIFEST):
        return []
    with open(MANIFEST, "rb") as f:
        return json.loads(decrypt(f.read(), pw))


def main():
    pw = os.environ.get("VAULT_PASSWORD") or getpass.getpass("Vault password: ")
    items = load_manifest(pw)   # fails loudly on a wrong password, so the list is never overwritten by mistake
    if sys.argv[1:] == ["--list"]:
        for it in items:
            print(f'{it["added"]}  {it["file"]}  {it["name"]}  —  {it["title"]}')
        return
    if len(sys.argv) == 3 and sys.argv[1] == "--remove":
        fid = sys.argv[2]
        if not any(it["file"] == fid for it in items):
            sys.exit(f"{fid} is not in the list")
        items = [it for it in items if it["file"] != fid]
        with open(MANIFEST, "wb") as f:
            f.write(encrypt(json.dumps(items).encode(), pw))
        if os.path.exists(os.path.join(VAULT, fid)):
            os.remove(os.path.join(VAULT, fid))
        print(f"removed {fid} ({len(items)} file(s) left)")
        return
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    path, title = sys.argv[1], sys.argv[2]
    with open(path, "rb") as f:
        data = f.read()
    os.makedirs(VAULT, exist_ok=True)
    fid = secrets.token_hex(8) + ".bin"   # random name: nothing about the file is visible in the repo
    with open(os.path.join(VAULT, fid), "wb") as f:
        f.write(encrypt(data, pw))
    name = os.path.basename(path)
    items.append({"title": title, "name": name, "file": fid, "size": len(data),
                  "type": mimetypes.guess_type(name)[0] or "application/octet-stream",
                  "added": datetime.date.today().isoformat()})
    with open(MANIFEST, "wb") as f:
        f.write(encrypt(json.dumps(items).encode(), pw))
    print(f"added {name} as vault/others/{fid} ({len(items)} file(s) in the list)")


if __name__ == "__main__":
    main()
