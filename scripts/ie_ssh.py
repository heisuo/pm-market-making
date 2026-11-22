"""安全 SSH / SFTP 工具：从 .env 读取爱尔兰服务器凭据，支持远程命令执行与文件同步。"""

from __future__ import annotations

import os
import sys
from pathlib import Path

import paramiko

ROOT = Path(__file__).resolve().parent.parent


def load_env() -> dict[str, str]:
    env: dict[str, str] = {}
    p = ROOT / ".env"
    if p.exists():
        for line in p.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            env[k.strip()] = v.strip().strip('"').strip("'")
    return env


def get_client() -> paramiko.SSHClient:
    env = load_env()
    host = env["IE_SERVER_HOST"]
    user = env.get("IE_SERVER_USER", "root")
    pwd = env["IE_SERVER_PASS"]
    cli = paramiko.SSHClient()
    cli.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    cli.connect(host, username=user, password=pwd, timeout=15, banner_timeout=15)
    return cli


def run_remote(cmd: str, timeout: int = 120) -> tuple[int, str, str]:
    cli = get_client()
    try:
        _, stdout, stderr = cli.exec_command(cmd, timeout=timeout)
        out = stdout.read().decode("utf-8", errors="replace")
        err = stderr.read().decode("utf-8", errors="replace")
        code = stdout.channel.recv_exit_status()
        return code, out, err
    finally:
        cli.close()


def upload_file(local_path: Path, remote_path: str) -> None:
    cli = get_client()
    try:
        sftp = cli.open_sftp()
        sftp.put(str(local_path), remote_path)
        sftp.close()
    finally:
        cli.close()


def download_file(remote_path: str, local_path: Path) -> None:
    local_path.parent.mkdir(parents=True, exist_ok=True)
    cli = get_client()
    try:
        sftp = cli.open_sftp()
        sftp.get(remote_path, str(local_path))
        sftp.close()
    finally:
        cli.close()


if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Usage: python ie_ssh.py <command>  |  python ie_ssh.py --put <local> <remote>  |  --get <remote> <local>")
        sys.exit(1)
    if sys.argv[1] == "--put":
        upload_file(Path(sys.argv[2]), sys.argv[3])
        print(f"Uploaded {sys.argv[2]} -> {sys.argv[3]}")
    elif sys.argv[1] == "--get":
        download_file(sys.argv[2], Path(sys.argv[3]))
        print(f"Downloaded {sys.argv[2]} -> {sys.argv[3]}")
    elif sys.argv[1] == "--stdin":
        cmd = sys.stdin.read()
        code, out, err = run_remote(cmd, timeout=600)
        if out:
            sys.stdout.write(out)
        if err:
            sys.stderr.write(err)
        sys.exit(code)
    else:
        cmd = " ".join(sys.argv[1:])
        code, out, err = run_remote(cmd, timeout=300)
        if out:
            sys.stdout.write(out)
        if err:
            sys.stderr.write(err)
        sys.exit(code)
