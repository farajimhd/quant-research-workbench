"""Build, start and stop only the local Experiment Review service."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import time
from urllib.request import urlopen
from uuid import uuid4

sys.dont_write_bytecode = True
REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(REPO))
from src.runtime_paths import project_runtime_root

DEFAULT_ROOTS = (r"C:\TradingML\runtimes\bar_gpt",r"D:\TradingML\runtimes\bar_gpt",
                 r"C:\TradingML\runtimes\experiments",r"D:\TradingML\runtimes\experiments")


def health(port):
    try:
        with urlopen(f"http://127.0.0.1:{port}/api/health",timeout=.5) as response:
            return json.load(response)
    except (OSError,ValueError):
        return {}


def port_free(port):
    with socket.socket() as probe:
        try:
            probe.bind(("127.0.0.1",port))
        except OSError:
            return False
        return True


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action",choices=("start","stop","status"))
    parser.add_argument("--port",type=int,default=8789)
    parser.add_argument("--root",type=Path,action="append")
    parser.add_argument("--runtime",type=Path,default=project_runtime_root()/"experiment-review")
    args = parser.parse_args()
    root = args.runtime.resolve()
    if root.is_relative_to(REPO) or not root.parent.is_dir():
        raise ValueError("Experiment Review needs an external, available runtime root")
    owner = root/"service.json"
    saved = json.loads(owner.read_text()) if owner.exists() else {}
    port = saved.get("port",args.port)
    live = health(port)
    own = live.get("service") == "experiment-review" and live.get("instance") == saved.get("instance")
    if args.action=="status":
        print(f"Experiment Review {'running at http://127.0.0.1:' + str(port) if own else 'stopped'}")
        return
    if args.action=="stop":
        if not own:
            if live or not port_free(port):
                raise RuntimeError(f"Port {port} belongs to a different process")
            print("Experiment Review is stopped.")
            return
        marker = root/f"stop-{saved['instance']}"
        marker.touch()
        for _ in range(60):
            if port_free(port):
                print("Experiment Review stopped.")
                return
            time.sleep(.2)
        raise TimeoutError("Experiment Review did not release its port")
    if own:
        print(f"Experiment Review is already running at http://127.0.0.1:{port}")
        return
    if not port_free(args.port):
        raise RuntimeError(f"Port {args.port} is in use")
    root.mkdir(exist_ok=True)
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
    subprocess.run([sys.executable,"-B",str(REPO/"scripts/run_frontend.py"),"build","--app","experiment-review",
                    "--runtime-root",str(root/"frontend")],cwd=REPO,env=env,check=True)
    command = [sys.executable,"-B","-u",str(REPO/"experiment-review/backend/server.py"),
               "--runtime",str(root),"--port",str(args.port),"--instance",uuid4().hex]
    instance = command[-1]
    for path in args.root or DEFAULT_ROOTS:
        command.extend(("--root",str(path)))
    flags = subprocess.CREATE_NO_WINDOW | subprocess.CREATE_NEW_PROCESS_GROUP if os.name=="nt" else 0
    with (root/"service.log").open("ab") as log:
        process = subprocess.Popen(command, cwd=REPO, env=env, stdout=log, stderr=subprocess.STDOUT,
                                   creationflags=flags, start_new_session=os.name!="nt")
    for _ in range(60):
        if health(args.port).get("instance")==instance:
            owner.write_text(json.dumps(dict(pid=process.pid,port=args.port,instance=instance)))
            print(f"Experiment Review is ready at http://127.0.0.1:{args.port}")
            return
        if process.poll() is not None:
            break
        time.sleep(.2)
    (root/f"stop-{instance}").touch()
    raise RuntimeError(f"Experiment Review failed to start. See {root / 'service.log'}")


if __name__ == "__main__":
    main()
