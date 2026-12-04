"""Loopback API and static frontend for Experiment Review."""
from __future__ import annotations

import argparse
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
from threading import Event, Thread
from urllib.parse import parse_qs, urlsplit

from store import Store, TICKER_COLUMNS


class Handler(SimpleHTTPRequestHandler):
    def __init__(self, *args, dist, store, instance, **kwargs):
        self.store = store
        self.instance = instance
        super().__init__(*args, directory=str(dist), **kwargs)

    def log_message(self, format, *args):
        if str(args[1]) not in ("200", "304"):
            super().log_message(format, *args)

    def send_json(self, data, status=200):
        body = json.dumps(data, allow_nan=False).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.end_headers()
        self.wfile.write(body)

    def list_directory(self, path):
        self.send_error(404)

    def do_GET(self):
        host = self.headers.get("Host","").split(":",1)[0]
        if host not in ("127.0.0.1","localhost"):
            self.send_error(403)
            return
        url = urlsplit(self.path)
        if not url.path.startswith("/api/"):
            super().do_GET()
            return
        parts = url.path.strip("/").split("/")
        try:
            if parts == ["api","health"]:
                data = dict(service="experiment-review", instance=self.instance,
                            indexed_at=self.store.updated, warning=self.store.error)
            elif parts == ["api","runs"]:
                data = self.store.summaries()
            elif len(parts) == 4 and parts[:2] == ["api","runs"]:
                _, _, run, route = parts
                args = parse_qs(url.query)
                if route == "metrics":
                    data = self.store.keys(run)
                elif route == "status":
                    data = self.store.status(run)
                elif route == "series":
                    data = self.store.points(run,args["key"][0])
                elif route == "recent":
                    data = self.store.recent(run,args["key"][0])
                elif route == "training-activity":
                    data = self.store.training_activity(run)
                elif route == "reports":
                    data = self.store.reports(run)
                elif route == "report":
                    data = self.store.report(run,args["name"][0])
                elif route == "training-distribution":
                    data = self.store.training_distribution(run)
                elif route in ("tickers","forecasts","ticker-page"):
                    filters = {key: args[key][0] for key in ("scope", "horizon") if key in args}
                    filters.update({key: int(args[key][0]) for key in ("step", "price", "move") if key in args})
                    if route == "ticker-page":
                        data = self.store.ticker_page(
                            run, page=int(args.get("page", ["1"])[0]), size=int(args.get("size", ["50"])[0]),
                            sort=args.get("sort", ["error_sum"])[0], descending=args.get("order", ["desc"])[0] == "desc",
                            filters={key: args["f_"+key][0] for key in TICKER_COLUMNS if "f_"+key in args},
                            **filters)
                    else:
                        if "instrument" in args:
                            filters["instrument"] = args["instrument"][0]
                        data = self.store.detail(run,route,**filters)
                elif route in ("forecast-path", "forecast-block"):
                    data = self.store.forecast_path(run, args["scope"][0], int(args["step"][0]),
                                                    args["id"][0], args["timeframe"][0],
                                                    block=route == "forecast-block",
                                                    include_context=args.get("context", ["1"])[0] != "0",
                                                    side=args.get("side", ["trade"])[0],
                                                    linked_origins=args.get("origin", ()))
                else:
                    raise KeyError(route)
            else:
                raise KeyError(url.path)
            self.send_json(data)
        except (KeyError, FileNotFoundError):
            self.send_json({"error":"Run or artifact is unavailable."},404)
        except ConnectionError:
            return
        except (OSError, ValueError) as error:
            self.send_json({"error":str(error)},422)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runtime",type=Path,required=True)
    parser.add_argument("--root",type=Path,action="append",required=True)
    parser.add_argument("--port",type=int,default=8789)
    parser.add_argument("--instance",required=True)
    args = parser.parse_args()
    dist = args.runtime / "frontend" / "dist"
    if not (dist / "index.html").is_file():
        raise FileNotFoundError("Build the Experiment Review frontend first")
    store = Store(args.runtime / "index.sqlite", args.root)
    stop = Event()
    server = ThreadingHTTPServer(("127.0.0.1",args.port),partial(Handler,dist=dist,store=store,instance=args.instance))
    marker = args.runtime / f"stop-{args.instance}"
    def index():
        while not stop.is_set():
            try:
                store.refresh()
            except Exception as error:
                store.error = f"Artifact index will retry: {error}"
            stop.wait(2)
    def shutdown():
        while not stop.wait(.25):
            if marker.is_file():
                server.shutdown()
                return
    Thread(target=index,daemon=True).start()
    Thread(target=shutdown,daemon=True).start()
    print(f"Experiment Review listening on http://127.0.0.1:{args.port}",flush=True)
    try:
        server.serve_forever()
    finally:
        stop.set()
        server.server_close()
        marker.unlink(missing_ok=True)


if __name__ == "__main__":
    main()
