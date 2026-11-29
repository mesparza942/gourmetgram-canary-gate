"""Send GourmetGram's matched workload through Locust and export native stats."""

# Import Locust first so its gevent network setup precedes other HTTP imports.
from locust.clients import HttpSession
from locust.env import Environment
from locust.runners import STATE_RUNNING, STATE_STOPPED
from locust.stats import StatsCSV, update_stats_history

import csv
import json
import sys
import time
from functools import partial

import gevent
from flask import abort, request
from gevent.lock import BoundedSemaphore
from gevent.monkey import is_module_patched
from requests.exceptions import Timeout
from urllib3.exceptions import ReadTimeoutError

from collect import collect, main, prediction_outcome, record_request, scheduled_requests
from gate import ENVIRONMENTS


class LocustTrial:
    def __init__(self):
        self.environment = Environment()
        self.runner = self.environment.create_local_runner()
        self.stats_csv = StatsCSV(self.environment, [0.50, 0.95, 0.99])

    def send_prediction(self, environment, endpoint, image, filename, timeout):
        suffix, content_type, payload = image
        with HttpSession(endpoint.geturl().rstrip("/"), self.environment.events.request, user=None) as client:
            client.trust_env = False
            with client.post(
                "/predict",
                files={"file": (f"{filename}{suffix}", payload, content_type)},
                name=f"{environment} /predict",
                catch_response=True,
                allow_redirects=False,
                timeout=timeout,
            ) as response:
                status = response.status_code
                if status == 0:
                    error = response.error
                    timed_out = isinstance(error, Timeout) or any(
                        isinstance(cause, ReadTimeoutError) for cause in getattr(error, "args", ())
                    )
                    return ("timeout" if timed_out else "network_error"), ""
                outcome = prediction_outcome(status, response.content or b"")
                if outcome != "success":
                    response.failure(f"HTTP {status}" if outcome == "http_error" else "Invalid GourmetGram prediction")
                return outcome, status

    def sample_history(self):
        while True:
            update_stats_history(self.runner)
            gevent.sleep(1)

    def collect_window(self, endpoints, images, order, seconds, settings, prefix):
        # Warm-up and measurement are separate windows, including in Locust.
        self.environment.stats.clear_all()
        self.runner.update_state(STATE_RUNNING)
        rate, workers, timeout = settings["rate"], settings["workers"], settings["timeout"]
        permits = {environment: BoundedSemaphore(workers) for environment in ENVIRONMENTS}
        senders = {environment: partial(self.send_prediction, environment) for environment in ENVIRONMENTS}
        rows, pending = [], []
        start = time.perf_counter()
        end = start + seconds
        history = gevent.spawn(self.sample_history)
        try:
            for environment, planned, row in scheduled_requests(order, seconds, rate, start):
                rows.append(row)
                if permits[environment].acquire(blocking=False):
                    pending.append(gevent.spawn(
                        record_request, endpoints[environment], images[row["image_id"]],
                        f"{prefix}-{environment}-{row['slot']}", row, planned, start, end, timeout,
                        permits[environment], senders[environment],
                    ))
            gevent.joinall(pending, raise_error=True)
            if (remaining := end - time.perf_counter()) > 0:
                gevent.sleep(remaining)
            update_stats_history(self.runner)
        finally:
            history.kill()
            gevent.killall(pending)
            self.runner.update_state(STATE_STOPPED)
        return start, rows

    def write_statistics(self, output):
        for filename, write in (
            ("locust_stats.csv", self.stats_csv.requests_csv),
            ("locust_failures.csv", self.stats_csv.failures_csv),
        ):
            with (output / filename).open("w", newline="", encoding="utf-8") as file:
                write(csv.writer(file))
        (output / "locust_history.json").write_text(
            json.dumps(self.environment.stats.history, indent=2) + "\n", encoding="utf-8"
        )

    def start_dashboard(self, port):
        web = self.environment.create_web_ui(
            host="127.0.0.1", port=port, stats_csv_writer=self.stats_csv, delayed_start=True,
        )

        @web.app.before_request
        def view_only():
            if request.method not in {"GET", "HEAD"}:
                abort(405)

        web.app.debug = False
        web.start()
        print(f"Locust dashboard at http://127.0.0.1:{port}", flush=True)
        return web


def run(args):
    if not 0 <= args.dashboard_port <= 65535 or args.dashboard_hold < 0:
        raise ValueError("use a dashboard port from 0 to 65535 and a nonnegative hold time")
    if not is_module_patched("socket"):
        raise ValueError("Locust needs gevent socket support to send paired requests concurrently")
    trial = LocustTrial()
    cli_args = sys.argv
    web = None
    try:
        if args.dashboard_port:
            # Locust's dashboard reads its own CLI defaults from sys.argv.
            sys.argv = cli_args[:1]
            web = trial.start_dashboard(args.dashboard_port)
        collect(args, run_window=trial.collect_window, transport="locust")
        trial.write_statistics(args.output)
        if web:
            gevent.sleep(args.dashboard_hold)
    finally:
        sys.argv = cli_args
        if web:
            web.stop()
        trial.runner.quit()


def add_options(parser):
    parser.add_argument("--dashboard-port", type=int, default=0, help="loopback dashboard port, or 0 for headless")
    parser.add_argument("--dashboard-hold", type=int, default=15, help="seconds to keep dashboard open after saving")


if __name__ == "__main__":
    main(collector=run, add_options=add_options)
