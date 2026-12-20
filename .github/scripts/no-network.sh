#!/usr/bin/env bash
# Run a command as the current user in a network namespace that has loopback
# only, so no test can depend on a request to Yahoo succeeding. A request whose
# error yfinance swallows still goes unnoticed.
# A namespace rather than pytest-socket: curl_cffi opens its sockets inside
# libcurl, out of reach of Python's socket module.
# sudo resets the environment. CI is passed on so pytest keeps full CI output,
# RUNNER_TRACKING_ID so the runner can still kill the tests on cancel.
set -euo pipefail
exec sudo unshare --net -- bash -c 'ip link set lo up && exec runuser -u "$0" -- "$@"' "$(id -un)" \
    env "CI=${CI-}" "RUNNER_TRACKING_ID=${RUNNER_TRACKING_ID-}" "$@"
