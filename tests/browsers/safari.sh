#!/bin/bash
# Opens an address in Safari, which only takes it from its WebDriver server, and stays until it's stopped.
safaridriver --port 4444 &
trap 'kill $!' EXIT
session=$(curl --silent --retry 10 --retry-connrefused --json '{"capabilities":{"alwaysMatch":{"browserName":"safari"}}}' http://localhost:4444/session | jq --raw-output .value.sessionId)
curl --silent --json "{\"url\":\"$1\"}" "http://localhost:4444/session/$session/url"
wait
