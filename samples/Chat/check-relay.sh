#!/bin/bash
# Sends messages from one application to another through a relay, and compares them: samples/Chat/check-relay.sh moqt://relay.example.com 22
# Build the chat first, with --configuration Release.
set -euo pipefail
relay=$1 draft=$2
folder=$(mktemp -d)
trap 'kill $(jobs -p) 2> /dev/null || true' EXIT

start() { # What to call it, its port, and more options
  dotnet "$(dirname "$0")/bin/Release/net10.0/Chat.dll" --relay "$relay" --draft "$draft" --urls "http://localhost:$2" "${@:3}" > "$folder/$1" 2>&1 &
}

wait_for() { # A file and what has to come in it
  for _ in $(seq 60); do
    if grep --only-matching --max-count=1 --extended-regexp "$2" "$folder/$1"; then return; fi
    sleep 0.5
  done
  echo "After 30 seconds, \"$2\" isn't in what came from the $1. Here is all output:" >&2
  tail --lines=50 "$folder"/{publisher,follower,received} >&2 || true
  return 1
}

post() { curl --silent --fail --get --request POST --data-urlencode "text=$1" http://localhost:5000/messages; }

start publisher 5000
published=$(wait_for publisher "as [^ ]+, over Draft[0-9]+")
start follower 5001 --follow "$(grep --only-matching --extended-regexp '[0-9a-f]{32}' <<< "$published")"
wait_for follower "Now listening" > /dev/null
curl --silent --no-buffer http://localhost:5001/messages > "$folder/received" &
followed=$(wait_for follower "over Draft[0-9]+")

# The relay can take a while to pass the subscription on, so the first messages can get lost.
for _ in $(seq 60); do
  post "Is anyone there?"
  sleep 0.5
  if grep --quiet there "$folder/received"; then break; fi
done

for number in $(seq 100); do echo "Message $number"; done > "$folder/sent"
echo "Grüße, 你好, 👋" >> "$folder/sent"
printf 'A long one: %03000d\n' 0 >> "$folder/sent"
echo "The last one" >> "$folder/sent"
while read -r message; do post "$message"; done < "$folder/sent"
wait_for received "The last one" > /dev/null
grep "^data: " "$folder/received" | cut --characters=7- | grep --invert-match "Is anyone there" > "$folder/compared"
diff "$folder/sent" "$folder/compared"
echo "$relay: published ${published##*, }, followed $followed, and all $(wc --lines < "$folder/sent") messages arrived as they were sent."
