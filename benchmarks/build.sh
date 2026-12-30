#!/bin/sh
# Builds everything into artifacts/, with the library's source from this repository.
set -e
cd "$(dirname "$0")"
mkdir -p artifacts

dotnet build dotnet -c Release -o artifacts/dotnet

for program in moq-dev moq-rs; do
    (cd $program && cargo build --release --locked)
    cp "$program/target/release/bench-$program" "artifacts/$program"
done

(cd go && go build -o ../artifacts/go .)

cc -O2 -Wall -o artifacts/link net/link.c
cc -O2 -Wall -shared -fPIC -o artifacts/ipv4.so net/ipv4.c

# A certificate for localhost, which the subscribers trust.
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 30 -keyout artifacts/key.pem -out artifacts/cert.pem \
    -subj /CN=localhost -addext "subjectAltName=DNS:localhost,IP:127.0.0.1" -addext "basicConstraints=critical,CA:FALSE" \
    -addext "extendedKeyUsage=serverAuth"
