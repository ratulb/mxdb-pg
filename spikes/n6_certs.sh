set -euo pipefail

d="spikes/mtls-certs"
mkdir -p "$d"

openssl req -x509 -newkey rsa:2048 -nodes -days 365 \
  -subj "/CN=mxdb-pg-n6-ca" \
  -addext "basicConstraints=critical,CA:TRUE" \
  -addext "keyUsage=critical,keyCertSign,cRLSign" \
  -keyout "$d/ca.key" -out "$d/ca.crt"

for name in server-a server-b n6client; do
  openssl req -new -newkey rsa:2048 -nodes \
    -subj "/CN=$name" \
    -keyout "$d/$name.key" -out "$d/$name.csr"
done

printf 'subjectAltName=DNS:localhost,IP:127.0.0.1\nextendedKeyUsage=serverAuth\n' > "$d/server.ext"
printf 'extendedKeyUsage=clientAuth\n' > "$d/client.ext"

openssl x509 -req -in "$d/server-a.csr" -CA "$d/ca.crt" -CAkey "$d/ca.key" \
  -CAcreateserial -out "$d/server-a.crt" -days 365 -sha256 -extfile "$d/server.ext"
openssl x509 -req -in "$d/server-b.csr" -CA "$d/ca.crt" -CAkey "$d/ca.key" \
  -CAcreateserial -out "$d/server-b.crt" -days 365 -sha256 -extfile "$d/server.ext"
openssl x509 -req -in "$d/n6client.csr" -CA "$d/ca.crt" -CAkey "$d/ca.key" \
  -CAcreateserial -out "$d/n6client.crt" -days 365 -sha256 -extfile "$d/client.ext"

cp "$d/server-a.crt" "$d/live.crt"
cp "$d/server-a.key" "$d/live.key"
