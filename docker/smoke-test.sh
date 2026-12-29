#!/bin/bash
# Smoke test for a built image, used by the GitHub workflow.
# Needs a Linux host with Docker. Touches nothing outside a temp directory.
#
#   docker build -t mediagrabber:test . && docker/smoke-test.sh mediagrabber:test
set -euo pipefail

image=${1:?usage: smoke-test.sh IMAGE}
repo=$(cd "$(dirname "$0")/.." && pwd)
work=$(mktemp -d)
cron_container=mediagrabber-smoke-cron-$$
jobs_container=mediagrabber-smoke-jobs-$$

cleanup() {
    docker rm -f "$cron_container" "$jobs_container" >/dev/null 2>&1 || true
    rm -rf "$work"
}
trap cleanup EXIT

fail() { echo "FAIL: $*" >&2; exit 1; }
step() { echo; echo "== $*"; }

# Same restrictions as examples/compose.yml
hardened=(--network none --read-only --tmpfs /tmp --cap-drop ALL
          --security-opt no-new-privileges --user "$(id -u):$(id -g)" -e TZ=Europe/Zurich)

mkdir -p "$work/config" "$work/source/Müller Ferien" "$work/move/sub" "$work/target" "$work/target-cron" \
         "$work/jobs" "$work/jobs-source" "$work/jobs-target" "$work/both" "$work/bad"

# Smallest JPEG structure that ExifTool can write tags to (it is not a viewable image)
base='\xff\xd8\xff\xdb\x00\x43\x00'$(printf '\\x01%.0s' {1..64})
base+='\xff\xc0\x00\x0b\x08\x00\x01\x00\x01\x01\x01\x11\x00'
base+='\xff\xda\x00\x08\x01\x01\x00\x00\x3f\x00\x00\xff\xd9'
make_jpeg() { # FILE "YYYY:MM:DD HH:MM:SS"
    printf '%b' "$base" > "$work/plain.jpg"
    docker run --rm -i "${hardened[@]}" --entrypoint exiftool "$image" \
        "-EXIF:DateTimeOriginal=$2" -o - - < "$work/plain.jpg" > "$1"
}

step "ExifTool version"
docker run --rm "${hardened[@]}" --entrypoint exiftool "$image" -ver

# Runs in the background, checked at the end: the shortest schedule is once a minute
step "Start the scheduler with jobs.yml"
make_jpeg "$work/jobs-source/a.jpg" "2014:10:04 14:57:33"
cat > "$work/jobs/jobs.yml" <<'YAML'
jobs:
  every-minute:
    schedule: "* * * * *"
    sources: ["/data/sources/c"]
    target: "/data/target"
    extensions: ["jpg"]
    remove_sources: true
YAML
docker run -d --name "$jobs_container" "${hardened[@]}" --init \
    -v "$work/jobs:/config:ro" -v "$work/jobs-source:/data/sources/c" -v "$work/jobs-target:/data/target" \
    "$image"

step "One-off import (copy), path with umlaut and space"
make_jpeg "$work/source/Müller Ferien/größe.jpg" "2012:08:02 12:55:31"
import=(docker run --rm "${hardened[@]}"
        -v "$work/source:/data/sources/a:ro" -v "$work/target:/data/target"
        "$image" -m import -s /data/sources/a -t /data/target -e jpg -i @eaDir __ -v)
expected="$work/target/2012/2012-08/2012-08-02/2012-08-02 12.55.31.jpg"
"${import[@]}"
[ -f "$expected" ] || fail "imported file not found: $expected"
[ "$(stat -c %u "$expected")" = "$(id -u)" ] || fail "imported file has the wrong owner"
[ -f "$work/target/.mediagrabber.db" ] || fail "index not created"

step "Second run skips the known file"
"${import[@]}" | tee "$work/second.log"
grep -q 'known source - skipping' "$work/second.log" || fail "known file was not skipped"

step "Missing, invalid or ambiguous config is an error"
echo 'jobs: {a: {target: "relative"}}' > "$work/bad/jobs.yml"
touch "$work/both/jobs.yml" "$work/both/crontab"
if docker run --rm "${hardened[@]}" "$image"; then fail "started without a config"; fi
if docker run --rm "${hardened[@]}" -v "$work/bad:/config:ro" "$image"; then fail "started with an invalid config"; fi
if docker run --rm "${hardened[@]}" -v "$work/both:/config:ro" "$image"; then fail "started with two configs"; fi

step "Example config is valid"
docker run --rm "${hardened[@]}" -v "$repo/examples/jobs.example.yml:/config/jobs.yml:ro" --entrypoint sh "$image" -ec '
    mg -c /config/jobs.yml --check-config
    mg -c /config/jobs.yml --crontab | tee /tmp/crontab
    supercronic -test /tmp/crontab'

step "Scheduled import (move) with a crontab and flock, as in v0.1.1"
make_jpeg "$work/move/sub/a.jpg" "2013:09:03 13:56:32"
# seconds field: every 2 seconds
echo '*/2 * * * * * * flock /tmp/mg.lock mg -m import -r -s /data/sources/b -t /data/target -e jpg' \
    > "$work/config/crontab"
docker run -d --name "$cron_container" "${hardened[@]}" --init \
    -v "$work/config:/config:ro" -v "$work/move:/data/sources/b" -v "$work/target-cron:/data/target" \
    "$image" >/dev/null
expected="$work/target-cron/2013/2013-09/2013-09-03/2013-09-03 13.56.32.jpg"
for _ in $(seq 30); do [ -f "$expected" ] && break; sleep 1; done
docker stop -t 30 "$cron_container" >/dev/null
docker logs "$cron_container" 2>&1 | tail -n 60
[ -f "$expected" ] || fail "scheduled import did not run"
[ -d "$work/move" ] && [ ! -e "$work/move/sub" ] || fail "source was not moved"
[ "$(docker inspect -f '{{.State.ExitCode}}' "$cron_container")" = 0 ] || fail "scheduler did not stop cleanly"

step "Scheduled import (move) with jobs.yml"
expected="$work/jobs-target/2014/2014-10/2014-10-04/2014-10-04 14.57.33.jpg"
for _ in $(seq 75); do [ -f "$expected" ] && break; sleep 1; done
docker stop -t 30 "$jobs_container" >/dev/null
docker logs "$jobs_container" 2>&1 | tail -n 60
[ -f "$expected" ] || fail "scheduled job did not run"
[ "$(docker inspect -f '{{.State.ExitCode}}' "$jobs_container")" = 0 ] || fail "scheduler did not stop cleanly"

echo; echo "All smoke tests passed."
