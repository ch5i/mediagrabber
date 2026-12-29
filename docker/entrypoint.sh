#!/bin/sh
# No arguments:   run the scheduler with /config/jobs.yml (or /config/crontab).
# With arguments: run mediagrabber once with these arguments.
set -eu

if [ "$#" -gt 0 ]; then
    exec mg "$@"
fi

config=
for file in /config/jobs.yml /config/jobs.yaml /config/crontab; do
    [ -e "$file" ] || continue
    if [ -n "$config" ]; then
        echo "entrypoint: found $config and $file, keep only one of them" >&2
        exit 1
    fi
    config=$file
done

if [ -z "$config" ]; then
    echo "entrypoint: /config/jobs.yml not found (is /config mounted and readable for UID $(id -u)?)" >&2
    exit 1
fi

case $config in
    *.yml|*.yaml)
        # stops here if the config file is invalid
        mg --config "$config" --crontab > /tmp/crontab
        echo "entrypoint: scheduled jobs from $config:"
        cat /tmp/crontab
        crontab=/tmp/crontab ;;
    *)
        crontab=$config ;;
esac

# -passthrough-logs: print job output as is, mediagrabber adds its own timestamps
exec supercronic -passthrough-logs "$crontab"
