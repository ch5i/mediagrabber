#!/bin/sh
# No arguments:   run the scheduler with /config/crontab.
# With arguments: run mediagrabber once with these arguments.
set -eu

CRONTAB=/config/crontab

if [ "$#" -gt 0 ]; then
    exec mg "$@"
fi

if [ ! -r "$CRONTAB" ]; then
    echo "entrypoint: cannot read $CRONTAB (is /config mounted and readable for UID $(id -u)?)" >&2
    exit 1
fi

# -passthrough-logs: print job output as is, mediagrabber adds its own timestamps
exec supercronic -passthrough-logs "$CRONTAB"
