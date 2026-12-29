# CLAUDE.md

mediagrabber is a Python command line tool that copies or moves photos and videos into a date-based folder structure and
keeps an index of them. The repo is **public and generic**: no setup-specific paths, names or hosts.

## Structure

- `mediagrabber/`: flat modules, run as a script (`python3 mediagrabber/mediagrabber.py`), not as a package.
  - `mediagrabber.py`: arguments, then everything runs from the constructor of `MediaGrabber`; `_dispatch` selects the mode
  - `jobconfig.py`: reads and checks the YAML config file, builds the crontab
  - `locking.py`: folder locks between runs (Linux)
  - `database.py`: index `<target>/.mediagrabber.db` (SQLite). `file`: path relative to the target, unique MD5.
    `source`: absolute path of every source seen
  - `exifmediafile.py`, `exif_mixin.py`, `mediafile.py`: dates, target path and name of one file
  - `exiftool.py`: vendored pyexiftool, needs the `exiftool` program
- `Dockerfile`, `docker/`: image with supercronic. The entrypoint turns `/config/jobs.yml` into a crontab.
- `docs/config.md`, `docs/docker.md`, `examples/`: keep them in sync with the code.

## Rules

- The plain command line must stay compatible. `tests/test_cli.py` describes it and also passes against v0.1.1.
- These are people's original photos. Be careful with everything that moves, deletes or renames files.
- `-p` must change nothing, neither files nor the index.
- A file is recorded in the index before it is copied. An interrupted run can therefore leave records without a file.

## Tests

They use the real ExifTool and need Linux, so run them in the image:

```sh
docker build -t mediagrabber:test .
docker run --rm --network none -v "$PWD/tests:/tests:ro" -e MG_APP=/app/mediagrabber \
  --entrypoint python3 mediagrabber:test -m unittest discover -s /tests
bash docker/smoke-test.sh mediagrabber:test
```

Pushing a tag `v*` publishes the image to GHCR.
