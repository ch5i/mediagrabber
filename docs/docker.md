# Running mediagrabber with Docker

The image contains mediagrabber, [ExifTool](https://exiftool.org/) and the scheduler
[supercronic](https://github.com/aptible/supercronic). It has no built-in paths, user or schedule: you provide them
with a compose file and a crontab.

Image: `ghcr.io/ch5i/mediagrabber:<tag>` (linux/amd64)

> **⚠️ `-p` (probe) is not read-only.** It copies no files, but it records them in the index of the target. Every later
> run then treats these files as already imported and skips them. Never probe against your real target. See
> [Test run](#test-run).

> **⚠️ The first run changes an existing target.** If the target has no index (`.mediagrabber.db`), `import` first
> indexes the files that are already there: it **renames and moves** them into the date structure and **deletes
> duplicates**. Start with an empty folder, or make a backup first.

## Setup

1. Create a folder for the deployment and copy the examples into it:

   | From | To |
   | :--- | :--- |
   | [examples/compose.yml](../examples/compose.yml) | `compose.yml` |
   | [examples/.env.example](../examples/.env.example) | `.env` |
   | [examples/crontab.example](../examples/crontab.example) | `config/crontab` |

2. `.env`: set `UID` and `GID` to the user who should own the imported files (`id <user>`), and set your time zone.
   This user needs read access to the sources and write access to the target.
3. `compose.yml`: replace every `/path/to/...`. Remove the sources you don't need.
4. `config/crontab`: adjust the jobs. Paths are the ones **inside** the container.
5. Check the crontab, then start:

   ```sh
   docker compose run --rm --entrypoint supercronic mediagrabber -test /config/crontab
   docker compose up -d
   docker compose logs -f
   ```

After changing the crontab, run `docker compose restart`.

## How the container starts

| Call | Result |
| :--- | :--- |
| without arguments | runs the schedule in `/config/crontab` |
| with arguments | runs mediagrabber once with these arguments |

| Mount | Purpose |
| :--- | :--- |
| `/config` | contains `crontab`, read-only |
| target | photo collection and index, writable |
| sources | read-only for copy jobs, writable for jobs with `-r` (move) |
| `/logs` | optional, if jobs redirect their output there |

In the crontab, call mediagrabber as `mg`. The options are described in the [README](../README.md).

## Choosing the paths

The index stores the **absolute path of every source file**, but only relative paths for the target.

* **New setup:** use neutral paths as in the example (`/data/target`, `/data/sources/<name>`) and keep them stable.
* **Existing index** (you already ran mediagrabber without Docker): mount every folder at the same path as on the host,
  for example `/srv/photos` to `/srv/photos`, and use these paths in the crontab. All known files are then recognised.

If a source path does change, nothing is imported twice, because files are also compared by MD5 hash. The next run just
takes longer, since it has to read every file again.

## Locking

Two runs must never work on the same target or the same move source at the same time. For this reason, every job in the
crontab starts with `flock /tmp/mg.lock`. A job waits until the previous one has finished.

The lock only works inside the running container. Start manual jobs there too:

```sh
docker compose exec mediagrabber flock /tmp/mg.lock mg -m import -s /data/sources/phone -t /data/target -e jpg jpeg
```

`docker compose run` starts a **separate** container that does not see the lock. Run `docker compose stop` first.

## Test run

To preview an import, use a temporary target with a **copy** of the index. The real index stays untouched. Run this as
a user who can read the index and the source:

```sh
docker compose stop                 # nobody may write to the index while it is copied
mkdir /tmp/mg-probe
cp /path/to/photos/.mediagrabber.db /tmp/mg-probe/     # skip this if there is no index yet
docker compose start

docker run --rm --network none --read-only --tmpfs /tmp \
  --cap-drop ALL --security-opt no-new-privileges \
  --user "$(id -u):$(id -g)" -e TZ=Europe/Zurich \
  -v /path/to/phone-uploads:/data/sources/phone:ro \
  -v /tmp/mg-probe:/data/target \
  ghcr.io/ch5i/mediagrabber:v0.1.1 \
  -m import -s /data/sources/phone -t /data/target -e jpg jpeg -i @eaDir __ -p -v

rm -r /tmp/mg-probe
```

The source path in the container must be the same as in the real job. Only use `-m import` here: `-m index` would drop
all records from the copy, because the files are not in the temporary target.

## Good to know

* **Stopping:** `docker compose stop` waits for running jobs, up to `stop_grace_period`. Don't kill the container
  during an import: a file is recorded in the index before it is copied. If that happened, run mediagrabber once with
  `-m index` (same target and `-e` as the import). It removes records without a file, and the next import picks the
  files up again. Like the first run, it also moves misplaced files and deletes duplicates in the target.
* **Move jobs (`-r`)** remove folders that have become empty, including the source folder itself. Docker does not allow
  that for a mounted folder, and the run stops with an error. Keep a file that no job imports (e.g. `.keep`) in the top
  folder of the source.
* **Time zone:** the oldest date found for a file is used, and that can be its modification time. `TZ` therefore
  affects file names, not just the schedule.
* **Always pass `-e`.** Without it, no files are found.
* **Apostrophes:** a source path that contains `'` stops the run with an SQL error. Rename the file or folder.
* **Log files:** the container's file system is read-only. Use `-l` only with a full path such as `/logs/import.log`
  (it is overwritten on every run). `-d` does not work.

## Building the image yourself

In `compose.yml`, replace the `image:` line with:

```yaml
    build: https://github.com/ch5i/mediagrabber.git#v0.1.1
    image: mediagrabber:local
```

To test a local build on Linux:

```sh
docker build -t mediagrabber:test .
bash docker/smoke-test.sh mediagrabber:test
```

## Publishing a release (maintainers)

The [workflow](../.github/workflows/docker.yml) builds and tests the image on every pull request and every push to
`master`. Pushing a tag that starts with `v` also publishes the image as `<tag>` and `latest`.

```sh
git tag -a v0.1.1 -m "Docker packaging"
git push origin v0.1.1
```

After the first release, check on GitHub that the package is public (package settings, "Change visibility"). Otherwise
others can't pull it without logging in.
