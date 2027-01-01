# Running mediagrabber with Docker

The image contains mediagrabber, [ExifTool](https://exiftool.org/) and the scheduler
[supercronic](https://github.com/aptible/supercronic). It has no built-in paths, user or schedule: you provide them
with a compose file and a [config file](config.md).

Image: `ghcr.io/ch5i/mediagrabber:<tag>` (linux/amd64)

> **⚠️ An import can change an existing target.** If the target has files but no index (`.mediagrabber.db`), the files
> are first renamed, moved and de-duplicated. Jobs in `jobs.yml` refuse to do that unless you allow it, see
> [Target without an index](config.md#target-without-an-index). A plain command line does not ask.

## Setup

1. Create a folder for the deployment and copy the examples into it:

   | From | To |
   | :--- | :--- |
   | [examples/compose.yml](../examples/compose.yml) | `compose.yml` |
   | [examples/.env.example](../examples/.env.example) | `.env` |
   | [examples/jobs.example.yml](../examples/jobs.example.yml) | `config/jobs.yml` |

2. `.env`: set `UID` and `GID` to the user who should own the imported files (`id <user>`), and set your time zone.
   This user needs read access to the sources and write access to the target.
3. `compose.yml`: replace every `/path/to/...`. Remove the sources you don't need.
4. `config/jobs.yml`: adjust the jobs. Paths are the ones **inside** the container. The user from step 2 must be able to
   read the file.
5. Check the config file, preview a job, then start:

   ```sh
   docker compose run --rm mediagrabber -c /config/jobs.yml --check-config
   docker compose run --rm mediagrabber -c /config/jobs.yml -j phone -p -v
   docker compose up -d
   docker compose logs -f
   ```

After changing `jobs.yml`, run `docker compose restart`. Changed settings of a job already apply to its next run, but a
new schedule needs the restart. With an invalid file, the container does not start and the log shows the mistakes.

## How the container starts

| Call | Result |
| :--- | :--- |
| without arguments | runs the jobs in `/config/jobs.yml` on their schedule |
| with arguments | runs mediagrabber once with these arguments |

| Mount | Purpose |
| :--- | :--- |
| `/config` | contains `jobs.yml`, read-only. Mount the folder, not the file: some editors replace a file when saving, and the container would keep the old one |
| target | photo collection and index, writable |
| sources | read-only for copy jobs, writable for jobs with `-r` (move) |
| `/logs` | optional, for jobs with a `logfile` |

Inside the container, the command is `mg`. The options are described in the [README](../README.md).

### With a crontab instead of jobs.yml

If you prefer to write the crontab yourself, mount `/config/crontab` instead of `/config/jobs.yml`:

```
15 8-22/2 * * *  mg -m import -s /data/sources/phone -t /data/target -e jpg jpeg -i @eaDir __
```

Crontabs written for v0.1.1, with `flock` in front of `mg`, keep working.

## Choosing the paths

The index stores the **absolute path of every source file**, but only relative paths for the target.

* **New setup:** use neutral paths as in the example (`/data/target`, `/data/sources/<name>`) and keep them stable.
* **Existing index** (you already ran mediagrabber without Docker): mount every folder at the same path as on the host,
  for example `/srv/photos` to `/srv/photos`, and use these paths in the jobs. All known files are then recognised.

If a source path does change, nothing is imported twice, because files are also compared by MD5 hash. The next run just
takes longer, since it has to read every file again.

## Manual runs

Run a job by hand in the running container:

```sh
docker compose exec mediagrabber mg -c /config/jobs.yml -j phone
```

Runs that use the same folders wait for each other, see
[Several runs at the same time](config.md#several-runs-at-the-same-time).

Add `-p -v` to preview a job. This changes neither files nor the index.

> **⚠️ In v0.1.1, `-p` still wrote to the index.** Files from such a preview were never imported afterwards.

## Good to know

* **Stopping:** `docker compose stop` waits for running jobs, up to `stop_grace_period`. Don't kill the container
  during an import: a file is recorded in the index before it is copied. If that happened, run mediagrabber once with
  `-m index` (same target and `-e` as the import). It removes records without a file, and the next import picks the
  files up again. Like the first run, it also moves misplaced files and deletes duplicates in the target.
* **Move jobs** also delete subfolders that have become empty, but not the source folder itself.
* **Time zone:** the oldest date found for a file is used, and that can be its modification time. `TZ` therefore
  affects file names, not just the schedule.
* **Log files:** the container's file system is read-only. Log files need a mounted folder and a full path, such as
  `/logs/phone.log`. The option `-d` does not work.

## Building the image yourself

In `compose.yml`, replace the `image:` line with:

```yaml
    build: https://github.com/ch5i/mediagrabber.git#v0.3.0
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
git tag -a v0.3.0 -m "Date warnings"
git push origin v0.3.0
```
