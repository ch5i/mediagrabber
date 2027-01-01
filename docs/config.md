# Config file

Instead of long command lines, you can define named jobs in a YAML file. In the Docker image, the same file also defines
when the jobs run. [jobs.example.yml](../examples/jobs.example.yml) is a template.

```yaml
defaults:
  target: "/data/target"
  extensions: ["jpg", "jpeg"]

jobs:
  phone:
    schedule: "15 8-22/2 * * *"
    sources: ["/data/sources/phone"]
```

## Commands

| Command | Result |
| :--- | :--- |
| `-c jobs.yml -j phone` | run the job `phone` once |
| `-c jobs.yml -j phone -p -v` | preview the job, changes nothing |
| `-c jobs.yml --check-config` | check the file |
| `-c jobs.yml --crontab` | print a crontab with all scheduled jobs (used by the Docker image) |

Put `python3 mediagrabber.py` in front, or `mg` in the Docker container. Outside Docker, config files need PyYAML:
`pip install -r requirements.txt`.

## Run a job by hand

A job without `schedule` only runs when you start it yourself:

```yaml
jobs:
  phone-videos:
    sources: ["/data/sources/phone"]
    target: "/data/target"
    extensions: ["mp4", "mov"]
```

In the running Docker container, preview it first, then run it:

```sh
docker compose exec mediagrabber mg -c /config/jobs.yml -j phone-videos -p -v
docker compose exec mediagrabber mg -c /config/jobs.yml -j phone-videos
```

Without Docker:

```sh
python3 mediagrabber.py -c jobs.yml -j phone-videos -p -v
python3 mediagrabber.py -c jobs.yml -j phone-videos
```

Jobs with a `schedule` can be started by hand in the same way.

## Settings

| Setting | Value | Default | Option |
| :--- | :--- | :--- | :--- |
| `sources` | list of folders, required for `import` | | `-s` |
| `target` | folder, required | | `-t` |
| `extensions` | list without dots, required for `import` and `index` | | `-e` |
| `ignore` | list of regular expressions, matched against the full path of each subfolder | none | `-i` |
| `filename_format` | `strftime` pattern for target filenames without extension, e.g. `"IMG_%Y%m%d_%H%M%S"` | `"%Y-%m-%d %H.%M.%S"` | `-f` |
| `remove_sources` | `true`: move the files instead of copying them | `false` | `-r` |
| `mode` | `import`, `index` or `reset` | `import` | `-m` |
| `schedule` | cron expression with 5 fields: minute, hour, day, month, weekday | only by hand | |
| `logfile` | file to which each run **appends** its output, in addition to the console | none | `-l` (overwrites) |
| `verbose`, `quiet` | `true` or `false` | `false` | `-v`, `-q` |
| `create_index` | `true`: allow an import into a target that has files but no index, see below | `false` | |

* All paths must be full paths.
* `defaults` can contain every setting except `schedule`. A setting in a job replaces the default completely, lists are
  not merged.
* Options on the command line override the job. The on/off options (`-r`, `-v`, `-q`) can only turn something on.
* The whole file is checked before a job runs. Any mistake, such as an unknown setting, is an error.
* Put all texts in quotes. Without them, YAML reads `no` as "false" and `12:35` as a number, and `@eaDir` is an error.

## Target without an index

If a target contains files but no index (`.mediagrabber.db`), an import first indexes the target: it **renames and
moves** the files into the date structure and **deletes duplicates**. That is useful for a first run, but harmful if the
index got lost or the path is wrong. A job therefore stops with an error in this case, unless it has
`create_index: true`. Without a config file, there is no such check.

## Several runs at the same time

On Linux, mediagrabber locks the target and the sources of a move while it runs. A second run that needs one of these
folders waits until the first one has finished. This also works between containers on the same host. Some network file
systems don't support such locks; mediagrabber then prints a warning and continues without them.
