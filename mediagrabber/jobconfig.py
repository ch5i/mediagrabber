"""
Config file with named jobs (YAML), see docs/config.md
"""
import os
import re
import shlex

from exifmediafile import DEFAULT_FILENAME_FORMAT, check_filename_format

MODES = ('import', 'index', 'reset')

# key => (type, description of the type)
TEXT = (str, 'a text in quotes')
TEXTS = (list, 'a list of texts in quotes')
SWITCH = (bool, 'true or false')
KEYS = {
    'schedule': TEXT,
    'mode': TEXT,
    'sources': TEXTS,
    'target': TEXT,
    'extensions': TEXTS,
    'ignore': TEXTS,
    'filename_format': TEXT,
    'remove_sources': SWITCH,
    'create_index': SWITCH,
    'logfile': TEXT,
    'verbose': SWITCH,
    'quiet': SWITCH,
}
JOB_DEFAULTS = {
    'schedule': None,
    'mode': 'import',
    'sources': [],
    'ignore': [],
    'filename_format': DEFAULT_FILENAME_FORMAT,
    'remove_sources': False,
    'create_index': False,
    'logfile': None,
    'verbose': False,
    'quiet': False,
}


class ConfigError(Exception):
    def __init__(self, path, errors):
        super().__init__('\n'.join(['invalid config file {0}:'.format(path)] + ['- ' + e for e in errors]))


def load_jobs(path):
    """
    Read and check the config file

    :return: dict job name => dict with all KEYS
    """
    data = _read_yaml(path)
    errors = []

    if not isinstance(data, dict):
        raise ConfigError(path, ['the file must contain "jobs:"'])
    for key in data:
        if key not in ('defaults', 'jobs'):
            errors.append('unknown key "{0}" (allowed: defaults, jobs)'.format(key))

    defaults = data.get('defaults')
    if defaults is None:
        defaults = {}
    defaults_ok = _check_keys('defaults', defaults, errors)
    if defaults_ok and 'schedule' in defaults:
        errors.append('defaults: "schedule" is only allowed in a job')

    jobs = data.get('jobs')
    if not isinstance(jobs, dict) or not jobs:
        raise ConfigError(path, errors + ['"jobs" must contain at least one job'])

    result = {}
    for name, settings in jobs.items():
        if not isinstance(name, str) or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.-]*', name):
            errors.append('invalid job name "{0}" (allowed: letters, digits, "_", "." and "-")'.format(name))
            continue
        where = 'job "{0}"'.format(name)
        if _check_keys(where, settings, errors) and defaults_ok:
            job = dict(JOB_DEFAULTS)
            job.update(defaults)
            job.update(settings)
            _check_job(where, job, errors)
            result[name] = job

    if errors:
        raise ConfigError(path, errors)
    return result


def crontab(path, jobs):
    """
    Build a crontab with all jobs that have a schedule
    """
    lines = ['{0} mg --config {1} --job {2}\n'.format(job['schedule'], shlex.quote(os.path.abspath(path)), name)
             for name, job in jobs.items() if job['schedule']]
    if not lines:
        raise ConfigError(path, ['no job has a schedule'])
    return ''.join(lines)


def _read_yaml(path):
    try:
        import yaml
    except ImportError:
        raise ConfigError(path, ['PyYAML is not installed, run: pip install -r requirements.txt'])

    class Loader(yaml.SafeLoader):
        """SafeLoader that rejects duplicate keys instead of silently using the last one"""

        def construct_mapping(self, node, deep=False):
            seen = set()
            for key_node, _ in node.value:
                if isinstance(key_node, yaml.ScalarNode) and key_node.tag != 'tag:yaml.org,2002:merge':
                    if key_node.value in seen:
                        raise yaml.constructor.ConstructorError(
                            None, None, 'duplicate key "{0}"'.format(key_node.value), key_node.start_mark)
                    seen.add(key_node.value)
            return super().construct_mapping(node, deep)

    try:
        with open(path, encoding='utf-8') as f:
            return yaml.load(f, Loader)
    except (OSError, UnicodeDecodeError, yaml.YAMLError) as error:
        raise ConfigError(path, [str(error)])


def _check_keys(where, settings, errors):
    """
    Check names and types of all keys
    """
    if not isinstance(settings, dict):
        errors.append('{0}: must contain settings'.format(where))
        return False

    count = len(errors)
    for key, value in settings.items():
        if key not in KEYS:
            errors.append('{0}: unknown key "{1}" (allowed: {2})'.format(where, key, ', '.join(KEYS)))
            continue
        expected, description = KEYS[key]
        ok = isinstance(value, expected) and value not in ('', [])
        if expected is list:
            ok = ok and all(isinstance(item, str) and item for item in value)
        if not ok:
            errors.append('{0}: "{1}" must be {2}, not: {3!r}'.format(where, key, description, value))
    return len(errors) == count


def _check_job(where, job, errors):
    """
    Check the values of a complete job
    """
    if job['mode'] not in MODES:
        errors.append('{0}: "mode" must be one of: {1}'.format(where, ', '.join(MODES)))

    required = ['target']
    if job['mode'] != 'reset':
        required.append('extensions')
    if job['mode'] == 'import':
        required.append('sources')
    for key in required:
        if not job.get(key):
            errors.append('{0}: "{1}" is missing'.format(where, key))

    # relative paths would depend on the folder in which the scheduler was started
    paths = [('sources', p) for p in job['sources']] + [(k, job[k]) for k in ('target', 'logfile') if job.get(k)]
    for key, path in paths:
        if not os.path.isabs(path):
            errors.append('{0}: "{1}" must be a full path, not: {2}'.format(where, key, path))

    for extension in job.get('extensions', []):
        if extension.startswith(('.', '*')):
            errors.append('{0}: write the extension "{1}" without "." or "*"'.format(where, extension))

    for pattern in job['ignore']:
        try:
            re.compile(pattern)
        except re.error as error:
            errors.append('{0}: "ignore": "{1}" is not a valid regular expression: {2}'.format(where, pattern, error))

    format_error = check_filename_format(job['filename_format'])
    if format_error:
        errors.append('{0}: "filename_format" {1}'.format(where, format_error))

    # the scheduler checks the details
    if job['schedule'] and not re.fullmatch(r'[0-9A-Za-z*/,?#-]+( +[0-9A-Za-z*/,?#-]+){4}', job['schedule']):
        errors.append('{0}: "schedule" must have 5 fields (minute hour day month weekday), not: {1}'.format(
            where, job['schedule']))
