from argparse import ArgumentParser
from asyncio import Event, create_task, get_running_loop, run, wait, wait_for
from asyncio import TimeoutError as AsyncioTimeoutError
from functools import partial
from glob import glob
from logging import DEBUG, ERROR, INFO, Formatter, StreamHandler, getLogger
from logging.handlers import WatchedFileHandler
from pathlib import Path
from signal import SIGINT, SIGTERM, Signals

from .client import connect_to_server
from .configuration import Configuration
from .coordinator import PathCoordinator
from .telemetry import init_metrics, set_files_watched_source, shutdown_metrics


logger = getLogger(__name__)

# How long to wait on SIGTERM or SIGINT for the path tasks to close their
# connections. It stays well below the 10 s that `docker stop` waits.
shutdown_timeout = 5


def get_argument_parser():
    p = ArgumentParser()
    p.add_argument('--conf', help='path to configuration file')
    p.add_argument('--log', help='path to log file')
    p.add_argument('--verbose', '-v', action='store_true')
    p.add_argument('--scan', action='append')
    p.add_argument('--server')
    p.add_argument('--tls', action='store_true')
    p.add_argument('--tls-cert', help='path to the file with certificate in PEM format')
    p.add_argument('--token-file', help='path to the file containing client token')
    return p


def agent_main():
    args = get_argument_parser().parse_args()
    setup_logging(verbose=args.verbose)
    conf = Configuration(args=args)
    setup_log_file(conf.log_file, conf.log_file_level)
    logger.info('Logline Agent starting')
    try:
        run(async_main(conf))
    except Exception as e:
        logger.exception('Logline Agent failed: %r', e)
    except BaseException as e:
        logger.info('Logline Agent stopping: %r', e)
    else:
        logger.info('Logline Agent stopped')


log_format = '%(asctime)s [%(process)d] %(name)-20s %(levelname)5s: %(message)s'

own_log_files = set()

stderr_log_handler = None


def setup_logging(verbose):
    global stderr_log_handler
    h = StreamHandler()
    h.setFormatter(Formatter(log_format))
    h.setLevel(DEBUG if verbose else INFO)
    getLogger('').addHandler(h)
    getLogger('').setLevel(DEBUG)
    stderr_log_handler = h


def setup_log_file(log_file_path, level=DEBUG):
    if not log_file_path:
        return
    h = WatchedFileHandler(str(log_file_path))
    h.setFormatter(Formatter(log_format))
    h.setLevel(level)
    getLogger('').addHandler(h)
    own_log_files.add(Path(log_file_path).resolve())
    if stderr_log_handler:
        # decrease stderr handler level since we are logging into file instead
        if stderr_log_handler.level == INFO:
            stderr_log_handler.setLevel(ERROR)


async def async_main(conf):
    watched_paths = {}
    assert conf.server_host
    assert conf.server_port
    metrics_provider = init_metrics(conf)
    set_files_watched_source(lambda: len(watched_paths))
    client_factory = partial(connect_to_server, conf=conf)
    stop = Event()
    install_stop_handlers(stop)
    try:
        while not stop.is_set():
            for p in iter_files(conf):
                p_task = watched_paths.get(str(p))
                if p_task and p_task.done():
                    logger.warning('Task for path %s is not running; task.exception: %r', p, p_task.exception())
                    p_task = None
                if p_task is None:
                    #logger.debug('Found out new path %s from glob %s', p, glob_str)
                    watched_paths[str(p)] = create_task(watch_path(conf, p, client_factory))

            try:
                await wait_for(stop.wait(), timeout=conf.scan_new_files_interval_seconds)
            except AsyncioTimeoutError:
                pass
        # Nothing is lost by stopping: the server keeps what it has received, and
        # the next agent resumes from there.
        await stop_tasks(list(watched_paths.values()))
    finally:
        shutdown_metrics(metrics_provider)


def install_stop_handlers(stop):
    '''
    Set ``stop`` on SIGTERM or SIGINT. Without a handler, SIGTERM would kill the
    agent without closing its connections or exporting the last metrics, and in
    a container, where the agent would run as PID 1, the kernel ignores it.
    '''
    loop = get_running_loop()
    for sig in (SIGTERM, SIGINT):
        try:
            loop.add_signal_handler(sig, stop_on_signal, sig, stop)
        except NotImplementedError:  # not on Unix
            pass


def stop_on_signal(sig, stop):
    logger.info('Received %s, shutting down', Signals(sig).name)
    stop.set()
    # Restore the default handlers, so that a second Ctrl+C (KeyboardInterrupt)
    # or SIGTERM ends a shutdown that takes too long.
    loop = get_running_loop()
    for s in (SIGTERM, SIGINT):
        loop.remove_signal_handler(s)


async def stop_tasks(tasks):
    '''Cancel the path tasks and wait until they have closed their connections.'''
    if not tasks:
        return
    for task in tasks:
        task.cancel()
    _, pending = await wait(tasks, timeout=shutdown_timeout)
    if pending:
        logger.warning('%d path tasks did not stop within %s s', len(pending), shutdown_timeout)


def iter_files(conf):
    excluded_paths = set()
    for glob_str in conf.exclude_globs:
        for p in glob(glob_str, recursive=True):
            excluded_paths.add(Path(p).resolve())

    paths = set()
    for glob_str in conf.scan_globs:
        for p in glob(glob_str, recursive=True):
            if any((Path(p).parent / filename).exists() for filename in conf.exclude_if_file_present):
                continue
            paths.add(Path(p).resolve())

    for glob_str in conf.exclude_globs:
        for p in glob(glob_str, recursive=True):
            excluded_paths.add(Path(p).resolve())
    return sorted(paths - excluded_paths)


async def watch_path(conf, file_path, client_factory):
    '''
    Follow one tailed path. All segment connections (the live segment and, during
    a rotation, the closing one) are owned by a per-path coordinator that is the
    sole authority on file identity and rotation; see ``coordinator.py``.
    '''
    assert file_path == file_path.resolve()
    coordinator = PathCoordinator(
        conf, file_path, client_factory, is_own_log=file_path in own_log_files)
    await coordinator.run()
