from contextlib import ExitStack
from hashlib import sha1
import os
from os import chdir
from pathlib import Path
from signal import SIGINT, SIGTERM
from socket import getfqdn
from subprocess import Popen, TimeoutExpired

import pytest
from test_e2e import poll_until, terminate_process


client_token = 'topsecret'
client_token_hash = sha1(client_token.encode()).hexdigest()


@pytest.mark.parametrize('sig', [SIGTERM, SIGINT], ids=['SIGTERM', 'SIGINT'])
def test_signal_stops_server_and_agent(tmp_path, twinport, sig):
    '''
    The server stops on the signal while an agent is connected, and the agent
    stops on it while the server is gone. Both exit with status 0 within a few
    seconds and log that they are shutting down.
    '''
    chdir(tmp_path)
    Path('agent-src').mkdir()
    Path('server-dst').mkdir()
    Path('agent-src/sample.log').write_text('2021-02-22 Hello world!\n')
    mangled_src_path = str(Path('agent-src').resolve()).strip('/').replace('/', '~')
    dst_file = Path('server-dst') / getfqdn() / mangled_src_path / 'sample.log'
    server_cmd = [
        'logline-server',
        '--bind', f'127.0.0.1:{twinport}',
        '--dest', 'server-dst',
        '--client-token-hash', client_token_hash,
        '--log', 'server.log',
    ]
    agent_cmd = [
        'logline-agent',
        '--scan', 'agent-src/*.log',
        '--server', f'127.0.0.1:{twinport}',
        '--log', 'agent.log',
    ]
    with ExitStack() as stack:
        server_process = stack.enter_context(Popen(server_cmd))
        stack.callback(terminate_process, server_process)
        poll_until(lambda: 'Listening on' in Path('server.log').read_text(), [server_process], what='server listening')
        agent_process = stack.enter_context(Popen(agent_cmd, env={**os.environ, 'CLIENT_TOKEN': client_token}))
        stack.callback(terminate_process, agent_process)
        poll_until(lambda: dst_file.read_text() == '2021-02-22 Hello world!\n', [server_process, agent_process],
                   what='log file copied')

        server_process.send_signal(sig)
        assert wait_for_exit(server_process) == 0
        server_log = Path('server.log').read_text()
        assert f'Received {sig.name}, shutting down' in server_log
        assert 'Closing 1 client connections' in server_log
        assert 'Server stopped' in server_log
        assert 'Traceback' not in server_log

        agent_process.send_signal(sig)
        assert wait_for_exit(agent_process) == 0
        agent_log = Path('agent.log').read_text()
        assert f'Received {sig.name}, shutting down' in agent_log
        assert 'Logline Agent stopped' in agent_log


def wait_for_exit(process, timeout=4):
    try:
        return process.wait(timeout=timeout)
    except TimeoutExpired:
        pytest.fail(f'{process.args[0]} did not exit within {timeout} s')
