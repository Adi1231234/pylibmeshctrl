"""The upload's side of the agent's files protocol, against a scripted agent: no server needed.

The agent (meshcore.js) handles one tunnel's messages in order: "upload" opens the file and
answers uploadstart (or uploaderror with the reqid), each binary chunk is written and answered
with uploadack (or uploaderror WITHOUT a reqid, the file left open), and "uploaddone" closes
the file and answers uploaddone; with no file open it answers nothing.
"""
import asyncio
import io
import json

import pytest

from meshctrl import exceptions, files


class FakeAgent:
    """Stands in for the tunnel: plays the agent's part on what Files queues to send."""

    def __init__(self, fail_open=False, fail_write_at=None):
        self.fail_open, self.fail_write_at = fail_open, fail_write_at
        self.open, self.written, self.chunks = False, b"", 0
        self.answers = []

    def receive(self, message):
        if isinstance(message, str):
            cmd = json.loads(message)
            if cmd["action"] == "upload":
                self.open = not self.fail_open
                self.reqid = cmd["reqid"]
                self.answers.append({"action": "uploaderror", "reqid": cmd["reqid"]} if self.fail_open
                                    else {"action": "uploadstart", "reqid": cmd["reqid"]})
            elif cmd["action"] == "uploaddone" and self.open:
                self.open = False
                self.answers.append({"action": "uploaddone", "reqid": cmd["reqid"]})
            return
        if not self.open:
            assert message[0] == 0, "a stray chunk must never parse as a JSON command"
            return
        self.chunks += 1
        if self.chunks == self.fail_write_at:
            self.answers.append({"action": "uploaderror"})
            return
        self.written += message[1:] if message[0] == 0 else message
        self.answers.append({"action": "uploadack", "reqid": self.reqid})


async def run(data, agent, window=4, chunk=10):
    f = files.Files.__new__(files.Files)
    f._request_id, f._chunk_size, f._upload_window = 0, chunk, window
    f._message_queue = asyncio.Queue()
    f._current_request = None
    request = {"id": "upload_1", "data": {"action": "upload", "reqid": "upload_1", "path": "x"},
               "type": "upload", "source": io.BytesIO(data), "target": "x", "size": 0, "done_sent": False,
               "finished": asyncio.Event(), "errored": asyncio.Event(), "error": None, "return": None}
    f._current_request = request
    await f._message_queue.put(json.dumps(request["data"]))
    await f._start_upload()
    sent_before_any_answer = f._message_queue.qsize()
    while not request["finished"].is_set():
        while not f._message_queue.empty():
            agent.receive(f._message_queue.get_nowait())
        assert agent.answers, "stalled: nothing left to answer and the upload never finished"
        await f._handle_upload(json.dumps(agent.answers.pop(0)).encode())
    while not f._message_queue.empty():
        agent.receive(f._message_queue.get_nowait())
    return request, sent_before_any_answer


@pytest.mark.parametrize("size", [0, 1, 9, 10, 11, 39, 40, 41, 1000])
def test_upload_arrives_whole(size):
    data = bytes(range(256)) * 4
    data = data[:size]
    agent = FakeAgent()
    request, _ = asyncio.run(run(data, agent))
    assert request["error"] is None and request["return"] == {"result": True, "size": size}
    assert agent.written == data and not agent.answers


def test_small_upload_is_sent_whole_before_any_answer():
    # upload + 2 chunks + uploaddone, so the agent answers all of it in one round trip
    _, sent = asyncio.run(run(b"x" * 15, FakeAgent()))
    assert sent == 4


def test_data_that_looks_like_json_is_escaped():
    data = b'{"action":"rm"}'
    agent = FakeAgent()
    asyncio.run(run(data, agent, chunk=100))
    assert agent.written == data


def test_open_failure_fails_at_once_and_strays_stay_harmless():
    agent = FakeAgent(fail_open=True)
    request, _ = asyncio.run(run(b"[1]" + b"x" * 200, agent))
    assert isinstance(request["error"], exceptions.FileTransferError) and request["errored"].is_set()
    assert not agent.answers


def test_write_failure_fails_only_after_the_agent_drained_every_answer():
    agent = FakeAgent(fail_write_at=2)
    request, _ = asyncio.run(run(b"y" * 200, agent))
    assert isinstance(request["error"], exceptions.FileTransferError) and request["errored"].is_set()
    # nothing is left for the next request to mistake for its own
    assert not agent.answers and not agent.open
