import gc
import glob
import multiprocessing as mp
import os
import struct
import subprocess
import sys

import pytest

import shm_pubsub

_NAMES = []


def _name(tag):
    name = "/shm_pubsub_py_%s_%d" % (tag, os.getpid())
    shm_pubsub.destroy(name)
    _NAMES.append(name)
    return name


@pytest.fixture(autouse=True)
def _remove_regions():
    yield
    while _NAMES:
        shm_pubsub.destroy(_NAMES.pop())
    assert glob.glob("/dev/shm/shm_pubsub_py_*_%d" % os.getpid()) == []


def _child(name, ready):
    topic = shm_pubsub.Topic(name)
    sub = topic.subscriber()
    ready.set()
    while True:
        got = sub.receive()
        if got == b"ping":
            break
    os._exit(0)


def test_loan_and_copy():
    name = _name("basic")
    topic = shm_pubsub.Topic(name)
    pub = topic.publisher()
    sub = topic.subscriber()
    view, ident = pub.loan(4)
    assert len(view.memoryview()) == 4
    view[:4] = b"abcd"
    pub.publish_loan(ident)
    taken, rid = sub.take()
    assert bytes(taken) == b"abcd"
    assert bytes(taken.memoryview()) == b"abcd"
    sub.release(rid)
    pub.publish(b"xy")
    assert sub.receive() == b"xy"
    assert sub.receive() is None


def test_loan_is_bounded_and_received_loans_are_read_only():
    name = _name("ro")
    topic = shm_pubsub.Topic(name)
    pub = topic.publisher()
    first = topic.subscriber()
    second = topic.subscriber()
    view, ident = pub.loan(4)
    try:
        view[:4] = b"123456"
        raise AssertionError("oversize assignment wrote past the loan")
    except ValueError:
        pass
    try:
        view[-10] = b"q"
        raise AssertionError("negative index wrote before the loan")
    except IndexError:
        pass
    view[-2:] = b"yz"
    view[:2] = b"ab"
    pub.publish_loan(ident)
    taken_a, id_a = first.take()
    taken_b, id_b = second.take()
    try:
        taken_a[:4] = b"evil"
        raise AssertionError("received loan accepted a write")
    except TypeError:
        pass
    view_b = taken_b.memoryview()
    assert view_b.readonly
    assert bytes(view_b) == b"abyz"
    assert bytes(taken_a) == b"abyz"
    assert bytes(taken_b) == b"abyz"
    first.release(id_a)
    second.release(id_b)


def _view_from_dropped_topic(name):
    topic = shm_pubsub.Topic(name)
    pub = topic.publisher()
    sub = topic.subscriber()
    pub.publish(b"keep")
    taken, _ident = sub.take()
    return taken.memoryview()


def test_view_keeps_topic_mapped():
    view = _view_from_dropped_topic(_name("keep"))
    gc.collect()
    assert bytes(view) == b"keep"


_CLOSE_WITH_LIVE_DEPENDENTS = """
import shm_pubsub, sys
topic = shm_pubsub.Topic(sys.argv[1])
pub = topic.publisher()
sub = topic.subscriber()
pub.publish(b"keep")
taken, ident = sub.take()
view = taken.memoryview()
topic.close()
assert bytes(view) == b"keep"
assert bytes(taken) == b"keep"
sub.release(ident)
pub.publish(b"more")
assert sub.receive() == b"more"
pub.close()
sub.close()
assert len(bytes(view)) == 4
try:
    topic.publisher()
    raise AssertionError("closed topic created an endpoint")
except shm_pubsub.Error:
    pass
print("ok")
"""


def test_explicit_close_keeps_native_topic_for_dependents():
    # In a child, so a use after unmap fails the test instead of the run.
    name = _name("close")
    env = dict(os.environ, PYTHONPATH=os.pathsep.join(sys.path))
    done = subprocess.run(
        [sys.executable, "-c", _CLOSE_WITH_LIVE_DEPENDENTS, name],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert done.returncode == 0, done.stderr
    assert done.stdout.strip() == "ok"


def test_published_and_released_loans_are_invalid():
    name = _name("inval")
    topic = shm_pubsub.Topic(name)
    pub = topic.publisher()
    sub = topic.subscriber()
    view, ident = pub.loan(2)
    view[:] = b"hi"
    pub.publish_loan(ident)
    for action in (lambda: view.__setitem__(slice(None), b"no"), lambda: bytes(view)):
        try:
            action()
            raise AssertionError("published loan still usable")
        except ValueError:
            pass
    taken, rid = sub.take()
    assert bytes(taken) == b"hi"
    sub.release(rid)
    try:
        bytes(taken)
        raise AssertionError("released loan still readable")
    except ValueError:
        pass
    assert topic.free_blocks() == 256


def test_publish_statuses_match_publish_result_ok():
    name = _name("status")
    topic = shm_pubsub.Topic(name)
    pub = topic.publisher()
    assert pub.publish(b"nobody") == shm_pubsub.NO_SUBSCRIBERS
    view, ident = pub.loan(1)
    view[:] = b"n"
    assert pub.publish_loan(ident) == shm_pubsub.NO_SUBSCRIBERS
    try:
        bytes(view)
        raise AssertionError("loan published to nobody still usable")
    except ValueError:
        pass
    full = topic.subscriber()
    for _ in range(8):  # DefaultConfig::kQueueCapacity
        assert pub.publish(b"f") == shm_pubsub.OK
    other = topic.subscriber()
    assert pub.publish(b"p") == shm_pubsub.PARTIAL
    view, ident = pub.loan(1)
    view[:] = b"q"
    assert pub.publish_loan(ident) == shm_pubsub.PARTIAL
    assert other.receive() == b"p" and other.receive() == b"q"
    other.close()
    try:
        pub.publish(b"x")
        raise AssertionError("publish into a full queue did not raise")
    except shm_pubsub.Error as e:
        assert e.status == shm_pubsub.QUEUE_FULL
    while full.receive() is not None:
        pass
    assert topic.free_blocks() == 256


def test_multiprocess():
    name = _name("mp")
    topic = shm_pubsub.Topic(name)
    ready = mp.Event()
    child = mp.Process(target=_child, args=(name, ready))
    child.start()
    ready.wait(2)
    topic.publisher().publish(b"ping")
    child.join(2)
    assert child.exitcode == 0


def test_layout11_rejected_with_version_text():
    name = _name("v11")
    path = "/dev/shm" + name
    header = struct.pack(
        "<IIQQQ", 2, 11, 0x53484D5055425355, 0xE8497CC3DB394C7D, 1064960
    )
    with open(path, "wb") as f:
        f.write(header)
        f.truncate(1064960)
    with pytest.raises(shm_pubsub.Error) as caught:
        shm_pubsub.Topic(name)
    e = caught.value
    assert e.status == 12
    assert str(e) == (
        "shm_pubsub status 12: shared-memory layout version mismatch: "
        "region 11, this build 12"
    )
    assert "11" in str(e) and "12" in str(e)
    os.unlink(path)


def test_protocol1_hash_rejected():
    name = _name("p1")
    path = "/dev/shm" + name
    header = struct.pack(
        "<IIQQQ", 2, 12, 0x53484D5055425355, 0x681271E817D4EE35, 1069056
    )
    with open(path, "wb") as f:
        f.write(header)
        f.truncate(1069056)
    with pytest.raises(shm_pubsub.Error) as caught:
        shm_pubsub.Topic(name)
    e = caught.value
    assert e.status == 12
    assert str(e) == (
        "shm_pubsub status 12: shared-memory layout or configuration mismatch"
    )
    os.unlink(path)


def test_error_without_detail_keeps_status_text():
    assert str(shm_pubsub.Error(12)) == "shm_pubsub status 12"
    assert str(shm_pubsub.Error(12, "")) == "shm_pubsub status 12"
    assert shm_pubsub.Error(12, "").detail is None
    assert str(shm_pubsub.Error(12, "x")) == "shm_pubsub status 12: x"


class _EmptyDetailLib:
    def __init__(self, last_error):
        self._last_error = last_error

    def shm_pubsub_topic_open(self, name, out):
        return 12

    def shm_pubsub_last_error(self):
        return self._last_error


def test_empty_what_means_no_detail(monkeypatch):
    for value in (b"", None):
        monkeypatch.setattr(shm_pubsub, "lib", lambda value=value: _EmptyDetailLib(value))
        with pytest.raises(shm_pubsub.Error) as caught:
            shm_pubsub.Topic("/shm_pubsub_py_empty")
        assert caught.value.status == 12
        assert str(caught.value) == "shm_pubsub status 12"
        assert caught.value.detail is None
