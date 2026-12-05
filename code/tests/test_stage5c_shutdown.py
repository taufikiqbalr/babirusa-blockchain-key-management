"""Exercise the actual cancellation point behind the old cleanup stall."""
import asyncio

import pytest

from abobft.stage2 import tcp


class ClosingWriter:
    def __init__(self):
        self.entered=asyncio.Event()
        self.release=asyncio.Event()
        self.closed=False

    def close(self):self.closed=True

    async def wait_closed(self):
        self.entered.set()
        await self.release.wait()


def test_writer_cleanup_preserves_task_cancellation():
    async def scenario():
        writer=ClosingWriter()
        task=asyncio.create_task(tcp._close(writer))
        await writer.entered.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):await task
        assert writer.closed
    asyncio.run(scenario())


def test_transport_worker_shutdown_finishes_when_cancel_hits_rpc_cleanup(monkeypatch):
    async def scenario():
        writer=ClosingWriter()
        async def call(*args,**kwargs):
            await tcp._close(writer)
            return {}
        monkeypatch.setattr(tcp,'rpc_call',call)
        async def handler(request):return {}
        transport=tcp.AsyncPeerTransport('a',{'a':['127.0.0.1',1],'b':['127.0.0.1',2]},handler)
        transport.enqueue('b',{'kind':'test'})
        await writer.entered.wait()
        await asyncio.wait_for(transport.close(),1.)
        assert transport._workers=={}
        assert writer.closed
    asyncio.run(scenario())
