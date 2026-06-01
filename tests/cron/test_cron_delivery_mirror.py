"""Tests for mirroring cron deliveries into gateway topic sessions."""

from types import SimpleNamespace
from unittest.mock import patch

from gateway.config import Platform


def test_deliver_result_mirrors_successful_live_adapter_send_to_topic(monkeypatch):
    import cron.scheduler as scheduler

    job = {
        "id": "job123",
        "name": "Topic Cron",
        "deliver": "telegram:-1003971164066:702",
    }

    class ImmediateFuture:
        def result(self, timeout=None):
            return SimpleNamespace(success=True, raw_response={"message_id": 456})

    class RunningLoop:
        def is_running(self):
            return True

    class Adapter:
        def send(self, chat_id, text, metadata=None):
            self.sent = (chat_id, text, metadata)
            return object()

    adapter = Adapter()

    monkeypatch.setattr(scheduler, "load_config", lambda: {"cron": {"wrap_response": True}})

    with patch(
        "gateway.config.load_gateway_config",
        return_value=SimpleNamespace(
            platforms={Platform.TELEGRAM: SimpleNamespace(enabled=True)}
        ),
    ), patch("agent.async_utils.safe_schedule_threadsafe", return_value=ImmediateFuture()), \
         patch("gateway.mirror.mirror_to_session") as mock_mirror:
        error = scheduler._deliver_result(
            job,
            "Resultado do cron",
            adapters={Platform.TELEGRAM: adapter},
            loop=RunningLoop(),
        )

    assert error is None
    mock_mirror.assert_called_once()
    assert mock_mirror.call_args.kwargs == {
        "platform": "telegram",
        "chat_id": "-1003971164066",
        "message_text": adapter.sent[1],
        "source_label": "cron:job123",
        "thread_id": "702",
        "user_id": None,
        "create_if_missing": True,
        "platform_message_id": "456",
        "metadata": {
            "job_id": "job123",
            "job_name": "Topic Cron",
            "platform": "telegram",
            "chat_id": "-1003971164066",
            "thread_id": "702",
            "platform_message_id": "456",
        },
    }


def test_deliver_result_mirrors_successful_standalone_send_to_topic(monkeypatch):
    import cron.scheduler as scheduler

    job = {
        "id": "job456",
        "name": "Standalone Cron",
        "deliver": "telegram:-1003971164066:701",
    }

    monkeypatch.setattr(scheduler, "load_config", lambda: {"cron": {"wrap_response": False}})

    async def fake_send_to_platform(platform, pconfig, chat_id, content, thread_id=None, media_files=None):
        assert platform == Platform.TELEGRAM
        assert chat_id == "-1003971164066"
        assert thread_id == "701"
        return {"ok": True, "raw_response": {"message_id": 789}}

    with patch(
        "gateway.config.load_gateway_config",
        return_value=SimpleNamespace(
            platforms={Platform.TELEGRAM: SimpleNamespace(enabled=True)}
        ),
    ), patch("tools.send_message_tool._send_to_platform", side_effect=fake_send_to_platform), \
         patch("gateway.mirror.mirror_to_session") as mock_mirror:
        error = scheduler._deliver_result(job, "Standalone output")

    assert error is None
    mock_mirror.assert_called_once()
    assert mock_mirror.call_args.kwargs["platform"] == "telegram"
    assert mock_mirror.call_args.kwargs["chat_id"] == "-1003971164066"
    assert mock_mirror.call_args.kwargs["thread_id"] == "701"
    assert mock_mirror.call_args.kwargs["message_text"] == "Standalone output"
    assert mock_mirror.call_args.kwargs["source_label"] == "cron:job456"
    assert mock_mirror.call_args.kwargs["create_if_missing"] is True
    assert mock_mirror.call_args.kwargs["platform_message_id"] == "789"
