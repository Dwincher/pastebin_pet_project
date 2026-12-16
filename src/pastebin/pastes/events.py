from pastebin.events.producer import EventProducer
from pastebin.events.schemas import PASTE_VIEWED, PasteViewedPayload, build_envelope
from pastebin.events.topics import PASTE_VIEWS


async def emit_view_event(
    producer: EventProducer,
    public_id: str,
    viewer_id: int | None,
    request_id: str | None,
) -> None:
    envelope = build_envelope(
        PASTE_VIEWED,
        public_id,
        PasteViewedPayload(public_id=public_id, viewer_id=viewer_id, request_id=request_id),
    )
    await producer.send_best_effort(PASTE_VIEWS, envelope)
