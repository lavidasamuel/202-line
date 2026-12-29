# The 202 Line — bridge

A tiny WebSocket bridge that lets Sam's Telnyx phone line (202-990-9993)
play live internet radio: Telnyx opens a bidirectional MP3 media stream
to `bridge.py`, which pulls a station's live stream with ffmpeg,
transcodes it to low-bitrate MP3, and sends it back as media frames.

Run: `pip install -r requirements.txt && STATION_URL=<stream-url> python3 bridge.py`
Listens on port 8765.
