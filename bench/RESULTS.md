# Vartaloop TTS bench — Pipecat service — 2027-01-02 02:43 — https://api.vartaloop.ai

## Latency (10 interleaved iterations, warm)

| path | text | TTFA p50 ms | TTFA p95 ms | E2E p50 ms | audio s | service − raw TTFA p50 ms |
|---|---|---|---|---|---|---|
| ws/raw | 1s | 57.2 | 68.6 | 289 | 2.24 |  |
| pipecat/ws | 1s | 54.8 | 68.6 | 290 | 2.16 | -2.4 |
| ws/raw | 3s | 55.3 | 88.8 | 1342 | 12.58 |  |
| pipecat/ws | 3s | 53.3 | 59.6 | 1391 | 13.08 | -2.4 |
