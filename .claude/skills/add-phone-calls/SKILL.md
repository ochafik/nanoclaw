---
name: add-phone-calls
description: Add phone call support to NanoClaw. Agents can make and receive calls via Twilio. Audio pipeline (STT/TTS/Twilio bridge) runs on host; Claude streams inside containers. Supports concurrent calls, barge-in, DTMF, call recording, and privileged CLI agents. Use when user wants phone calls, Twilio integration, voice agents, or "call someone".
---

# Add Phone Calls to NanoClaw

This skill ports the voice pipeline from [voice-assist](https://github.com/ochafik/voice-assist) into NanoClaw, enabling agents to make and receive phone calls via Twilio.

## Architecture Overview

```
                    ┌──────────────────────────────────────────────────┐
                    │                   HOST PROCESS                    │
                    │                                                   │
  Twilio           │  ┌─────────┐    ┌─────┐    ┌──────────────────┐  │
  Media  ◄────────►│  │ Phone   │◄──►│ STT │◄──►│  Claude Agent    │  │
  Stream           │  │ Channel │    │ VAD │    │  SDK (streaming)  │  │
  (mulaw 8kHz)     │  │         │◄──►│     │    │                  │  │
                    │  │ Express │    └─────┘    │  session.ts      │  │
                    │  │ + WS    │               │  handleConnection│  │
                    │  │ server  │◄──►┌─────┐    │                  │  │
                    │  │         │    │ TTS │    └────────┬─────────┘  │
                    │  └─────────┘    │Pool │             │            │
                    │                 └─────┘     pathToClaudeCode     │
                    │                             Executable           │
                    │                                    │             │
                    └────────────────────────────────────┼─────────────┘
                                                         │
                                              ┌──────────▼──────────┐
                                              │  CONTAINER          │
                                              │  (Apple Container   │
                                              │   or Docker)        │
                                              │                     │
                                              │  claude CLI         │
                                              │  + hangup/DTMF MCP  │
                                              │  + Bash/Read/Write  │
                                              └─────────────────────┘
```

**Two execution models coexist:**

1. **Streaming sessions** (phone calls): The SDK runs on the host, creating a long-lived Claude session. The SDK spawns the Claude CLI inside a container via a wrapper script. Audio flows through the host (never enters the container). Text flows between SDK and container via stdin/stdout.

2. **Batch agents** (WhatsApp): Existing nanoclaw model — spawn container, send JSON via stdin, get JSON result via stdout, exit. Batch agents can REQUEST phone calls via `make_call` IPC tool, which triggers a streaming session on the host.

**Key principle:** Audio stays on host. Text goes to container. Container is sandboxed.

## Initial Questions

Ask the user:

> I'll add phone call support to NanoClaw. A few questions:
>
> 1. **Twilio credentials?** Do you have `TWILIO_ACCOUNT_SID`, `TWILIO_AUTH_TOKEN`, and a `TWILIO_PHONE_NUMBER`?
> 2. **Public URL?** Do you have a `PUBLIC_BASE_URL` for Twilio webhooks (e.g. from cloudflared or ngrok)?
> 3. **STT service?** Is [moshi-server](https://github.com/kyutai-labs/moshi) running? (default: `ws://localhost:8090/api/asr-streaming`)
> 4. **TTS service?** Is the MCP say-server running? (PocketTTS via `uv run say-server.py --stdio`)
> 5. **Voice-assist repo?** Is it checked out locally? (default: `../voice-assist`). If yes I'll copy the audio library from there. If no I'll write it from scratch.

Store answers and proceed.

---

## Step 1: Install Host Dependencies

The host needs the Claude Agent SDK (for streaming sessions), MCP SDK (for TTS), Twilio, Express, and audio libraries:

```bash
npm install @anthropic-ai/claude-agent-sdk @modelcontextprotocol/sdk ws express twilio @msgpack/msgpack
npm install -D @types/ws @types/express
```

## Step 2: Create the Voice Library (`src/voice/`)

Create `src/voice/` with self-contained modules ported from voice-assist. These handle audio, STT, TTS, and the streaming session bridge.

### Source file mapping

If voice-assist is available locally, copy these files and fix import paths:

| Source (voice-assist)                  | Destination (nanoclaw)              | Import path changes needed           |
|----------------------------------------|-------------------------------------|--------------------------------------|
| `src/session.ts`                       | `src/voice/session.ts`              | All `./utils/X` → `./X`, `./mcp-tts-manager` → `./mcp-tts-manager`, `./stt/X` → `./X`, `./vad/X` → `./X` |
| `src/utils/virtual-ws.ts`             | `src/voice/virtual-ws.ts`           | `../session` → `./session`, `./logger` stays |
| `src/mcp-tts-manager.ts`              | `src/voice/mcp-tts-manager.ts`      | `./utils/logger` → `./logger`        |
| `src/stt/stt-service.ts`              | `src/voice/stt-service.ts`          | `./types` → `./stt-types`, `../utils/queue` → `./queue`, `../utils/logger` → `./logger` |
| `src/stt/types.ts`                    | `src/voice/stt-types.ts`            | None                                 |
| `src/vad/processor.ts`                | `src/voice/vad-processor.ts`        | `../stt/stt-service` → `./stt-service`, `../utils/ema` → `./ema`, `../utils/logger` → `./logger` |
| `src/utils/ema.ts`                    | `src/voice/ema.ts`                  | None (self-contained)                |
| `src/utils/queue.ts`                  | `src/voice/queue.ts`                | None (self-contained)                |
| `src/utils/logger.ts`                 | `src/voice/logger.ts`               | None (self-contained)                |
| `src/utils/tts-filter.ts`             | `src/voice/tts-filter.ts`           | None (self-contained)                |
| `src/utils/audio-prefill-buffer.ts`   | `src/voice/audio-prefill-buffer.ts` | None (self-contained)                |
| `src/utils/call-recorder.ts`          | `src/voice/call-recorder.ts`        | `./logger` stays                     |
| `src/utils/call-session-dir.ts`       | `src/voice/call-session-dir.ts`     | None (self-contained)                |
| `src/twilio/audio.ts`                 | `src/voice/twilio-audio.ts`         | None (self-contained)                |
| `src/twilio/sessions.ts`              | `src/voice/twilio-sessions.ts`      | None (self-contained)                |
| `src/phone-assist/mcp-tools.ts`       | `src/voice/phone-mcp-tools.ts`      | None                                 |
| `src/audio/thinking-sound.ts`         | `src/voice/thinking-sound.ts`       | None (self-contained)                |

If voice-assist is NOT available, write each module from scratch following the interfaces below (each file is 30-200 lines). The key modules:

### Core interfaces (implement these if writing from scratch)

**session.ts** — The streaming session handler (~900 lines, the core loop):
- Exports `handleConnection(ws: WebSocket, config: SessionConfig): Promise<void>`
- Exports `buildVoiceSystemPrompt(params: { direction, userName? }): string`
- Exports `SessionConfig` interface with: `model`, `projectPath`, `allowedTools`, `permissionMode`, `callSession?`, `tts?`, `systemPrompt?`, `appendSystemPrompt?`, `mcpServers?`, `ttsPool?`, `pathToClaudeCodeExecutable?`
- Uses `unstable_v2_createSession` / `unstable_v2_resumeSession` from `@anthropic-ai/claude-agent-sdk`
- Feeds text deltas to TTS manager via streaming filter
- Handles barge-in (`session.query.interrupt()`)
- Sends binary audio frames: `[charStart:u32 LE][charEnd:u32 LE][Float32 PCM]`
- Signals `thinking_start`/`thinking_end` around tool execution
- Passes `pathToClaudeCodeExecutable` to SDK (wrapper script that runs claude inside container)
- Sets system prompt via env vars `CLAUDE_SYSTEM_PROMPT` / `CLAUDE_APPEND_SYSTEM_PROMPT` (SDK workaround)
- Injects MCP servers via `session.query.setMcpServers()` post-creation (SDK workaround)

**virtual-ws.ts** — In-process WebSocket bridge:
- Exports `createVirtualWebSocket(config, handlers): VirtualWSSession`
- `handlers.onJsonMessage(msg)` — receives ServerMessage JSON
- `handlers.onBinaryAudio(samples, charStart, charEnd)` — receives Float32 PCM frames
- Uses EventEmitter internally, bridges to `handleConnection()`

**mcp-tts-manager.ts** — MCP TTS with pool:
- Spawns `say-server.py` via `StdioClientTransport`
- Queue-based API: `createTTSQueue` → `addTTSText` → `endTTSQueue` + `pollTTSAudio`
- Emits events: `audioStart`, `audioChunk({ samples, durationSec }, charStart, charEnd)`, `audioEnd`
- `createTTSPool(maxSize)` — lazily creates instances, blocks acquire when all busy

**stt-service.ts** — Kyutai moshi-server WebSocket client:
- Sends msgpack `{ type: 'Audio', pcm: [...] }`
- Receives msgpack `{ type: 'Word', text }`, `{ type: 'Step', prs: [speech, pause, silence] }`
- Exposes `async *messages()` async generator

**vad-processor.ts** — Voice Activity Detection:
- Smooths pause score via EMA
- Detects end-of-speech (pause > threshold → flush STT → emit transcript)
- Detects barge-in (word during TTS → emit interrupt)
- `feedAudio(samples)` → forwards to STT service

**twilio-audio.ts** — Audio transcoding:
- `twilioToFloat32(base64Mulaw, targetRate)` — mulaw 8kHz → Float32
- `float32ToTwilio(samples, sampleRate)` — Float32 → mulaw 8kHz base64
- `generateDTMFAudio(digits)` — ITU-T Q.23 dual-tone generation
- Linear interpolation resampling

**phone-mcp-tools.ts** — Phone call MCP tools:
- `createPhoneMcpServer({ hangup, sendDTMF })` using `createSdkMcpServer`
- `hangup` tool — returns `{ aborted: boolean }` for barge-in detection
- `send_dtmf` tool — accepts digit string

**call-session-dir.ts** — Per-call isolation:
- Creates `~/.claude-called/sessions/<timestamp>-<direction>-<phone>/`
- Subdirs: `config/` (credentials), `project/` (transcripts), `workdir/` (cwd)
- Exports macOS keychain credentials for container

### Fix for mcp-tts-manager.ts `say-server.py` path

In voice-assist, the say-server path is relative to the source tree. In nanoclaw, change it to use the `SAY_SERVER_PATH` environment variable:

```typescript
// In mcp-tts-manager.ts, replace the hardcoded path:
const SAY_SERVER_PATH = process.env.SAY_SERVER_PATH || 'say-server.py';
```

## Step 3: Create the Container Wrapper Script

The SDK's `pathToClaudeCodeExecutable` needs a wrapper that runs the Claude CLI inside a container. This replaces voice-assist's `scripts/claude-podman` but uses nanoclaw's container runtime.

Create `scripts/claude-in-container`:

```bash
#!/bin/bash
#
# Wrapper for Claude CLI that runs inside a container.
# Used by phone call streaming sessions via pathToClaudeCodeExecutable.
#
# The SDK treats non-.js executables as native binaries, so all args
# (SDK-generated flags) arrive as $@.
#
# Injected flags:
#   --include-partial-messages  (token-by-token streaming via stream_event)
#
# Required env vars (set by phone-channel.ts):
#   CALL_CONFIG_DIR     Per-call credentials dir
#   CALL_PROJECT_DIR    Per-call transcript dir
#   CALL_WORK_DIR       Per-call working directory
#
# Optional env vars:
#   CALL_ENV_DIR                Filtered env file dir (ANTHROPIC_API_KEY etc.)
#   CALL_GROUP_DIR              Group folder to mount at /workspace/group
#   NANOCLAW_CONTAINER_RUNTIME  'container' (Apple Container) or 'docker' (default: container)
#   NANOCLAW_CONTAINER_IMAGE    Container image (default: nanoclaw-agent:latest)
#   CLAUDE_SYSTEM_PROMPT        Custom system prompt
#   CLAUDE_APPEND_SYSTEM_PROMPT Extra system prompt text
#   CLAUDE_SESSION_ID           Session UUID
#   CLAUDE_CALL_WORKDIR         Working directory inside container
#

set -euo pipefail

RUNTIME="${NANOCLAW_CONTAINER_RUNTIME:-container}"
IMAGE="${NANOCLAW_CONTAINER_IMAGE:-nanoclaw-agent:latest}"

ARGS=(run -i --rm)

# Per-call credentials (mounted as ~/.claude inside container)
if [ -n "${CALL_CONFIG_DIR:-}" ]; then
  ARGS+=(-v "$CALL_CONFIG_DIR:/home/node/.claude")
fi

# Per-call transcript landing zone
if [ -n "${CALL_PROJECT_DIR:-}" ]; then
  # The container's entrypoint sources env from /workspace/env-dir/env
  # Claude Code looks for transcripts in ~/.claude/projects/-workdir/
  ARGS+=(-v "$CALL_PROJECT_DIR:/home/node/.claude/projects/-workdir/")
fi

# Group folder (agent memory, CLAUDE.md)
if [ -n "${CALL_GROUP_DIR:-}" ]; then
  ARGS+=(-v "$CALL_GROUP_DIR:/workspace/group")
fi

# Filtered env file (auth tokens only, read-only)
if [ -n "${CALL_ENV_DIR:-}" ] && [ -d "$CALL_ENV_DIR" ]; then
  if [ "$RUNTIME" = "docker" ]; then
    ARGS+=(-v "$CALL_ENV_DIR:/workspace/env-dir:ro")
  else
    ARGS+=(--mount "type=bind,source=$CALL_ENV_DIR,target=/workspace/env-dir,readonly")
  fi
fi

ARGS+=("$IMAGE")

# Build claude CLI flags
CLI_ARGS=(--include-partial-messages)

if [ -n "${CLAUDE_SESSION_ID:-}" ]; then
  CLI_ARGS+=(--session-id "$CLAUDE_SESSION_ID")
fi

if [ -n "${CLAUDE_SYSTEM_PROMPT:-}" ]; then
  CLI_ARGS+=(--system-prompt "$CLAUDE_SYSTEM_PROMPT")
elif [ -n "${CLAUDE_APPEND_SYSTEM_PROMPT:-}" ]; then
  CLI_ARGS+=(--append-system-prompt "$CLAUDE_APPEND_SYSTEM_PROMPT")
fi

# The container's entrypoint runs the agent-runner by default.
# For streaming sessions we need the SDK CLI directly.
# Override entrypoint to run the SDK CLI with our flags.
# nanoclaw-agent:latest has @anthropic-ai/claude-code installed globally.
exec "$RUNTIME" "${ARGS[@]}" claude "${CLI_ARGS[@]}" "$@"
```

Make executable: `chmod +x scripts/claude-in-container`

**Runtime detection:** Check nanoclaw's `container-runner.ts` for `spawn('container'` vs `spawn('docker'`. If the user ran `/convert-to-docker`, set `NANOCLAW_CONTAINER_RUNTIME=docker` in `.env`.

## Step 4: Create the Phone Channel (`src/phone-channel.ts`)

This is the main integration module. It runs an Express + WebSocket server for Twilio media streams and orchestrates per-call streaming sessions.

```typescript
// src/phone-channel.ts
//
// Phone call orchestrator for NanoClaw.
// Runs Twilio webhook server, creates per-call streaming Claude sessions,
// wires STT/VAD/TTS audio pipeline.

import express from 'express';
import { createServer } from 'http';
import { WebSocketServer, WebSocket } from 'ws';
import twilio from 'twilio';
import path from 'path';
import fs from 'fs';
import pino from 'pino';

import { createVirtualWebSocket, type VirtualWSSession, type ServerMessage } from './voice/virtual-ws.js';
import { createCallSessionDir } from './voice/call-session-dir.js';
import { createCallRecorder, type CallRecorder } from './voice/call-recorder.js';
import { createTTSPool, type TTSPool } from './voice/mcp-tts-manager.js';
import { RealSTTService } from './voice/stt-service.js';
import { VADProcessor } from './voice/vad-processor.js';
import { createPhoneMcpServer, PHONE_ALLOWED_TOOLS } from './voice/phone-mcp-tools.js';
import { float32ToTwilio, twilioToFloat32, generateDTMFAudio } from './voice/twilio-audio.js';
import { AudioPrefillBuffer } from './voice/audio-prefill-buffer.js';
import { createThinkingPlayer } from './voice/thinking-sound.js';
import { setLogFile, flog } from './voice/logger.js';
import { sessionManager, type CallSession } from './voice/twilio-sessions.js';
import { buildVoiceSystemPrompt, type SessionConfig } from './voice/session.js';
import { DATA_DIR } from './config.js';

const logger = pino({
  level: process.env.LOG_LEVEL || 'info',
  transport: { target: 'pino-pretty', options: { colorize: true } }
});

export interface PhoneChannelConfig {
  sttUrl: string;
  maxConcurrentCalls: number;
  twilioAccountSid: string;
  twilioAuthToken: string;
  twilioPhoneNumber: string;
  publicBaseUrl: string;
  port?: number;           // Twilio webhook port (default: 5757)
  model?: string;          // Claude model for calls
  ttsVoice?: string;       // TTS voice name
  defaultInstructions?: string;
  containerRuntime?: string; // 'container' or 'docker'
  containerImage?: string;
}

export interface CallResult {
  duration: number;
  recordingPath: string;
  transcript: string;
  outcome: string;
  sessionDir: string;
  error?: string;
}

export interface PhoneChannel {
  makeCall(phone: string, instructions: string, groupFolder: string): Promise<CallResult>;
  start(): Promise<void>;
  dispose(): Promise<void>;
}

export function createPhoneChannel(config: PhoneChannelConfig): PhoneChannel {
  const {
    sttUrl,
    maxConcurrentCalls,
    twilioAccountSid,
    twilioAuthToken,
    twilioPhoneNumber,
    publicBaseUrl,
    port = 5757,
    model = 'claude-sonnet-4-5-20250929',
    ttsVoice,
    defaultInstructions = 'You are a helpful phone assistant.',
    containerRuntime = 'container',
    containerImage = 'nanoclaw-agent:latest',
  } = config;

  let activeCalls = 0;
  const ttsPool: TTSPool = createTTSPool(maxConcurrentCalls);
  const twilioClient = twilio(twilioAccountSid, twilioAuthToken);

  // Resolve the container wrapper script path
  const wrapperScript = path.resolve(process.cwd(), 'scripts', 'claude-in-container');

  // Express app + servers
  const app = express();
  const server = createServer(app);
  const wss = new WebSocketServer({ server, path: '/media-stream' });
  app.use(express.urlencoded({ extended: true }));
  app.use(express.json());

  // Pending inbound sessions (pre-created before TwiML response)
  const pendingInboundSessions = new Map<string, {
    session: VirtualWSSession;
    buffer: AudioPrefillBuffer;
    jsonHandler: { fn: (msg: ServerMessage) => void };
    sessionId: string;
  }>();

  // Active media connections for DTMF
  const mediaConnections = new Map<string, { ws: WebSocket; streamSid: string }>();

  // Resolve env dir for container auth
  function getEnvDir(): string | undefined {
    const envDir = path.join(DATA_DIR, 'env');
    if (fs.existsSync(path.join(envDir, 'env'))) return envDir;
    return undefined;
  }

  // Build session config for a call
  function buildCallSessionConfig(
    direction: 'outbound' | 'inbound',
    phone: string,
    groupFolder?: string,
  ): { sessionConfig: SessionConfig; callDir: ReturnType<typeof createCallSessionDir>; callRef: { callSid: string | null } } {
    const callDir = createCallSessionDir(direction, phone);
    setLogFile(callDir.logPath);
    flog('phone-channel', 'Call session created', { root: callDir.root, direction, phone });

    // Phone MCP tools — callSid set later when media stream connects
    const callRef: { callSid: string | null } = { callSid: null };
    const phoneMcp = createPhoneMcpServer({
      hangup: async () => {
        if (callRef.callSid) {
          try {
            await twilioClient.calls(callRef.callSid).update({ status: 'completed' });
          } catch (err) {
            flog('phone-channel', 'Hangup failed', { error: String(err) });
          }
        }
        return { aborted: false };
      },
      sendDTMF: async (digits) => {
        flog('phone-channel', 'DTMF request', { digits, callSid: callRef.callSid });
        // DTMF is sent via media stream audio (see media handler)
      },
    });

    // Set env vars for container wrapper
    const envDir = getEnvDir();
    const groupDir = groupFolder
      ? path.resolve(process.cwd(), 'groups', groupFolder)
      : undefined;

    const sessionConfig: SessionConfig = {
      model,
      projectPath: callDir.workDir,
      chrome: false,
      allowedTools: [
        ...PHONE_ALLOWED_TOOLS,
        'mcp__nanoclaw__*', // IPC tools if needed
      ],
      permissionMode: 'acceptEdits',
      callSession: {
        configDir: callDir.configDir,
        projectDir: callDir.projectDir,
        workDir: callDir.workDir,
        sessionId: callDir.sessionId,
      },
      mcpServers: { phone: phoneMcp },
      tts: { voice: ttsVoice },
      ttsPool,
      appendSystemPrompt: buildVoiceSystemPrompt({ direction }),
      pathToClaudeCodeExecutable: wrapperScript,
    };

    // Set env vars that the wrapper script reads
    process.env.CALL_CONFIG_DIR = callDir.configDir;
    process.env.CALL_PROJECT_DIR = callDir.projectDir;
    process.env.CALL_WORK_DIR = callDir.workDir;
    process.env.NANOCLAW_CONTAINER_RUNTIME = containerRuntime;
    process.env.NANOCLAW_CONTAINER_IMAGE = containerImage;
    if (envDir) process.env.CALL_ENV_DIR = envDir;
    if (groupDir) process.env.CALL_GROUP_DIR = groupDir;

    return { sessionConfig, callDir, callRef };
  }

  // --- Twilio Webhook Endpoints ---

  app.get('/health', (_req, res) => {
    res.json({ status: 'ok', activeCalls, maxConcurrentCalls });
  });

  // Inbound call handler — pre-buffers greeting before answering
  app.post('/incoming-call', async (req, res) => {
    const callSid = req.body.CallSid;
    const from = req.body.From;
    const to = req.body.To;

    logger.info({ callSid, from, to }, 'Incoming call');

    if (activeCalls >= maxConcurrentCalls) {
      logger.warn('Rejecting call — at capacity');
      res.type('text/xml');
      res.send(`<?xml version="1.0" encoding="UTF-8"?><Response><Say>Sorry, all lines are busy.</Say><Hangup/></Response>`);
      return;
    }
    activeCalls++;

    const { sessionConfig, callDir, callRef } = buildCallSessionConfig('inbound', from);
    callRef.callSid = callSid;

    // Pre-create session with audio prefill buffer
    const buffer = new AudioPrefillBuffer(1000);

    const jsonHandlerBox: { fn: (msg: ServerMessage) => void } = {
      fn: (msg) => { if (msg.type === 'audio_end') buffer.seal(); },
    };

    const prefillSession = createVirtualWebSocket(sessionConfig, {
      onJsonMessage: (msg) => jsonHandlerBox.fn(msg),
      onBinaryAudio: (samples) => buffer.push(samples),
    });

    prefillSession.send({ type: 'init' });
    prefillSession.send({
      type: 'user_text',
      text: `[CALL: Incoming from ${from || 'unknown'}]\nYour task: ${defaultInstructions}\nThe call is connecting now. Answer with a greeting.`,
    });

    // Wait for greeting audio (~1s or TTS complete)
    await buffer.ready;
    logger.info({ bufferedMs: Math.round(buffer.bufferedMs) }, 'Greeting buffered');

    pendingInboundSessions.set(callSid, {
      session: prefillSession,
      buffer,
      jsonHandler: jsonHandlerBox,
      sessionId: callDir.sessionId,
    });

    // Return TwiML
    const host = req.get('host');
    const protocol = req.secure || req.get('x-forwarded-proto') === 'https' ? 'wss' : 'ws';
    res.type('text/xml');
    res.send(`<?xml version="1.0" encoding="UTF-8"?>
<Response>
  <Connect>
    <Stream url="${protocol}://${host}/media-stream">
      <Parameter name="callSid" value="${callSid}" />
      <Parameter name="direction" value="inbound" />
    </Stream>
  </Connect>
</Response>`);
  });

  // Outbound call handler (Twilio calls this when callee answers)
  app.post('/outbound-handler', (req, res) => {
    const sessionId = req.query.session_id as string;
    const callSid = req.body.CallSid;
    logger.info({ callSid, sessionId }, 'Outbound call answered');

    const host = req.get('host');
    const protocol = req.secure || req.get('x-forwarded-proto') === 'https' ? 'wss' : 'ws';
    res.type('text/xml');
    res.send(`<?xml version="1.0" encoding="UTF-8"?>
<Response>
  <Connect>
    <Stream url="${protocol}://${host}/media-stream">
      <Parameter name="callSid" value="${callSid}" />
      <Parameter name="sessionId" value="${sessionId}" />
      <Parameter name="direction" value="outbound" />
    </Stream>
  </Connect>
</Response>`);
  });

  // Call status callback
  app.post('/call-status', (req, res) => {
    const status = req.body.CallStatus;
    const sessionId = req.query.session_id as string;
    if (sessionId && ['completed', 'failed', 'busy', 'no-answer', 'canceled'].includes(status)) {
      activeCalls = Math.max(0, activeCalls - 1);
      logger.info({ sessionId, status, activeCalls }, 'Call ended');
    }
    res.sendStatus(200);
  });

  // --- WebSocket Media Stream Handler ---

  wss.on('connection', (twilioWs: WebSocket) => {
    let streamSid: string | null = null;
    let callSid: string | null = null;
    let sessionId: string | null = null;
    let direction: 'inbound' | 'outbound' = 'inbound';

    let sttService: RealSTTService | null = null;
    let vadProcessor: VADProcessor | null = null;
    let isBotSpeaking = false;
    let botSpeakingTimer: ReturnType<typeof setTimeout> | null = null;
    let pendingAudioDurationMs = 0;
    let session: VirtualWSSession | null = null;
    let recorder: CallRecorder | null = null;

    const clearTwilioBuffer = () => {
      if (streamSid) twilioWs.send(JSON.stringify({ event: 'clear', streamSid }));
    };

    const sendAudioToTwilio = (samples: Float32Array) => {
      if (!streamSid) return;
      const base64 = float32ToTwilio(samples, 24000);
      twilioWs.send(JSON.stringify({
        event: 'media', streamSid, media: { payload: base64 },
      }));
      recorder?.recordOutbound(samples);
    };

    twilioWs.on('message', async (data) => {
      try {
        const msg = JSON.parse(data.toString());

        switch (msg.event) {
          case 'start': {
            streamSid = msg.start.streamSid;
            callSid = msg.start.customParameters?.callSid;
            sessionId = msg.start.customParameters?.sessionId;
            direction = (msg.start.customParameters?.direction as any) || 'inbound';

            logger.info({ streamSid, callSid, direction }, 'Media stream started');
            if (sessionId && streamSid) {
              mediaConnections.set(sessionId, { ws: twilioWs, streamSid });
            }

            const thinkingPlayer = createThinkingPlayer(sendAudioToTwilio);

            const handleJsonMessage = (msg: ServerMessage) => {
              if (msg.type === 'audio_start') {
                isBotSpeaking = true;
                pendingAudioDurationMs = 0;
                if (botSpeakingTimer) { clearTimeout(botSpeakingTimer); botSpeakingTimer = null; }
              } else if (msg.type === 'audio_end') {
                const delay = Math.max(pendingAudioDurationMs, 500);
                if (botSpeakingTimer) clearTimeout(botSpeakingTimer);
                botSpeakingTimer = setTimeout(() => {
                  isBotSpeaking = false;
                  botSpeakingTimer = null;
                }, delay);
              } else if (msg.type === 'thinking_start') {
                thinkingPlayer.start();
              } else if (msg.type === 'thinking_end' || msg.type === 'assistant_start') {
                thinkingPlayer.stop();
              }
            };

            // Check for pre-created inbound session
            const pending = callSid ? pendingInboundSessions.get(callSid) : undefined;
            if (pending) {
              pendingInboundSessions.delete(callSid!);
              session = pending.session;
              sessionId = pending.sessionId;
              pending.jsonHandler.fn = handleJsonMessage;

              // Flush prefilled greeting
              pending.buffer.flush(sendAudioToTwilio);
              isBotSpeaking = true;
              pendingAudioDurationMs = pending.buffer.bufferedMs;
            } else {
              // Fresh session (outbound)
              const { sessionConfig } = buildCallSessionConfig(direction, '');

              session = createVirtualWebSocket(sessionConfig, {
                onJsonMessage: handleJsonMessage,
                onBinaryAudio: (samples) => {
                  isBotSpeaking = true;
                  pendingAudioDurationMs += (samples.length / 24000) * 1000;
                  sendAudioToTwilio(samples);
                },
                onClose: () => thinkingPlayer.stop(),
              });
              session.send({ type: 'init' });
            }

            // Start STT + VAD
            sttService = new RealSTTService(sttUrl);
            try {
              await sttService.connect();

              vadProcessor = new VADProcessor(sttService, {
                onFinalTranscript: (text) => {
                  flog('stt', 'Final transcript', { text });
                  session?.send({ type: 'user_text', text });
                },
                onBargeIn: () => {
                  isBotSpeaking = false;
                  pendingAudioDurationMs = 0;
                  if (botSpeakingTimer) { clearTimeout(botSpeakingTimer); botSpeakingTimer = null; }
                  clearTwilioBuffer();
                },
                onStopCommand: () => {
                  session?.send({ type: 'barge_in', spokenCharIndex: 0 });
                  isBotSpeaking = false;
                  clearTwilioBuffer();
                },
                isSpeaking: () => isBotSpeaking,
              });
              vadProcessor.start();
            } catch (err) {
              logger.error({ error: err }, 'STT connection failed');
              sttService = null;
            }
            break;
          }

          case 'media': {
            const audioSamples = twilioToFloat32(msg.media.payload, 24000);
            vadProcessor?.feedAudio(audioSamples);
            recorder?.recordInbound(audioSamples);
            break;
          }

          case 'dtmf': {
            const digit = msg.dtmf?.digit;
            if (digit && session) {
              session.send({ type: 'user_text', text: `[Caller pressed DTMF: ${digit}]` });
            }
            break;
          }

          case 'stop':
            vadProcessor?.stop();
            sttService?.disconnect();
            session?.close();
            if (recorder) await recorder.finalize().catch(() => {});
            if (sessionId) mediaConnections.delete(sessionId);
            break;
        }
      } catch (err) {
        logger.error({ error: err }, 'Media handler error');
      }
    });

    twilioWs.on('close', () => {
      vadProcessor?.stop();
      sttService?.disconnect();
      session?.close();
      if (sessionId) mediaConnections.delete(sessionId);
    });
  });

  // --- Public API ---

  async function makeCall(phone: string, instructions: string, groupFolder: string): Promise<CallResult> {
    if (activeCalls >= maxConcurrentCalls) {
      throw new Error(`At capacity (${activeCalls}/${maxConcurrentCalls})`);
    }
    activeCalls++;

    const { sessionConfig, callDir, callRef } = buildCallSessionConfig('outbound', phone, groupFolder);
    const callRecorder = createCallRecorder(callDir.recordingPath);
    let callTranscript = '';
    let callOutcome = '';
    const startTime = Date.now();

    return new Promise(async (resolve, reject) => {
      try {
        // Create streaming session with audio prefill
        const buffer = new AudioPrefillBuffer(1000);
        let sessionClosed = false;

        const vsSession = createVirtualWebSocket(sessionConfig, {
          onJsonMessage: (msg) => {
            if (msg.type === 'assistant_end') {
              callTranscript += `Assistant: ${msg.fullText}\n`;
              callOutcome = msg.fullText; // Last assistant message = outcome
            }
            if (msg.type === 'audio_end') buffer.seal();
          },
          onBinaryAudio: (samples) => buffer.push(samples),
          onClose: () => {
            sessionClosed = true;
          },
        });

        vsSession.send({ type: 'init' });
        vsSession.send({
          type: 'user_text',
          text: `[CALL: Outbound to ${phone}]\nYour task: ${instructions}\nThe call is connecting now. Greet the other party.`,
        });

        // Wait for greeting
        await buffer.ready;

        // Initiate Twilio call
        const callSessionId = crypto.randomUUID();
        const call = await twilioClient.calls.create({
          to: phone,
          from: twilioPhoneNumber,
          url: `${publicBaseUrl}/outbound-handler?session_id=${callSessionId}`,
          statusCallback: `${publicBaseUrl}/call-status?session_id=${callSessionId}`,
          statusCallbackEvent: ['initiated', 'ringing', 'answered', 'completed'],
          statusCallbackMethod: 'POST',
        });

        callRef.callSid = call.sid;

        // The media stream handler will pick up the session when Twilio connects
        // For now, store it so the handler can find it
        pendingInboundSessions.set(call.sid, {
          session: vsSession,
          buffer,
          jsonHandler: { fn: () => {} },
          sessionId: callSessionId,
        });

        // Wait for call to complete (poll session status)
        const checkInterval = setInterval(() => {
          if (sessionClosed) {
            clearInterval(checkInterval);
            activeCalls = Math.max(0, activeCalls - 1);
            callRecorder.finalize().then(() => {
              resolve({
                duration: Math.round((Date.now() - startTime) / 1000),
                recordingPath: callDir.recordingPath,
                transcript: callTranscript,
                outcome: callOutcome,
                sessionDir: callDir.root,
              });
            }).catch(() => {
              resolve({
                duration: Math.round((Date.now() - startTime) / 1000),
                recordingPath: callDir.recordingPath,
                transcript: callTranscript,
                outcome: callOutcome,
                sessionDir: callDir.root,
              });
            });
          }
        }, 1000);

        // Safety timeout (30 minutes)
        setTimeout(() => {
          clearInterval(checkInterval);
          activeCalls = Math.max(0, activeCalls - 1);
          vsSession.close();
          resolve({
            duration: Math.round((Date.now() - startTime) / 1000),
            recordingPath: callDir.recordingPath,
            transcript: callTranscript,
            outcome: callOutcome || 'Call timed out',
            sessionDir: callDir.root,
          });
        }, 30 * 60 * 1000);

      } catch (err) {
        activeCalls = Math.max(0, activeCalls - 1);
        reject(err);
      }
    });
  }

  async function start(): Promise<void> {
    return new Promise((resolve) => {
      server.listen(port, () => {
        logger.info({ port, maxConcurrentCalls }, 'Phone channel started');
        resolve();
      });
    });
  }

  async function dispose(): Promise<void> {
    wss.clients.forEach(c => c.close());
    await ttsPool.dispose().catch(() => {});
    server.close();
  }

  return { makeCall, start, dispose };
}
```

**Important:** This is a starting implementation. The actual code will be refined during implementation — the above captures the complete architecture and wiring. Claude Code should use it as a detailed blueprint.

## Step 5: Add `make_call` IPC Tool (Container Side)

Edit `container/agent-runner/src/ipc-mcp.ts`. Add after the existing tools:

```typescript
tool(
  'make_call',
  `Make a phone call. The call runs on the host with its own streaming Claude session.
The call agent has access to all tools and can browse, search, and take actions.
Provide clear instructions for what the call agent should accomplish.

Use wait=true (default) to block until the call completes and get the result.
Use wait=false to fire-and-forget — the result will be posted to the group when done.`,
  {
    phone_number: z.string().describe('Phone number (E.164 format, e.g. +14155551234)'),
    instructions: z.string().describe('What the call agent should do/say'),
    wait: z.boolean().default(true).describe('Wait for result (true) or fire-and-forget (false)'),
  },
  async (args) => {
    const data = {
      type: 'make_call',
      phone_number: args.phone_number,
      instructions: args.instructions,
      chatJid,
      groupFolder,
      timestamp: new Date().toISOString(),
    };

    const filename = writeIpcFile(TASKS_DIR, data);
    const callId = filename.replace('.json', '');

    if (!args.wait) {
      return {
        content: [{
          type: 'text',
          text: `Call initiated (${callId}). Result will be posted to the group when complete.`,
        }],
      };
    }

    // Poll for result file (host writes it when call ends)
    const resultPath = path.join(IPC_DIR, 'call_results', `${callId}.json`);
    const timeoutMs = 30 * 60 * 1000; // 30 minute max (calls can be long)
    const pollMs = 2000;
    const deadline = Date.now() + timeoutMs;

    while (Date.now() < deadline) {
      if (fs.existsSync(resultPath)) {
        const result = JSON.parse(fs.readFileSync(resultPath, 'utf-8'));
        fs.unlinkSync(resultPath);
        return {
          content: [{ type: 'text', text: JSON.stringify(result, null, 2) }],
        };
      }
      await new Promise(r => setTimeout(r, pollMs));
    }

    return {
      content: [{
        type: 'text',
        text: `Call timed out after ${timeoutMs / 60000} minutes. Check the group for updates.`,
      }],
    };
  }
),
```

Also ensure `call_results` directory exists:

```typescript
const CALL_RESULTS_DIR = path.join(IPC_DIR, 'call_results');
fs.mkdirSync(CALL_RESULTS_DIR, { recursive: true });
```

**Container timeout fix:** For containers that use `make_call` with `wait=true`, the container timeout must be extended. In the `processMessage()` function in `src/index.ts`, when a message triggers a container that might make calls, override the timeout:

```typescript
// In runContainerAgent options, increase timeout for groups with call capability
const timeout = group.containerConfig?.timeout || CONTAINER_TIMEOUT;
```

Or better: when the `make_call` IPC fires, the HOST should extend the container's deadline (this is already implicit since the container polls a file that the host creates — the container only stays alive while polling).

## Step 6: Integrate with Host (`src/index.ts`)

### 6a. Import and initialize phone channel

Add near the top of `src/index.ts`:

```typescript
import { createPhoneChannel, type PhoneChannel, type CallResult } from './phone-channel.js';

let phoneChannel: PhoneChannel | null = null;
```

In the main startup function, after WhatsApp connects:

```typescript
// Initialize phone channel if Twilio is configured
if (process.env.TWILIO_ACCOUNT_SID && process.env.TWILIO_AUTH_TOKEN && process.env.TWILIO_PHONE_NUMBER) {
  phoneChannel = createPhoneChannel({
    sttUrl: process.env.STT_URL || 'ws://localhost:8090/api/asr-streaming',
    maxConcurrentCalls: parseInt(process.env.MAX_CONCURRENT_CALLS || '1', 10),
    twilioAccountSid: process.env.TWILIO_ACCOUNT_SID,
    twilioAuthToken: process.env.TWILIO_AUTH_TOKEN,
    twilioPhoneNumber: process.env.TWILIO_PHONE_NUMBER,
    publicBaseUrl: process.env.PUBLIC_BASE_URL || '',
    port: parseInt(process.env.PHONE_PORT || '5757', 10),
    model: process.env.PHONE_MODEL || 'claude-sonnet-4-5-20250929',
    ttsVoice: process.env.TTS_VOICE,
    defaultInstructions: process.env.INBOUND_CALL_INSTRUCTIONS || 'You are a helpful phone assistant.',
    containerRuntime: process.env.NANOCLAW_CONTAINER_RUNTIME || 'container',
    containerImage: process.env.NANOCLAW_CONTAINER_IMAGE || CONTAINER_IMAGE,
  });
  await phoneChannel.start();
  logger.info('Phone channel started');
}
```

### 6b. Handle `make_call` IPC

In the IPC handler function (where `schedule_task` is handled), add:

```typescript
case 'make_call': {
  if (!phoneChannel) {
    logger.warn('make_call received but phone channel not configured');
    break;
  }

  const { phone_number, instructions, chatJid: callChatJid, groupFolder: callGroupFolder } = data;
  const callId = file.replace('.json', '');

  // Run call asynchronously — write result file when done
  phoneChannel.makeCall(phone_number, instructions, callGroupFolder)
    .then(async (result: CallResult) => {
      // Write result for polling container agent
      const resultDir = path.join(DATA_DIR, 'ipc', callGroupFolder, 'call_results');
      fs.mkdirSync(resultDir, { recursive: true });
      fs.writeFileSync(path.join(resultDir, `${callId}.json`), JSON.stringify(result, null, 2));

      // Post summary to originating WhatsApp group
      const summary = `📞 Call to ${phone_number} completed (${result.duration}s).\n\nOutcome: ${result.outcome}`;
      try {
        await sock.sendMessage(callChatJid, { text: summary });
      } catch (err) {
        logger.error({ err, callChatJid }, 'Failed to send call summary');
      }
    })
    .catch(async (err: Error) => {
      const resultDir = path.join(DATA_DIR, 'ipc', callGroupFolder, 'call_results');
      fs.mkdirSync(resultDir, { recursive: true });
      fs.writeFileSync(path.join(resultDir, `${callId}.json`), JSON.stringify({ error: err.message }));

      try {
        await sock.sendMessage(callChatJid, { text: `📞 Call to ${phone_number} failed: ${err.message}` });
      } catch {}
    });

  break;
}
```

## Step 7: Add Database Schema

Edit `src/db.ts` to add call history:

```typescript
// In initDatabase(), add:
db.exec(`
  CREATE TABLE IF NOT EXISTS call_history (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    caller_id TEXT NOT NULL,
    callee_id TEXT,
    direction TEXT NOT NULL,
    duration INTEGER,
    outcome TEXT,
    recording_path TEXT,
    session_dir TEXT,
    group_folder TEXT,
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP
  );
  CREATE INDEX IF NOT EXISTS idx_call_history_caller ON call_history(caller_id);
`);
```

Add helper functions:

```typescript
export function storeCallHistory(call: {
  callerId: string;
  calleeId?: string;
  direction: string;
  duration?: number;
  outcome?: string;
  recordingPath?: string;
  sessionDir?: string;
  groupFolder?: string;
}): void {
  db.prepare(`INSERT INTO call_history (caller_id, callee_id, direction, duration, outcome, recording_path, session_dir, group_folder)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?)`)
    .run(call.callerId, call.calleeId, call.direction, call.duration, call.outcome, call.recordingPath, call.sessionDir, call.groupFolder);
}

export function getCallerHistory(callerId: string, limit = 5): any[] {
  return db.prepare(`SELECT * FROM call_history WHERE caller_id = ? ORDER BY created_at DESC LIMIT ?`)
    .all(callerId, limit);
}
```

## Step 8: Environment Variables

Add to `.env`:

```bash
# Phone Call Configuration
TWILIO_ACCOUNT_SID=              # Twilio account SID
TWILIO_AUTH_TOKEN=               # Twilio auth token
TWILIO_PHONE_NUMBER=             # Your Twilio number (E.164)
PUBLIC_BASE_URL=                 # Public URL for webhooks (cloudflared/ngrok)
STT_URL=ws://localhost:8090/api/asr-streaming  # moshi-server
PHONE_PORT=5757                  # Twilio webhook server port
PHONE_MODEL=claude-sonnet-4-5-20250929   # Model for phone calls
MAX_CONCURRENT_CALLS=1           # Max simultaneous calls (sizes TTS pool)
TTS_VOICE=cosette                # TTS voice name
SAY_SERVER_PATH=                 # Path to say-server.py (for TTS)
INBOUND_CALL_INSTRUCTIONS=       # Default prompt for incoming calls
NANOCLAW_CONTAINER_RUNTIME=container  # 'container' or 'docker'
```

## Step 9: Agent Voice Skill

Create `container/skills/agent-phone.md`:

```markdown
# Phone Call Behavior

You are on a live phone call. Your text output is spoken aloud via TTS.

## Rules

1. **ONE sentence per turn max.** Short and natural. Then STOP and wait.
2. **NEVER repeat yourself.** If you said it, they heard it. Move on.
3. **Be casual and direct.** Like a real phone call, not written text.
4. **No markdown, no formatting.** Plain text only — it goes through TTS.
5. **When done, say goodbye and IMMEDIATELY call hangup in the same turn.**

## Reveal information one piece at a time

Let the other party pull info from you:
- "Hi, I'd like to order a pizza for pickup." → (what kind?) "Margherita." → (name?) "Olivier."
- WRONG: "I'd like to order a margherita pizza for pickup under the name Olivier."

## @User prefix

Lines starting with `@User: ` are NOT spoken aloud — only the operator sees them.
Use for status updates: `@User: They put me on hold.`

## Available Tools

- `mcp__phone__hangup` — End the call
- `mcp__phone__send_dtmf` — Send touch-tone digits (for IVR menus)
- Standard tools: Bash, Read, Write, WebSearch, WebFetch
```

This content is already embedded in `buildVoiceSystemPrompt()` in session.ts as `appendSystemPrompt`. The skill file is for reference — it does NOT need to be loaded separately.

## Step 10: Privileged CLI Agent

For direct call control from the terminal (without going through WhatsApp), add a CLI script:

Create `scripts/call.ts`:

```typescript
#!/usr/bin/env tsx
// scripts/call.ts — Make a phone call from the command line
//
// Usage:
//   npx tsx scripts/call.ts +14155551234 "Order a pizza margherita for pickup"
//
// This runs on the host (no container) with full audio pipeline.

import 'dotenv/config';
import { createPhoneChannel } from '../src/phone-channel.js';

const [,, phone, instructions] = process.argv;

if (!phone || !instructions) {
  console.error('Usage: call.ts <phone> <instructions>');
  process.exit(1);
}

const channel = createPhoneChannel({
  sttUrl: process.env.STT_URL || 'ws://localhost:8090/api/asr-streaming',
  maxConcurrentCalls: 1,
  twilioAccountSid: process.env.TWILIO_ACCOUNT_SID!,
  twilioAuthToken: process.env.TWILIO_AUTH_TOKEN!,
  twilioPhoneNumber: process.env.TWILIO_PHONE_NUMBER!,
  publicBaseUrl: process.env.PUBLIC_BASE_URL!,
  model: process.env.PHONE_MODEL || 'claude-sonnet-4-5-20250929',
  ttsVoice: process.env.TTS_VOICE,
});

await channel.start();
console.log(`Calling ${phone}...`);

try {
  const result = await channel.makeCall(phone, instructions, 'main');
  console.log(`\nCall completed (${result.duration}s)`);
  console.log(`Outcome: ${result.outcome}`);
  console.log(`Recording: ${result.recordingPath}`);
  console.log(`Transcript:\n${result.transcript}`);
} catch (err) {
  console.error('Call failed:', err);
} finally {
  await channel.dispose();
  process.exit(0);
}
```

Add to `package.json` scripts:

```json
"call": "tsx scripts/call.ts"
```

Usage: `npm run call -- +14155551234 "Book a table for 2 at 7pm"`

## Step 11: Testing

### 11a. TypeScript compilation

```bash
npm run build
```

### 11b. Test IPC tool manually

```bash
mkdir -p data/ipc/main/tasks
cat > data/ipc/main/tasks/test-call.json << 'EOF'
{
  "type": "make_call",
  "phone_number": "+1234567890",
  "instructions": "Say hello and ask how they are",
  "chatJid": "test@g.us",
  "groupFolder": "main"
}
EOF
```

### 11c. End-to-end test

1. Start STT: moshi-server running at `ws://localhost:8090`
2. Start NanoClaw: `npm run dev`
3. Start tunnel: `cloudflared tunnel --url http://localhost:5757`
4. Set `PUBLIC_BASE_URL` in `.env` to the tunnel URL
5. Test outbound: `npm run call -- +1234567890 "Ask about their hours"`
6. Test via WhatsApp: `@Andy call +1234567890 and ask about their return policy`

## Summary of Changes

| File | Action | Purpose |
|------|--------|---------|
| `src/voice/` (17 files) | New directory | Voice pipeline library (from voice-assist) |
| `src/phone-channel.ts` | New | Twilio server + call orchestrator |
| `scripts/claude-in-container` | New | Container wrapper for streaming sessions |
| `scripts/call.ts` | New | Privileged CLI call tool |
| `container/agent-runner/src/ipc-mcp.ts` | Edit | Add `make_call` tool |
| `src/index.ts` | Edit | Phone channel init + IPC handler |
| `src/db.ts` | Edit | Add `call_history` table |
| `container/skills/agent-phone.md` | New | Voice behavior documentation |
| `package.json` | Edit | Add dependencies + call script |
| `.env` | Edit | Twilio + STT/TTS config |
