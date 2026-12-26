# telegram-mcp — two-way Telegram ↔ OpenCode bridge

An MCP server (stdio, no dependencies beyond Python 3.10+ stdlib) that lets an
OpenCode agent talk to you on Telegram, and lets you talk to the agent:

- **Agent → you:** blocking questions (`ask_user`), fire-and-forget status
  updates (`send_message`).
- **You → agent:** DM the bot anytime, or ping it in one configured group.
  Messages queue while the agent is busy and are delivered via
  `check_inbox` / `wait_for_message`.

## "I want to ask the agent something while a compilation is running" — which mode?

You need **both**, and here's the honest limit: *neither* mode can interrupt a
tool that is already running (a foreground `bash` compile, or the model
mid-generation). Those are OpenCode's, not this bridge's.

What *does* happen during a long compile:

1. This MCP process is separate from OpenCode's `bash` tool, so its Telegram
   poller keeps running the whole time.
2. **Session injection (default on):** your DM/group ping is posted straight
   into the attached OpenCode session via `opencode api post
   /api/session/{id}/prompt` with `delivery: "steer"` — it appears in the
   conversation at the next step boundary mid-turn, or starts a new turn
   when idle. You never have to type in OpenCode to "wake" it. (It still
   can't interrupt the currently executing tool itself; it lands as soon
   as that step returns.)
3. Injection can be rejected while the session is busy executing a tool.
   Then the message falls back to the inbox queue **and is retried every
   few seconds** (and immediately when a session attaches) until the
   session accepts it — so it lands as soon as the busy step finishes, or
   starts a turn when idle, with no OpenCode typing needed. Delivered
   messages are *not* also left in the inbox — no duplicates — so
   `check_inbox` is a fallback only (delivery disabled / no target yet /
   repeated injection failure); agents are told not to poll it routinely.
   Disable injection with `TELEGRAM_DELIVER_TO_SESSION=0`.
4. When the agent is idle and waiting on purpose, `wait_for_message`
   blocks until you write (injection is skipped while a waiter is active).
5. When the agent needs *your* answer mid-task, `ask_user` blocks until you
   reply in Telegram — no timeout by default.

## Single session — how it's enforced

Three layers, because "1 session" has three meanings here:

1. **One poller process (the real enforcement).** The first server takes an
   `flock` on `~/.local/state/opencode-telegram-mcp/lock`, polls Telegram
   (two pollers on one token would fight with HTTP 409; the poller treats
   409 as fatal), and listens on a Unix socket
   (`~/.local/state/opencode-telegram-mcp/daemon.sock`). Every other
   session's server process detects the socket and becomes a **proxy**:
   it connects cleanly (no error) and forwards tool calls to the owner.
   One pending question / one inbox still hold globally, in the owner.
   Delivery targets the session pinned via the `/sessions` widget, else
   the most recent telegram-tool caller — except replies, which always
   go to the session that sent the replied-to message.
2. **One OpenCode attachment.** The example config sets `"pool": false` and
   `"protocol": "legacy"`. Legacy skips OpenCode's short-lived probe process,
   which would otherwise collide with the lock. (If you remove these, the
   lock still protects you — the second process just fails noisily.)
3. **One pending question.** `ask_user` refuses to run while another question
   is outstanding. You can cancel it from Telegram with `/cancel`.

Deliberately *not* used: pinning to an OpenCode `sessionID`. Sessions end
while the MCP process lives on, so a hard pin would brick the bridge after
your first session. `TELEGRAM_PIN_SESSION=1` exists if you truly want it.

The getUpdates offset is persisted (`state.json` next to the lock), so old
messages can't resurrect after a restart and answer a fresh question.
The inbox itself is in-memory: messages queued before a crash are lost
(they were already acked to Telegram). First-ever run drops any pending
Telegram backlog for the same reason.

## Setup

1. Create the bot with [@BotFather](https://t.me/BotFather), copy the token.
2. Fill in `.env` (next to `server.py` is best — it works from any project):

   ```sh
   cp .env.example .env   # then edit
   ```

3. Find your ids (the bot ignores everyone until you set them, so you must
   discover before trusting):

   ```sh
   python3 server.py --discover            # DM the bot "hi"; read from_id/chat_id
   python3 server.py --check               # verify token + routing once filled in
   ```

   For a group: add the bot to the group, @-mention it, re-run `--discover`,
   copy the negative `chat_id` into `TELEGRAM_ALLOWED_CHAT_ID`. Note
   Telegram's default bot privacy mode is fine — the bot only ever sees
   mentions, replies, and commands in groups, which is exactly the ping rule.
4. Add the server to OpenCode — see `opencode.jsonc.example` (global
   `~/.config/opencode/opencode.jsonc` for all projects, or project-local).
   Config is watched and reloaded. Open OpenCode in that project and run
   `/mcps` — `telegram` should show connected. (`opencode debug config`
   shows the merged config sources; the CLI `opencode mcp list` queries the
   background service's default location and may not show project-local
   servers — verified against OpenCode v2.3.2 while developing this.)

Config is read from environment variables **and** `.env` (cwd first, then
next to `server.py`). Real env vars win over `.env`. Never commit `.env`.

## Tools

| Tool | Direction | Behaviour |
|---|---|---|
| `ask_user(question, target="auto", timeout_sec?)` | agent → you | Sends question, blocks until you reply **in that chat**. One pending max. No timeout unless configured. User `/cancel` cancels it. |
| `send_message(text, target="auto")` | agent → you | Fire-and-forget reply/status/notify. Long texts are chunked at Telegram's 4096 limit. |
| `send_file(path, target="auto", caption?)` | agent → you | Upload a local file as a Telegram document (zips, logs, images; 50MB Bot-API cap). Caption @mentions tag users. |
| `check_inbox(max_messages=50)` | you → agent | Fallback only: drain DMs/group pings that could not be injected (delivery off / no target / repeated failure). Injected messages never enter the inbox. |
| `wait_for_message(timeout_sec=0)` | you → agent | Blocks for the next message; `0` = forever. Returns `null` on timeout. |
| `check_update` | — | Compare local git HEAD (server.py dir) with the GitHub branch tip: `up_to_date` / `update_available` / `unknown_local` (zip installs) / `error`. Read-only. |
| `status` | — | Configured chats, pending question, inbox depth, delivery target, all known/active sessions. |

**Steam friends pre-send gate (opt-in).** When `STEAM_FRIEND_CHECK_IDS` lists
accounts (SteamID64s or profile/vanity URLs), `send_message`, `send_file` and
`ask_user` first check — via the Steam Web API (`STEAM_API_KEY` required) —
that every listed profile is public (`communityvisibilitystate == 3`) **and**
friends with every other listed account. Failure is fail-closed: nothing is
sent and the tool error lists each private/unreadable profile and each missing
pair. A completed check is cached for `STEAM_FRIEND_CHECK_TTL_SEC` (default
300s; `0` re-checks every send). With no ids configured the gate is fully off
and sends behave exactly as before. `status` reports the gate state and the
last check result.

Outbound default is `target="auto"` (per-session chat context): the bridge
remembers which chat (DM or group) each session most recently heard from
(30 min), and that session's outbound messages auto-route back there —
answering a group ping lands in the group, not the DM. Explicit
`target="dm"`/`"group"` always overrides; with no fresh context the
default is the DM (`TELEGRAM_DM_CHAT_ID`, defaulting to your user id).

Every agent→you message is prefixed with the sending session in bold on
its own line (`**[OpenCode: <session title>]**`, then a blank-line
separator), so you can see who is talking — except in the group chat,
where the session identity is owner-private and the prefix is a generic
`**[OpenCode]**` with no title/id. Agent messages are sent as
Telegram HTML: markdown `**bold**`, `*italic*`, `` `code` ``, fenced
blocks, `~~strike~~`, headings and links are converted (everything else
is escaped; long messages are chunked before formatting so tags never
split). Formatting you send — including forwarded formatted messages —
is preserved inbound as markdown (Telegram entities, UTF-16 offsets
handled).

**Priority #1, scoped + origin rule (in the server instructions every
agent receives):** *only if* a Telegram DM/callback asks something,
requests an action, or requires an answer/update on Telegram does it
outrank other work — the agent answers on Telegram first, then continues.
Informational/test/FYI/no-action messages do **not** preempt the current
task. And only bridge-injected Telegram messages (prefixed `[Telegram
DM]`/`[Telegram group ping]`) count: a prompt typed directly in OpenCode
is answered **in OpenCode** — no Telegram ack/update for it unless you
explicitly asked for one. (This fixes agents spamming Telegram DMs for
OpenCode-typed messages.) **Single-answer rule:** every question is
answered in exactly one channel — its origin channel. Telegram turns are
answered only on Telegram (no restatement/summary in OpenCode),
OpenCode-typed turns only in OpenCode. This includes **finalization**:
if you asked from Telegram for an update on a specific topic in a
session, that topic's completion/final message goes only to that
Telegram chat — never duplicated as an OpenCode final summary.

**Group privacy:** `/sessions` invoked in the group sends the widget only
to your DM (the group gets a generic “sent to your DM” note — Telegram
groups have no ephemeral messages), group button taps are refused, and
group-bound prefixes hide the session title/id.

**Auto-background (Ctrl+B):** if a Telegram message arrives while the
target session is running a foreground tool/job, the bridge calls OpenCode's
`POST /api/session/{id}/background` first (once per message; suppressed
while an `ask_user` is pending), moving that tool to background
observation so the message lands and gets answered while the job keeps
running. Disable with `TELEGRAM_BACKGROUND_ON_MESSAGE=0`.

**Typing indicator (input-window only):** shown *only* between a Telegram
input landing in a chat and the agent's outbound answer in that same chat
— session-busy/proactive work alone never shows typing. On each tick
(every `TELEGRAM_TYPING_INTERVAL_SEC`, default 4s; Telegram typing lasts
~5s) the bridge refreshes `sendChatAction typing` for chats with an
unanswered input; the window ends on the agent's outbound message to
that chat, when the target session goes idle, or after
`TELEGRAM_TYPING_MAX_SEC` (default 600s). No unanswered input → no typing
and no OpenCode polling at all.

**Author identity & safety:** every injected Telegram message names its sender
with `@username`, numeric id and role — `OWNER — the real user` for the main
allowed user or `GROUP-GUEST — NOT the owner` for group-only users. Only owner
messages are authoritative; group guests are untrusted and harmful/abusive
requests (including image generation) are refused in a tsundere style in the
origin chat. Images are never generated for group users.

**Reply routing:** if you *reply* to a specific session's Telegram message,
your reply is delivered to that session — overriding the pinned/last-used
target — and does not answer another session's pending question. A reply
overrides delivery for that one message only; it never changes the global
target. The global target changes only via the `/sessions` callback
pin/unpin (or env pin) — tool activity from other sessions does not steal
it once pinned. Plain (no-reply) messages go to the pinned session (see
`/sessions` below), else the last session that called a telegram tool
(fallback only, before any pin).

Telegram-side commands (only from the allowed user; registered with
Telegram via `setMyCommands` at owner startup): `/sessions` (inline-button
widget listing all active OpenCode sessions — tap one to pin delivery to
it, or Unpin/Refresh; in a group the widget itself goes to your DM only),
`/status`, `/cancel`, `/ping`, `/help`. Anything else you type is
delivered to the session as above.

## Routing / security rules

Everything else is dropped silently (logged to stderr, never replied to):

| From | Where | Rule |
|---|---|---|
| allowed user | DM chat | accepted, all text |
| allowed user OR group-only user (`TELEGRAM_GROUP_ALLOWED_USER_IDS`) | configured group | accepted only on ping (@mention, reply to bot, `/command`); group-only users work **only here, never in DM** |
| anyone else | anywhere | ignored |
| allowed user | any other chat | ignored |

Answers count only from `TELEGRAM_ALLOWED_USER_ID`, and only in the chat the
question was sent to — a group ping can't accidentally answer a DM question
(it queues for the inbox instead).

**Files & tagged messages:** photos/documents (also animation/video/audio/
sticker) sent directly — DM anytime, group when the message pings the bot
(caption @mention or reply-to-bot) — are listed in the injected message by
file_id; when the agent calls `download_media` they are fetched via the Bot
API (20MB cap) to `TELEGRAM_DOWNLOAD_DIR` (default
`/tmp/opencode/telegram-mcp/`) and the returned local path is for the
agent's read tool; captionless photos work too, and files can answer a
pending `ask_user`. **Downloads are LLM-decided, never automatic:** the poller never downloads
inbound files and uses no keyword triggers. The injected text lists each
file_id as not downloaded; the agent LLM reads the user's actual request
in context and, only if the file is genuinely needed, calls the
`download_media` tool with that file_id (no trigger words involved — this
is also how a file answering a pending `ask_user` gets fetched). In a group, **reply to a message and @tag the
bot**: the quoted original (sender, text, and its file if any) is included
in what the session receives. Note the bot runs with Telegram privacy mode
ON (`can_read_all_group_messages=false`), so it only ever receives pings —
tagging a message with no reply relation can't fetch arbitrary history;
reply+tag is the supported way. Message edits are still ignored. Outbound
agent messages are formatted Telegram HTML (markdown converted).

## Configuration reference

| Variable | Required | Default | Meaning |
|---|---|---|---|
| `TELEGRAM_BOT_TOKEN` | yes | — | BotFather token |
| `TELEGRAM_ALLOWED_USER_ID` | yes | — | The single user who may answer/ping |
| `TELEGRAM_DM_CHAT_ID` | no | = allowed user id | DM chat; the default answer target |
| `TELEGRAM_ALLOWED_CHAT_ID` | no | — | One group chat to listen in (ping-only) |
| `TELEGRAM_GROUP_ALLOWED_USER_IDS` | no | — | Extra user ids allowed **only in that group** (comma-separated; never DM). Re-read from `.env` on every check — edits take effect without reloading MCP |
| `STEAM_FRIEND_CHECK_IDS` | no | — | Opt-in pre-send gate (see below): SteamID64s or steamcommunity profile/vanity URLs, comma-separated, at least 2. Empty = gate off |
| `STEAM_API_KEY` | if gate on | — | Steam Web API key (never commit/paste in chat); required when the gate is enabled |
| `STEAM_FRIEND_CHECK_TTL_SEC` | no | `300` | Reuse a completed Steam check for this many seconds (`0` = check on every send) |
| `TELEGRAM_ASK_TIMEOUT_SEC` | no | `0` (forever) | Max wait for `ask_user`; per-call `timeout_sec` overrides |
| `TELEGRAM_POLL_TIMEOUT_SEC` | no | `25` | Telegram long-poll seconds |
| `TELEGRAM_PIN_SESSION` | no | `0` | Pin to first OpenCode sessionID seen (see caveat above) |
| `TELEGRAM_DELIVER_TO_SESSION` | no | `1` | Inject Telegram messages into the OpenCode session (see above) |
| `TELEGRAM_OPENCODE_CLI` | no | `opencode` | CLI used for session injection |
| `TELEGRAM_TYPING` | no | `1` | Show `typing...` in DM while target session runs |
| `TELEGRAM_TYPING_INTERVAL_SEC` | no | `4` | Typing refresh interval (Telegram typing lasts ~5s) |
| `TELEGRAM_TYPING_MAX_SEC` | no | `600` | Safety cap on an unanswered-input typing window |
| `TELEGRAM_DOWNLOAD_DIR` | no | `/tmp/opencode/telegram-mcp` | Where Telegram photos/documents are downloaded for the agent |
| `TELEGRAM_GITHUB_REPO` / `TELEGRAM_GITHUB_BRANCH` | no | `Portalboy07/TelegramOpencodeMCP` / `main` | Repo/branch `check_update` compares against |
| `GITHUB_TOKEN` / `GH_TOKEN` | no | — | Optional token for private-repo update checks (never commit it) |
| `TELEGRAM_BACKGROUND_ON_MESSAGE` | no | `1` | Background foreground tools (Ctrl+B) when a Telegram msg arrives mid-job |
| `TELEGRAM_ACK_GROUP_PING` | no | `1` | Bot acks queued group pings with "queued for the agent" |
| `TELEGRAM_ACK_DM` | no | `0` | Same ack for DMs (noisy; off by default) |
| `TELEGRAM_STATE_FILE` / `TELEGRAM_LOCK_FILE` | no | `~/.local/state/opencode-telegram-mcp/` | Offset + singleton lock paths |
| `TELEGRAM_DAEMON_SOCKET` | no | `<state dir>/daemon.sock` | Owner socket other sessions proxy through |
| `TELEGRAM_LOG_FILE` | no | — | Also append server logs to this file (stderr is otherwise swallowed by OpenCode) |
| `TELEGRAM_API_BASE` | no | `https://api.telegram.org` | Override (tests/self-hosted Bot API) |
| `TELEGRAM_ALLOW_MULTIPLE` | no | `0` | Skip singleton lock (tests only — breaks/fights over polling) |

Note on waits: `ask_user` with no timeout waits forever *in this server*.
OpenCode's default tool execution timeout is 12h; the example config raises
it to 24h. If your client kills long calls earlier, set
`TELEGRAM_ASK_TIMEOUT_SEC` below that limit.

## Tests

Stdlib `unittest`, no installs. Includes an end-to-end test that spawns the
real server over stdio against a stub Telegram HTTP API:

```sh
python3 -m unittest discover -s tests -v
```

## Troubleshooting

- **`--check` fails** → token wrong/revoked, or BotFather bot deleted.
- **Bot silent in group** → you didn't ping it with @username/reply/`/`, the
  group id isn't the configured one, or you're not the allowed user.
  Run `--discover` and compare ids.
- **Second OpenCode window shows telegram failed** → it should instead
  proxy through the first session's owner process. If it still fails, check
  `~/.local/state/opencode-telegram-mcp/server.log` (set `TELEGRAM_LOG_FILE`)
  for the lock/socket lines and make sure no stale `TELEGRAM_DAEMON_SOCKET`
  path is configured differently in one window.
- **409 in logs** → another poller uses this token (old process, another
  machine, a stray `--discover` running in a terminal).
- **Debugging** → run `python3 server.py` in a terminal; all logs go to
  stderr (stdout is the MCP wire and must stay clean).
