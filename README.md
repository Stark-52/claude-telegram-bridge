# Claude Telegram Bridge

Control [Claude Code](https://docs.anthropic.com/en/docs/claude-code) CLI from Telegram. Send messages, photos, voice notes, and documents — get Claude's responses right in your chat.

## Features

- **Text messages** → runs through `claude -p` and streams the response back
- **Photos & documents** → Claude analyzes images and files you send
- **Voice messages** → transcribed via OpenAI Whisper, then sent to Claude
- **Conversation memory** → `--continue` mode keeps context across messages
- **Live streaming** → edits the Telegram message in real-time as Claude responds
- **Sequential queue** → messages are processed one at a time, no pile-up
- **Auto-split** → long responses (>4096 chars) are split into multiple messages
- **Security** → only responds to your whitelisted chat ID

## Prerequisites

- **Python 3.10+**
- **[Claude Code CLI](https://docs.anthropic.com/en/docs/claude-code)** installed and authenticated (`claude` must be in your PATH)
- **Telegram bot token** (from [@BotFather](https://t.me/BotFather))
- *(Optional)* OpenAI API key for voice transcription

## Setup

### 1. Create a Telegram bot

1. Open [@BotFather](https://t.me/BotFather) on Telegram
2. Send `/newbot` and follow the prompts
3. Copy the **bot token** (looks like `123456:ABC-DEF...`)

### 2. Get your chat ID

1. Start a chat with your new bot (send `/start`)
2. Open `https://api.telegram.org/bot<YOUR_TOKEN>/getUpdates` in a browser
3. Find `"chat":{"id":123456789}` — that number is your chat ID

### 3. Install

```bash
git clone https://github.com/Stark-52/claude-telegram-bridge.git
cd claude-telegram-bridge
pip install -r requirements.txt
cp .env.example .env
```

### 4. Configure

Edit `.env` with your values:

```env
TELEGRAM_BOT_TOKEN=your_bot_token_here
TELEGRAM_CHAT_ID=your_chat_id_here

# Optional — voice transcription
# OPENAI_API_KEY=sk-...

# Optional — Claude's working directory (defaults to $HOME)
# CLAUDE_CWD=/path/to/your/project
```

## Usage

```bash
python bridge.py                # default 30min timeout per command
python bridge.py -t 900         # 15 minute timeout
```

### Bot commands

| Command | Description |
|---------|-------------|
| `/start` | Show help |
| `/status` | Uptime, queue, session info |
| `/queue` | Current task queue |
| `/context` | Toggle conversation memory on/off |
| `/reset` | Start a fresh conversation |
| `/stop` | Shut down the bot |

Any other message is sent to Claude as a prompt.

## Running as a service

### macOS (launchd)

```bash
# Edit the plist to set your path
nano setup/claude-telegram.plist
# Change /path/to/claude-telegram-bridge to your actual path

# Install
cp setup/claude-telegram.plist ~/Library/LaunchAgents/com.claude.telegram-bridge.plist
launchctl load ~/Library/LaunchAgents/com.claude.telegram-bridge.plist
```

Logs: `/tmp/claude-telegram-bridge.out.log`

### Linux (systemd)

```bash
# Edit the service file
nano setup/claude-telegram.service
# Change /path/to/claude-telegram-bridge to your actual path

# Install
sudo cp setup/claude-telegram.service /etc/systemd/system/
sudo systemctl enable claude-telegram
sudo systemctl start claude-telegram
```

Logs: `journalctl -u claude-telegram -f`

### PM2

```bash
pm2 start bridge.py --name telegram-bot --interpreter python3
pm2 save
```

> **Note:** PM2 can block stdout pipes. The bridge handles this by using temp file streaming instead of pipes.

## How it works

```
Telegram ──► long polling ──► message queue ──► claude -p ──► Telegram
                                  │
                           (one at a time)
```

1. The bridge polls Telegram for new messages via long polling
2. Messages are added to a sequential queue (one task at a time)
3. Each message runs `claude -p "<your message>"` as a subprocess
4. Output is streamed back to Telegram with live message edits
5. With context mode on (default), subsequent messages use `--continue` to maintain conversation history

## Logging

Logs are written to:
- **macOS**: `~/Library/Logs/claude-telegram-bridge.log`
- **Linux**: `~/.local/state/claude-telegram-bridge.log`

## License

MIT — see [LICENSE](LICENSE)
