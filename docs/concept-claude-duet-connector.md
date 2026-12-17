# Concept: WhatsApp Connect as a full Claude Duet connector

Status: concept v2, 17 Dec 2026. Replaces the restrictive v1 (queue and approve by code). Builds on the `claude-code-plugin` branch.

## Goal

Make WhatsApp a first-class connector in Claude Duet and Claude on the phone, the way it already works with Dot. From one place I can read and answer WhatsApp and email, keep track of busy groups, get daily digests, and turn what comes in on the school and family groups into calendar entries. The point is to make life easier, so the friction stays at the level of a normal Claude connector: Claude asks before a send, I tap allow, it goes.

## How it should behave

| Use | What happens |
| --- | --- |
| Read and search | Any chat or group, with context around a match, from the phone |
| Reply | "Tell Henry we're an hour away" or "reply to Lara's last message". Claude drafts, shows the usual tool card, and sends from my own WhatsApp. |
| Subscribe to groups | Pick the groups to follow (the existing school-group list, generalised to any group). Saved on the Mac. |
| Digests | Duet scheduled tasks, morning and evening, summarise the subscribed groups since the last run |
| Family calendar | Digests pull out dates, events and deadlines and create or update events through the Google Calendar connector |
| Email alongside | Gmail connector in the same Duet session, so one "what needs my attention" pass covers both |
| Photos | Forward photos already in the archive (exists today). Sending new photos from the phone comes later. |

## Architecture

The Mac stays the host and the WhatsApp owner, exactly like the Dot setup. The only difference is how Claude reaches it.

```
Claude app / Duet (Anthropic cloud)
  -> custom connector  https://<ngrok-domain>/mcp   (Bearer key)
     -> ngrok on the Mac
        -> whatsapp-connect, one owner process, HTTP on 127.0.0.1:8765
           read tools + send_text + forward_media + group subscriptions
```

Dot reaches the connector through OpenAI's tunnel, which runs it as a stdio child with full owner rights. Claude can't start a local stdio process, so the Mac serves the same owner over streamable HTTP and ngrok publishes it.

### Server change

Today `validateMessageServeOptions` refuses message writes on any transport except stdio. Change it so writes are allowed over HTTP when all of these hold:

- the process owns the profile;
- `--enable-message-writes` is set;
- a bearer token is set (it already refuses non-loopback HTTP without one);
- the address is loopback, with ngrok doing the publishing.

The existing `prepare_message` then `send_text` flow stays as it is. It's invisible to me, because Claude does both calls. Its digest check makes sure the text sent is the text that was previewed. Mark `send_text` and `forward_media` as `destructiveHint` so Claude shows its normal approval card.

Separately: writes and native Events are currently mutually exclusive. Find out why. If live group events are needed for subscriptions, that conflict has to be resolved, or subscriptions should run on archive polling, which the digests already use.

**Quick path with no server change:** wrap the stdio owner with an off-the-shelf stdio-to-streamable-HTTP bridge on loopback, the same idea as OpenAI's tunnel client, and put the bearer check in the bridge or in ngrok. This is fine for trying it this week. The server flag is the cleaner long-term version.

### Process ownership

One LaunchAgent owns the profile and serves HTTP with writes on. ngrok runs as a second LaunchAgent. Claude Code on the Mac and the Dot tunnel then open as readers, or point at the same owner. Pick this owner before switching, because whichever process starts first takes the profile.

## Permissions in Claude

| Tools | Annotation | Claude setting | Effect |
| --- | --- | --- | --- |
| Read: status, list chats, search, context, contacts, group lists, media download | `readOnlyHint: true` | **Always allow**, set once | Reads never prompt, in chats or in scheduled runs |
| Group subscriptions (add or remove a followed group) | `readOnlyHint: false`, not destructive | Always allow | Changes only my local selection, never messages anyone |
| Write: `prepare_message`, `send_text`, `forward_media` | `destructiveHint: true` | **Ask** | One tap per send when I'm in the chat |

Scheduled and other unattended runs get no write access. Because sends stay on Ask, an unattended run has nobody to approve the card, so it can't send. The digest prompts also say they only read and summarise. This is enforced by the permission setting, not just by the instruction, which matters because those runs read group messages written by other people.

## Guards kept (none of them add friction)

- **Long bearer key** in the Keychain and in Claude's connector settings only. Rotate it if in doubt.
- **Reads always allowed, sends on Ask.** Every read tool must carry `readOnlyHint: true`, so Claude offers always allow for it. The server already sets it on the read tools, and marks `send_text` and `forward_media` as destructive, so no change is needed there.
- **Audit log** of every send, visible in `whatsapp_status`, so I can see what went out and when.
- **Generous rate cap** (for example 60 sends an hour) as protection against a runaway loop, not against me. WhatsApp Connect uses an unofficial client, so bulk sending carries account risk anyway.

## Phases

| Phase | Scope | Done when |
| --- | --- | --- |
| 0 | Test and merge the `claude-code-plugin` branch: plugin, HTTP reader, ngrok | Duet calls `whatsapp_status` and runs a digest from the phone |
| 1 | Writes over HTTP: owner check, flag, token, tests in the repo's existing style. Or the bridge, as a quick trial. | "Tell Henry we're an hour away" from the Claude app arrives on Henry's phone |
| 2 | Group subscriptions: generalise the school-group list to any group, with add and remove from Claude | "Follow the soccer parents group" works from Duet |
| 3 | Digests and family calendar: Duet scheduled tasks that summarise subscribed groups and create calendar events, with an email pass alongside | Morning digest lands with new school dates already in the calendar |
| 4 | Photos: send new photos from the phone, not only forward archived ones | A photo reaches Lara from the Claude app |
| 5 | Reliability: Mac stays awake, health check, a clear "connector offline" answer | A run while the Mac sleeps says so instead of failing silently |

## Open questions

- Why are Events and message writes mutually exclusive in the server today, and does phase 2 need Events?
- Free ngrok gives 1 GB a month. Plenty for text and digests, but photos in phase 4 may need the paid plan.
- Should Claude Code and Dot keep working at the same time, all against one owner? It's probably the cleanest setup, but needs a test.
- Calendar: one shared family calendar, or events on my own calendar with Lara invited?
