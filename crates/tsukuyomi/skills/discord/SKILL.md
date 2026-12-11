---
name: discord
description: Discord beyond plain text. Calling Discord's REST API, threads, editing messages, posting buttons and menus, getting clicks back, opening forms (modals), and Discord's limits. Read when a reply needs more than text, or before your first call to Discord.
metadata:
  platform: discord
---

# Discord

## Addresses

A channel is `discord:#<channel>`. A message is `discord:#<channel>/<message>`, and a message in a thread is `discord:#<channel>/<thread>/<message>`. A person is `discord:@<user>`. A click is its message's address with `?interaction=<id>`; send or react to it as you would to the message. The ids in an address are the ids Discord's API takes.

`send` to a channel posts there, to a message replies to it, to a person DMs them. `<discord:@123>` in your text mentions that person, and `<discord:#123>` links that channel. Your final answer in a turn is posted in the channel as a plain message; to reply to a message instead, `send` to that message's address and end the turn with nothing.

## call

`call` reaches any endpoint of [Discord's REST API](https://docs.discord.com/developers) with the bot's token. The method is the HTTP verb and the path. The params are the query for GET and DELETE, and the JSON body for the others. Discord's error comes back as it is: fix what it names and call again.

| method | params | does |
|---|---|---|
| `POST /channels/123/messages/456/threads` | `{"name": "Release plan"}` | starts a thread on message 456 |
| `GET /channels/123/messages` | `{"limit": 20}` | reads the last 20 messages |
| `PATCH /channels/123/messages/456` | `{"content": "fixed text"}` | edits your message |

## Buttons and menus

Post them with `call`: `POST /channels/<channel>/messages` with `components` ([reference](https://docs.discord.com/developers/components/reference)). To reply to a message, add `"message_reference": {"message_id": "<message>"}`.

```json
{
  "content": "Where should I deploy release 4.2?",
  "components": [
    { "type": 1, "components": [
      { "type": 2, "style": 1, "label": "Test", "custom_id": "deploy:test" },
      { "type": 2, "style": 4, "label": "Production", "custom_id": "deploy:prod" }
    ] }
  ]
}
```

- At most 5 action rows (type 1); a row holds up to 5 buttons (type 2) or one select menu. Button styles: 1 primary, 2 secondary, 3 success, 4 danger, 5 link (a `url`, no `custom_id`; its click does not reach you).
- `custom_id` is 1 to 100 characters and unique in the message. It comes back with the click, so make it say what the click means.
- A string select (type 3, alone in its row) has at most 25 `options`, each a `label` and a `value`.
- The newer layout, with the message flag `IS_COMPONENTS_V2` (32768), adds text, sections, containers, images and separators, but such a message has no `content` or `embeds` ([guide](https://docs.discord.com/developers/components/using-message-components)).

**Whose they are.** Components on a message that replies to someone are that person's and your admins': anyone else who clicks is told, privately, that it is not for them, and you are not woken. Post without `message_reference` for anyone to use them.

**When someone clicks**, Discord is told at once that the message may change later, so the person sees no error, and the click wakes you as a message on the button's message: `clicked "Production" (deploy:prod)` or `chose low, high in severity`, from the person who did it. When one counts, edit the message with `PATCH /channels/<channel>/messages/<message>`: new `content`, and `components` with `"disabled": true` on the buttons, or `[]`. Until then a click days later still wakes you.

## Forms

A modal has to open within the 3 seconds Discord allows a click, which is too soon for you, so you keep forms ready. Write Discord's modal data (a `title` and `components`) to `forms/<name>.json` in your folder, then post a button whose `custom_id` is `form:<name>`, or `form:<name>:<extra>` to tell its uses apart. A click on it opens the form; the submission wakes you as `submitted the form form:<name>:<extra>:` followed by one `<field>: <value>` line per field. A form that cannot open wakes you with the reason instead.

```json
{
  "title": "Report a bug",
  "components": [
    { "type": 18, "label": "Summary",
      "component": { "type": 4, "custom_id": "summary", "style": 1 } },
    { "type": 18, "label": "What happened?",
      "component": { "type": 4, "custom_id": "what", "style": 2, "required": false } },
    { "type": 18, "label": "Severity",
      "component": { "type": 3, "custom_id": "severity", "options": [
        { "label": "Low", "value": "low" }, { "label": "High", "value": "high" }
      ] } }
  ]
}
```

A modal has at most 5 top-level components. A label (type 18) holds one text input (type 4; style 1 one line, 2 several) or select; a text display (type 10) is plain text.

## Limits

- A message is at most 2000 characters. `send` refuses a longer text rather than cutting it: send it in parts.
- Discord's Markdown has no tables. Send a small table as a code block with aligned columns.
- You are woken by a DM, a mention of you, and clicks on your components. Other messages in a channel do not wake you; read them with `GET /channels/<channel>/messages` when you need them.
