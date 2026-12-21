# Slack setup for elicitation forms

1. Apply MySQL migration **6 → 7**, the matching Skeema definitions, or the
   offline SQLite migration **005**.
2. Start the gateway with the upgraded schema. Use one running gateway per
   database.
3. Enable **Interactivity & Shortcuts** on the existing Socket Mode Slack app.
   Use the existing app and bot tokens. [Slack Socket Mode](https://docs.slack.dev/apis/events-api/using-socket-mode/)

The example manifest already includes these settings.

```yaml
settings:
  interactivity:
    is_enabled: true
  socket_mode_enabled: true
```

Verify a compatible form in a test DM. **Fill in here** should open Slack's
modal with the form fields. Submit it and check that the result returns to the
same thread. Then try a nested form. **Open full form** should take you to the
Agently conversation, where submitting the form should resume the same task.
See [form behavior](elicitation.md). [Slack modals](https://docs.slack.dev/surfaces/modals/)
