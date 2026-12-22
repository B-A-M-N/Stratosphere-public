# Security

- Credentials stored encrypted (Fernet) at `~/.stratosphere/secrets/`. Replace with OS keyring for production.
- HTTP API requires `STRATOSPHERE_API_TOKEN` when set; default binds localhost.
- No credentials logged.
- Dots/Muse transports are external commands; audit before use.
- Do not bypass provider MFA/CAPTCHA/approvals.
