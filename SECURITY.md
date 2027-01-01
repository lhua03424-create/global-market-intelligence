# Security and data handling

## Reporting a problem

Please use GitHub's private vulnerability reporting option if it is available. Otherwise open a public issue asking for a private contact channel, without disclosing sensitive details. Include only the affected version and a general description until a private channel is established.

## Running a local instance

- Run the offline demo first. Use a separate directory for live data and a dedicated environment for credentials.
- Treat external documents, URLs and generated analysis as untrusted. Keep TLS verification enabled and respect source access limits. Parse only documents you have permission to process.
- Use environment variables for optional credentials. Never commit keys, tokens, webhook URLs, personal SEC contact details, scraped responses or private reports.
- The SEC connector needs an identifying user agent in `GMI_SEC_USER_AGENT`. Use your own approved contact information and follow the publisher's access requirements.
- Inspect what data would leave the machine before enabling external analysis or message delivery. Standalone tests use simulated inputs.
- Review staged files before every push. Ignore patterns are a convenience and cannot prevent every accidental disclosure.
- If a credential is ever exposed, revoke or rotate it at the provider before removing its copies.
