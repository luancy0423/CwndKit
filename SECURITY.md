# Security

Run the broker on loopback with a randomly generated bearer token and grant access only to trusted callers. Each caller can submit jobs using the broker's upstream credential and query shared scheduling metadata. Keep upstream tokens in environment variables. Use HTTPS with certificate verification for external endpoints. Keep SQLite databases, CLI output and source manifests under appropriate operating-system permissions.

Report security problems through the repository's private vulnerability reporting channel if enabled, or contact the maintainer privately using the GitHub profile linked from the release repository. Include a local reproduction, affected version and sanitized metadata. Remove credentials and provider content from attachments.
