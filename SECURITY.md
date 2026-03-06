# Security Policy

## Supported Versions

| Version | Supported          |
|---------|--------------------|
| latest  | ✅ Yes             |
| < latest | ❌ No             |

## Reporting a Vulnerability

**Please do NOT report security vulnerabilities through public GitHub issues.**

Instead, please report them via email to: **security@grip.dev**

You should receive a response within **48 hours**. If for some reason you do not, please follow up via email to ensure we received your original message.

Please include the following information:

- Type of issue (e.g., buffer overflow, race condition, injection, etc.)
- Full paths of source file(s) related to the issue
- Location of the affected source code (tag/branch/commit or direct URL)
- Any special configuration required to reproduce the issue
- Step-by-step instructions to reproduce the issue
- Proof-of-concept or exploit code (if possible)
- Impact of the issue, including how an attacker might exploit it

## Disclosure Policy

- We will acknowledge receipt of your vulnerability report within 48 hours.
- We will confirm the vulnerability and determine its impact within 7 days.
- We will release a patch within 30 days of confirmation.
- We will publicly disclose the vulnerability after the patch is released.

## Security Best Practices for Users

When using GRIP in production:

1. **Keep dependencies updated** — Run `go get -u` regularly.
2. **Use admission limits** — Always set `WithAdmissionLimit()` to prevent resource exhaustion.
3. **Set deadlines** — Configure deadline policies to avoid unbounded execution.
4. **Monitor metrics** — Use Prometheus or OpenTelemetry sinks to detect anomalies.
5. **Enable graceful shutdown** — Use `lifecycle.NewShutdown()` to drain in-flight requests.

## Scope

This security policy applies to the GRIP library (`github.com/abhipray-cpu/grip`) and its public API surface. Issues in dependencies should be reported to their respective maintainers.
