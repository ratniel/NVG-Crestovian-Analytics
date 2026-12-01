# Known limitations

## Multiple tool calls in one provider response

Decision date: 1 December 2026.
Status: deferred by the user. Do not change this behavior now.

A provider can return multiple tool calls in one response.
This can occur when parallel tool calls are disabled.
The current guard stops the affected investigation.
It does not stop the Docker services.

One occurrence was found in the inspected incident records.
Incident ID: `c3b1b2f1-5de5-4a5b-8f2b-498edec75d2d`.
Model call ID: `1012d1573768482f924d295d6c21af42`.
The response requested two evidence reads.
This sample does not establish how often the behavior occurs.

The user proposed a future change:

- Process only the first permitted tool call.
- Keep normal validation for that call.
- Record the other calls as ignored.
- Give the model a short reminder on the next request.
- Keep the existing request and evidence-read limits.
- Keep the final-request assessment restriction.

No code change for this proposal is authorized now.
Report affected demo cases as stopped or unverified.
Do not count a stopped investigation as successful agent acceptance.
Include this limitation in submission documentation when the user authorizes it.
