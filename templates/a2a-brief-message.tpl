# A2A brief-message template

Use this operator-managed template for A2A direct messages, replies, and fleet broadcasts.
Keep the A2A message short; put detailed reports, logs, audits, and procedures in brain.
Always include the brain item pointer in the Brain line.

Canonical brain guidance: {{ brain_link }}

```text
Status: {{ status }}
Repo/branch: {{ repo_branch }}
Brain: {{ brain_link }}
Need: {{ need }}
```

Do not include secrets, tokens, private keys, raw credential material, long logs, long diffs, or long reports in A2A messages.
