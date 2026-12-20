# Source history

Calcugator started in `crates/gqlift-quota` in Gqlift. The original
changes remain in that repository. Use the following revisions to
trace the implementation before extraction, newest first.

```text
2964b5d4911536691ed6f28048edf0f01369b97d Demonstrate session grants and measure cleanup under churn in Memory and Redis
0219539e2fb0eed00eec53b3f3731a8b864df47c Add explicitly created session grants with bounded retirement in Memory and Redis
613c82993bd37f4c261a0cf7109be8d5fadc6f1e Share quota reservation clients and keep administration opt-in
7d5089263128326541bf4d3dc086bd339165e91f Decouple quota errors from GraphQL and identify the payer behind each denial
7834fd9566524c2de40c235a11ff65d5b8bff9f1 Close and retire session allowances without reopening spent quota
fcd853ff19189a98c0e5caaafa7c1faac0de5914 Drain Redis settlements, validate backend limits and support rotating quota windows
b409a21ef3a849acfc63d6cb05c87815d9dbba26 Support revisioned quota plans, longer leases and actionable MCP errors
059d6c50a735810906a44a185e1f3e42f1e81281 Support exact and conservative sliding windows in memory quotas
09e08333e9f30707ca889b0ca8412895a84c9b31 Add quota policies, prioritize lease expiry and bound memory cleanup
1e56eebcaac2557577533b0d7b3020dbe0c3bfc8 Add memory and Redis quota clients and streamline admission
39a5ee7d1e2339bbe979cb5a338242f7c7576498 Centralize multi-resource quota reservations and settlement
10bdce02b1a43f3ca29cc332380fee61065539a7 Unify operation admission and scope reservations to each execution
a91cbfd2258545ca280bc93507ae5c0d19c6b781 feat: Type compiler admission settings and add shared quota leases

```
