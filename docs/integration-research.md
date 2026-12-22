# Integration Research

Baseline: December 5, 2026.

## Upstream repositories inspected

| Repo | Commit (shallow clone HEAD) | License | Notes |
|---|---|---|---|
| beeper/chatgpt-dots | (cloned) | AGPL-3.0 | Native Dot bridge (Go). One primary Dot per personal account. Not embedded; invoked externally. |
| facebookincubator/muse-gadget-sdk | not cloned (system install) | Apache-2.0 | Official device pairing; requires phone + Bluetooth. |
| niclydon/muse-mcp | (cloned as muse-mcp-gadget) | (check) | Official Gadget SDK based; 39 tools. |
| jsonpang/muse-mcp | (cloned as muse-mcp-native) | (check) | Native muse-cli transport via Chrome cookies. |
| gabeperez/poke-bridge | (cloned) | MIT | Poke inbound API reference. |
| RyanShook/muse-cli-bridge | (cloned) | MIT | Coding harness bridge; transport reusable. |

## Commit SHAs
Exact SHAs (recorded):
- beeper/chatgpt-dots: 303fe7d199445b1a18bcf10b307ea48ee0180c8b
- RyanShook/muse-cli-bridge: 720911cf318961d07d01c8cc7c8e528cc6e20c30
- niclydon/muse-mcp: 43299b2f4270e8994eff3978a72d1345abf93e4d
- jsonpang/muse-mcp: 965cc2f197543a8762d3d7067038da6de962730a
- gabeperez/poke-bridge: ac2f1dc66cea6fe06e5d46b30f4d4f43f32f1e30
