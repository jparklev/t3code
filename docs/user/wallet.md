# Wallet & Paid Tools

T3 Code's Wallet manages one shared **monthly allowance** across paid models (`t3_run_model`, OpenRouter/Tempo inference) and paid MCP tools (Mercator) — without nagging popups or per-turn price tags.

## How it works

1. **Connect once with a Tempo passkey** (or configure an OpenRouter API key / Mercator OAuth).
   - Connecting Tempo issues a scoped **TIP-1011** access key with a 30-day limit aligned to your monthly allowance and restricted to the four **TIP-1034** channel escrow calls (`open`, `topUp`, `requestClose`, `withdraw`).
   - On Tempo mainnet, passkey sign-in includes an OUSD funding hint so low balances can top up during onboarding, and Wallet surfaces a quiet **Add funds** link whenever your mainnet balance drops below `$5`.
   - Connecting Tempo also enables T3's bundled **Paid models** (Pi over OpenRouter) automatically with zero separate CLI installation, unless you already disabled or reset it.
   - Your passkey stays on your device; T3 verifies the **TIP-1053** challenge proof and TIP-1011 key policy before storing the scoped access key.
   - Note on Tempo key consumption: TIP-1011 limits count gross channel deposits, whereas T3's monthly allowance tracks settled charges plus active pending holds. If a channel's gross deposits exhaust the key while your monthly allowance still has room, T3 prompts to authorize a fresh key with your passkey.
2. **One monthly allowance (default $20/month, UTC calendar month).**
   - Resets on the 1st of each month at `00:00 UTC`. Active holds in flight at month rollover still count against the ceiling until settled.
   - Tracks settled charges and pending holds across Tempo, OpenRouter, and Mercator in one SQLite ledger (`$X used of $20`, with pending holds shown separately while active).
   - If a single thread tries to pass 25% of your monthly allowance, T3 asks once whether to let it continue or switch it to included tools only.
   - When the monthly allowance is reached, paid tool calls fail cleanly so your agent keeps working with built-in included tools instead of stalling. Direct paid-model inference pauses until you raise your monthly allowance in the Wallet (requires `settings:write`).
3. **Included tools first + one-shot Boost.**
   - By default (**Included first**), agents prefer your built-in subscription tools (such as native web search) and pay only when you named a paid service/model, nothing included can do the job (e.g. X/Twitter data), or you pressed **Boost** on that message.
   - **Boost** attaches to the exact message you send (including a new thread's first message), never affects an already-running turn, carries to sub-agents of that run, and expires automatically when that run finishes.
   - **Retry with Boost:** On the latest completed unboosted reply, press the quiet **Retry with Boost** action to queue a boosted retry without retyping. If a paid tool was blocked in **Boost only** mode, **Retry with Boost** appears directly as a visible button on that reply.
   - Every paid call requires a brief **reason**, shown on its receipt.
   - Flip **Included tools only** on any thread to hide and block paid tools there.
   - Prefer stricter control? Switch **Paid tools mode** in Wallet or Settings to **Boost only** (paid tools require Boost on that message) or **Ask first** (confirm once per thread).
4. **Quiet receipts.**
   - Paid turns display what was used (for example, `Used exa` or `Used DeepSeek Chat V3.1`) rather than a ticking dollar counter; included subscription turns show no paid footer.
   - Click the label to inspect exact cost, reason, per-call tokens, and Tempo explorer or Mercator receipt links.
   - **Charge statuses:** `Settling` means T3 is actively reconciling a final amount in the background (closing a Tempo payment channel or polling an OpenRouter generation ID). `Est.` means a conservative ceiling estimate for an interrupted call or a pending tool job without automatic background reconciliation; if an idempotent tool call is later retried or polled to completion, it updates to the confirmed amount.

> **Scope note:** The monthly allowance governs all paid models and tools routed through T3 (`t3_run_model`, Pi OpenRouter/Tempo inference, and Mercator MCP). An agent with shell access using an unrelated local wallet or API key is outside T3's ledger.
