# wick-game

Game server for Wick ($WICK), running on Cloudflare Workers (Durable Object `GameRoom`).

- `index.js`: the whole server (price feed, rounds, taps, chat, payouts)
- `wrangler.toml`: settings. Payouts only send real SOL when `PAYOUTS_LIVE = "true"`, the `PAYOUT_KEY` secret is set in Cloudflare, and `TOKEN_MINT` is the $WICK contract address.

Never put the payout key in this repo. It lives only in Cloudflare (Settings → Variables and Secrets).
Deploys automatically to Cloudflare Workers Builds on every push to main.
