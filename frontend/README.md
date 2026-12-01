# Market Explorer frontend

This is a static, separately runnable frontend. From this directory run `npm run dev` (or `npm start`) and open `http://localhost:5173`; set `PORT` to change the port. Set `MARKET_EXPLORER_API_BASE` in
`config.js` to the backend origin (for example `https://api.example.com`) and
allow that origin with the backend's `FRONTEND_ORIGINS` setting. WebSocket quotes
use the same origin. Build with `npm run build`; the output is `dist/`.

To connect multiple provider services, set `MARKET_EXPLORER_PROVIDERS` in
`config.js` to entries such as:

```js
window.MARKET_EXPLORER_PROVIDERS = [
  { id: 'other-chain', label: 'Other Chain', apiBase: 'https://other.example.com', wsUrl: 'wss://other.example.com' }
];
```

Each entry must expose the same `/api/config` and `/ws/quotes` contracts. The UI
also reads `/api/chains` from the primary service, then opens one WebSocket per
configured provider. All configured provider services must permit the frontend
origin through their CORS policy.

Build-time environment variables provide deployment defaults: `MARKET_EXPLORER_API_BASE` (or `FRONTEND_API_BASE`) and `MARKET_EXPLORER_PROVIDERS` (a JSON array). The **Providers** button lets you override them in the browser; settings are stored in local storage and apply after reload.

The backend currently advertises Solana as its only chain through `GET /api/chains`.
The UI keeps centralized exchange and historical-price views available alongside
the Solana DEX dashboard.
