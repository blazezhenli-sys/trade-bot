import { cp, mkdir, rm } from 'node:fs/promises';

const apiBase = process.env.MARKET_EXPLORER_API_BASE || process.env.FRONTEND_API_BASE || '';
let providers = [];
if (process.env.MARKET_EXPLORER_PROVIDERS) providers = JSON.parse(process.env.MARKET_EXPLORER_PROVIDERS);

const output = new URL('./dist/', import.meta.url);
await rm(output, { recursive: true, force: true });
await mkdir(output, { recursive: true });
for (const file of ['index.html', 'diagnostics.html', 'config.js']) {
  await cp(new URL(`./${file}`, import.meta.url), new URL(`./dist/${file}`, import.meta.url));
}
await cp(new URL('./assets/favicons/', import.meta.url), new URL('./dist/assets/favicons/', import.meta.url), { recursive: true });
await cp(new URL('../data/solana_token_map.json', import.meta.url), new URL('./dist/solana_token_map.json', import.meta.url));
if (apiBase || providers.length) {
  const config = `window.MARKET_EXPLORER_API_BASE = ${JSON.stringify(apiBase)};\nwindow.MARKET_EXPLORER_PROVIDERS = ${JSON.stringify(providers)};\n`;
  await (await import('node:fs/promises')).writeFile(new URL('./dist/config.js', import.meta.url), config);
}
console.log('Built standalone frontend in frontend/dist');
