/** Sends a small demo dataset, then prints a few queries. Usage: bun run sample [url] */
const url = process.argv[2] ?? "http://127.0.0.1:3000";
const names = [
  "api/checkout/latency-ms", "api/checkout/errors", "api/search/latency-ms", "api/uptime",
  "warehouse/zone-3/temperature", "warehouse/zone-4/temperature", "batch/nightly/rows",
];
const now = Date.now();
const samples = Array.from({ length: 1000 }, (_, i) => ({
  name: names[i % names.length],
  value: Math.round(Math.random() * 10_000) / 100,
  timestamp: new Date(now - i * 1000).toISOString(),
}));

const response = await fetch(`${url}/samples`, { method: "POST", body: JSON.stringify(samples) });
console.log("POST /samples", response.status, await response.json());
for (const path of [
  "/stats?metric=api/checkout/latency-ms&window=hour",
  "/stats?folder=api&window=day",
  "/top?window=month&n=3",
  "/top?folder=api&window=month&n=3",
]) {
  console.log(`\nGET ${path}`);
  console.log(JSON.stringify(await (await fetch(url + path)).json(), null, 2));
}
export {};
