// Node 18+. Configure CWNDKIT_BROKER_TOKEN in the broker and client shells.
const base = process.env.CWNDKIT_BROKER_URL ?? "http://127.0.0.1:8765";
const response = await fetch(base + "/jobs", {
  method: "POST",
  headers: {
    Authorization: "Bearer " + process.env.CWNDKIT_BROKER_TOKEN,
    "Content-Type": "application/json",
  },
  body: JSON.stringify({ id: process.argv[2] ?? "node-demo", path: "/json" }),
});
if (!response.ok) throw new Error("Broker HTTP " + response.status);
const result = await response.json();
console.log(JSON.stringify(result));
process.exitCode = result.state === "success" ? 0 : 2;
