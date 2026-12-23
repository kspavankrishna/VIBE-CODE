#!/usr/bin/env node
"use strict";
// Usage: node CookieDeliveryRunner.js [--json] <scenario.json | ->
// Needs cookie.js next to it: elm make CookieDeliverySimulatorCli.elm --optimize --output=cookie.js
const fs = require("fs");
const path = require("path");

function fail(message) {
  console.error(message);
  process.exit(2);
}

const args = process.argv.slice(2);
const asJson = args.includes("--json");
const files = args.filter((arg) => arg !== "--json");
if (files.length !== 1) fail("usage: node CookieDeliveryRunner.js [--json] <scenario.json | ->");

let input;
try {
  input = JSON.parse(fs.readFileSync(files[0] === "-" ? 0 : files[0], "utf8"));
} catch (error) {
  // JSON.parse messages can quote the input, and the input holds cookie values.
  fail(error instanceof SyntaxError ? `${files[0]} is not valid JSON` : `cannot read ${files[0]}: ${error.code}`);
}

const compiled = path.join(__dirname, "cookie.js");
if (!fs.existsSync(compiled)) {
  fail("cookie.js is missing, run: elm make CookieDeliverySimulatorCli.elm --optimize --output=cookie.js");
}

const app = require(compiled).Elm.CookieDeliverySimulatorCli.init();
app.ports.result.subscribe(({ exitCode, text, report }) => {
  if (exitCode === 2) fail(text);
  console.log(asJson ? JSON.stringify(report, null, 2) : text);
  process.exitCode = exitCode;
});
app.ports.scenario.send(input);
