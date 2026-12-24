#!/usr/bin/env node
// Sets the commit in the install address. It is written in README.md and site/entity.json; the generator copies it to the page.
//   node site/set-install-pin.mjs <40-character commit id>
//   node site/set-install-pin.mjs --check          both files name the same commit

import { execFileSync } from "node:child_process";
import { readFileSync, writeFileSync } from "node:fs";
import { fileURLToPath } from "node:url";

const ADDRESS = /(codeload\.github\.com\/phil8-li\/open-resumable-chat-stream\/tar\.gz\/)([0-9a-f]{40})/g;
const files = ["../README.md", "./entity.json"].map((path) => fileURLToPath(new URL(path, import.meta.url)));
const [argument] = process.argv.slice(2);

function pins() {
  return files.map((file) => {
    const found = [...readFileSync(file, "utf8").matchAll(ADDRESS)].map((match) => match[2]);
    if (found.length !== 1) throw new Error(`Expected one install address in ${file}, found ${found.length}`);
    return found[0];
  });
}

if (argument === "--check") {
  const [first, second] = pins();
  if (first !== second || /^0+$/.test(first)) {
    console.error(`The install addresses are not set or differ: README ${first}, entity.json ${second}`);
    process.exit(1);
  }
  console.log(`INSTALL PIN ${first}`);
} else if (/^[0-9a-f]{40}$/.test(argument ?? "")) {
  pins();
  for (const file of files) writeFileSync(file, readFileSync(file, "utf8").replace(ADDRESS, `$1${argument}`));
  execFileSync(process.execPath, [fileURLToPath(new URL("./aeo-gen.mjs", import.meta.url))], { stdio: "inherit" });
  console.log(`INSTALL PIN ${argument}`);
} else {
  console.error("Usage: node site/set-install-pin.mjs <40-character commit id> | --check");
  process.exit(2);
}
