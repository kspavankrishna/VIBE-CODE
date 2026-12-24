import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import zlib from "node:zlib";
import process from "node:process";

const header = (name, size, type) => {
  const block = Buffer.alloc(512);
  block.write(name, 0, 100, "utf8");
  block.write("0000644\0", 100);
  block.write(size.toString(8).padStart(11, "0") + "\0", 124);
  block.write("        ", 148);
  block.write(type, 156);
  block.write("ustar\0" + "00", 257);
  const sum = block.reduce((total, byte) => total + byte, 0);
  block.write(sum.toString(8).padStart(6, "0") + "\0 ", 148);
  return block;
};

const padded = (text) => {
  const body = Buffer.from(text);
  return Buffer.concat([body, Buffer.alloc((512 - (body.length % 512)) % 512)]);
};

const paxRecord = (key, value) => {
  const rest = Buffer.byteLength(` ${key}=${value}\n`);
  let length = rest;
  while (length !== rest + String(length).length) length = rest + String(length).length;
  return `${length} ${key}=${value}\n`;
};

// Writes a real gzipped tar with a pax record for every path, then hands its path over.
export const withTarball = (files) => (use) => () => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), "break-gate-"));
  try {
    const blocks = files.flatMap(({ path: name, body }) => {
      const pax = paxRecord("mtime", "1700000000.5") + paxRecord("path", "package/" + name);
      return [
        header("PaxHeader/entry", Buffer.byteLength(pax), "x"),
        padded(pax),
        header("package/truncated-name", Buffer.byteLength(body), "0"),
        padded(body),
      ];
    });
    const target = path.join(directory, "sample.tgz");
    fs.writeFileSync(target, zlib.gzipSync(Buffer.concat([...blocks, Buffer.alloc(1024)])));
    return use(target)();
  } finally {
    fs.rmSync(directory, { recursive: true, force: true });
  }
};

export const finish = (failed) => () => {
  process.exitCode = failed ? 1 : 0;
};
