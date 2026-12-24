import fs from "node:fs";
import path from "node:path";
import zlib from "node:zlib";

export const isDirectoryImpl = (target) => () => fs.statSync(target).isDirectory();

export const readBytes = (target) => () => fs.readFileSync(target);

export const readUtf8 = (target) => () => fs.readFileSync(target, "utf8");

export const gunzipWithin = (limit) => (bytes) => () =>
  bytes[0] === 0x1f && bytes[1] === 0x8b
    ? zlib.gunzipSync(bytes, { maxOutputLength: limit })
    : bytes;

export const byteLength = (bytes) => bytes.length;

export const sliceUtf8 = (start) => (end) => (bytes) =>
  bytes.toString("utf8", start, end);

export const sliceBinary = (start) => (end) => (bytes) =>
  bytes.toString("latin1", start, end);

export const listFilesImpl = (root) => () => {
  const found = [];
  const pending = [""];
  while (pending.length > 0) {
    const relative = pending.pop();
    for (const entry of fs.readdirSync(path.join(root, relative), { withFileTypes: true })) {
      const child = relative === "" ? entry.name : relative + "/" + entry.name;
      if (entry.isDirectory()) {
        if (entry.name !== "node_modules" && entry.name !== ".git") pending.push(child);
      } else if (entry.isFile()) {
        found.push(child);
      }
    }
  }
  return found;
};
